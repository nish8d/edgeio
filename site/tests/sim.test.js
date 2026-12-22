const test = require('node:test');
const assert = require('node:assert');
const sim_ = require('../js/sim.js');
const cases = require('./cases.json');
const { evaluate, applyActions, deviceStatus, BAD_MESSAGES } = sim_;

// ---- the rules: expected results come from the Python worker (make_cases.py) ----
for (const { name, open: opened, steps } of cases.sequences) {
  test(`matches the worker: ${name}`, () => {
    let open = opened;
    for (const s of steps) {
      const actions = evaluate(s.reading, open);
      assert.deepStrictEqual(actions, s.actions);
      open = applyActions(open, actions);
      assert.strictEqual(deviceStatus(open), s.status);
    }
  });
}

test('rejection reasons match the validator', () => assert.deepStrictEqual(BAD_MESSAGES, cases.bad));
test('timing matches the platform defaults', () => assert.deepStrictEqual(sim_.TIMING, cases.timing));

// ---- the pipeline ----
const { createSim, createStory, caption } = sim_;
const make = () => createSim({ random: () => 0.5 }); // 0.5 never starts a background fault
const DAY = 86400;

/** Step until check() is true; returns the simulated seconds it took. */
function until(sim, check, limit = 7200) {
  const start = sim.t;
  while (!check()) {
    assert.ok(sim.t - start < limit, `still waiting after ${limit} s`);
    sim.step(1);
  }
  return sim.t - start;
}
const alertLines = (sim, host) => sim.events.map((e) => e.text).filter((t) => t.includes(host));

test('fifty healthy devices report every 300 s', () => {
  const sim = make();
  assert.strictEqual(sim.devices.length, 50);
  sim.step(300); // the first reports need time to arrive
  const before = sim.stored;
  sim.step(3000);
  assert.strictEqual(sim.stored - before, 500);
  assert.ok(sim.devices.every((d) => d.status === 'healthy'));
});

test('overheat opens a critical alert, holds it at 72, and clears below 70', () => {
  const sim = make();
  const d = sim.devices[2];
  sim.trigger(2, 'overheat');
  assert.ok(d.temp > 85, 'the device is hot at once');
  assert.strictEqual(d.status, 'healthy', 'but nobody knows until it reports');
  until(sim, () => d.status === 'critical', 600);
  until(sim, () => d.lastTemp === 72);
  assert.strictEqual(d.status, 'critical');
  until(sim, () => d.status === 'healthy', 400);
  assert.ok(d.lastTemp <= 70);
  const lines = alertLines(sim, 'edge-003');
  assert.match(lines[0], /alert opened .*cpu_temp_high critical: CPU temperature at 91°C/);
  assert.ok(lines.some((l) => /alert stays open .*72°C/.test(l)));
  assert.match(lines.at(-1), /alert resolved .*cpu_temp_high/);
});

test('a silent device goes offline only after 900 s without a report, and the next report clears it', () => {
  const sim = make();
  const d = sim.devices[0];
  sim.trigger(0, 'offline');
  until(sim, () => d.status === 'offline');
  const silent = sim.t - d.lastSeen;
  assert.ok(silent > 900 && silent <= 961, `silent for ${silent}`);
  const seen = d.lastSeen;
  until(sim, () => d.status === 'healthy');
  assert.ok(d.lastSeen > seen);
});

test('a bad message is dead-lettered and changes nothing about the device', () => {
  const sim = make();
  const d = sim.devices[1];
  sim.trigger(1, 'bad');
  until(sim, () => sim.messages.some((m) => m.bad && m.stage === 'toDlq'), 600);
  const seen = d.lastSeen;
  const inFlight = sim.stored;
  assert.strictEqual(sim.deadLettered, 0);
  until(sim, () => sim.deadLettered === 1, 61);
  assert.ok(sim.stored > inFlight, 'other reports are still stored');
  assert.strictEqual(d.lastSeen, seen);
  assert.strictEqual(d.status, 'healthy');
  sim.step(3000);
  assert.strictEqual(sim.deadLettered, 1);
  assert.strictEqual(d.status, 'healthy');
  assert.match(alertLines(sim, 'edge-002')[0], /message dead-lettered .*missing_disk|disk: Field required/);
});

test('a crashed service opens service_down and clears after 3 reports', () => {
  const sim = make();
  const d = sim.devices[4];
  sim.trigger(4, 'service');
  until(sim, () => d.status === 'critical', 600);
  assert.deepStrictEqual(d.open, { service_down: 'critical' });
  assert.strictEqual(until(sim, () => d.status === 'healthy'), 900);
});

test('a new fault replaces the current one, and the device ends healthy', () => {
  const sim = make();
  const d = sim.devices[2];
  sim.trigger(2, 'overheat');
  sim.trigger(2, 'offline');
  sim.trigger(2, 'service');
  until(sim, () => d.status === 'critical', 600);
  assert.deepStrictEqual(d.open, { service_down: 'critical' });
  until(sim, () => d.status === 'healthy');
  sim.step(3000);
  assert.strictEqual(d.status, 'healthy');
});

test('a bad message does not cure a running fault', () => {
  const sim = make();
  sim.trigger(2, 'overheat');
  sim.trigger(2, 'bad');
  until(sim, () => sim.devices[2].status === 'critical', 1200);
});

test('other devices stay healthy while one is broken', () => {
  const sim = make();
  sim.trigger(3, 'overheat');
  for (let i = 0; i < 2400; i++) {
    sim.step(1);
    assert.ok(sim.devices.every((d, n) => n === 3 || d.status === 'healthy'));
  }
});

test('one big step gives the same state as many small ones', () => {
  const a = make(), b = make();
  a.trigger(2, 'overheat'); b.trigger(2, 'overheat');
  a.step(600);
  for (let i = 0; i < 6000; i++) b.step(0.1);
  assert.deepStrictEqual(JSON.parse(JSON.stringify(a)), JSON.parse(JSON.stringify(b)));
});

test('background devices fail and recover by themselves', () => {
  let seed = 7;
  const sim = createSim({ random: () => (seed = (seed * 16807) % 2147483647) / 2147483647 });
  let worst = 0, broken = false;
  for (let i = 0; i < DAY; i += 60) {
    sim.step(60);
    const bad = sim.devices.filter((d) => d.status !== 'healthy').length;
    broken ||= bad > 0;
    worst = Math.max(worst, bad);
  }
  assert.ok(broken && worst < 15, `at worst ${worst} devices were not healthy`);
  assert.ok(sim.deadLettered > 0);
  assert.ok(sim.events.length <= 60);
  assert.ok(sim.devices.slice(0, 5).every((d) => d.status === 'healthy'), 'the clickable five wait for the visitor');
});

// ---- the story and its words ----
const runStory = (sim, story, seconds) => {
  for (let i = 0; i < seconds; i++) { story.step(); sim.step(1); }
};

test('the story overheats one device, then sends a bad message', () => {
  const sim = make(), story = createStory(sim);
  let hot = false;
  for (let i = 0; i < 4500; i++) { story.step(); sim.step(1); hot ||= sim.devices[2].status === 'critical'; }
  assert.ok(hot);
  assert.ok(sim.deadLettered >= 1);
});

test('the story stops when a visitor takes over, and resumes later', () => {
  const sim = make(), story = createStory(sim);
  story.takeOver();
  runStory(sim, story, 3500);
  assert.strictEqual(sim.devices[2].fault, null);
  assert.strictEqual(sim.events.length, 0);
  runStory(sim, story, 1500);
  assert.ok(sim.events.length > 0);
});

test('captions follow what happens to the device', () => {
  const sim = make(), d = sim.devices[2];
  assert.match(caption(sim, 2), /edge-003 is healthy/);
  sim.trigger(2, 'overheat');
  assert.match(caption(sim, 2), /edge-003 is overheating\. .* next report/);
  until(sim, () => d.status === 'critical');
  assert.match(caption(sim, 2), /alert/);
  until(sim, () => d.lastTemp === 72);
  assert.match(caption(sim, 2), /72 °C.*70 °C/);
  until(sim, () => d.status === 'healthy');
  assert.match(caption(sim, 2), /closed/);
  sim.trigger(2, 'bad');
  assert.match(caption(sim, 2), /next message .* broken/);
  until(sim, () => sim.deadLettered === 1);
  assert.match(caption(sim, 2), /rejected/);
  sim.trigger(2, 'offline');
  assert.match(caption(sim, 2), /silent.*15 minutes/);
  until(sim, () => d.status === 'offline');
  assert.match(caption(sim, 2), /offline/);
});

test('the story leads again once a visitor has been away', () => {
  const sim = make(), story = createStory(sim);
  assert.strictEqual(story.leading, true);
  story.takeOver();
  runStory(sim, story, 3500);
  assert.strictEqual(story.leading, false);
  runStory(sim, story, 200);
  assert.strictEqual(story.leading, true);
  assert.strictEqual(sim.devices[story.focus].fault.kind, 'overheat');
});

test('a fault right after a rejected message is explained, not hidden by the rejection', () => {
  for (const [kind, words] of [['overheat', /overheating/], ['service', /service crashed/]]) {
    const sim = make();
    sim.trigger(2, 'bad');
    until(sim, () => sim.deadLettered === 1);
    sim.trigger(2, kind);
    assert.match(caption(sim, 2), words);
    until(sim, () => sim.devices[2].status === 'critical');
    assert.match(caption(sim, 2), /alert is open/);
  }
});
