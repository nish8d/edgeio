// The platform's behaviour as a small state machine: no DOM, no real time.
// The rules mirror worker/edgeio_worker/rules.py; site/tests/cases.json holds them to it.
// Times are in simulated seconds.
(function (root) {
  const RULES = [
    { name: 'cpu_temp_high', label: 'CPU temperature', unit: '°C', field: 'temp', warning: 75, critical: 85, clearAt: 70 },
    { name: 'disk_usage_high', label: 'Disk usage', unit: '%', field: 'disk', warning: 85, critical: 95, clearAt: 80 },
    { name: 'ram_usage_high', label: 'RAM usage', unit: '%', field: 'ram', warning: 90, critical: null, clearAt: 85 },
    { name: 'packet_loss_high', label: 'Packet loss', unit: '%', field: 'loss', warning: 2, critical: 10, clearAt: 1 },
    { name: 'containers_stopped', label: 'Stopped containers', unit: '', field: 'stopped', warning: 0, critical: null, clearAt: 0 },
  ];

  // What the contract validator answers to each kind of broken payload the simulator sends.
  const BAD_MESSAGES = [
    { kind: 'cpu_out_of_range', stage: 'schema', error: 'system.cpu_usage_percent: Input should be less than or equal to 100' },
    { kind: 'non_tailscale_device_id', stage: 'schema', error: 'device_id: Value error, device_id 192.168.1.50 is not a Tailscale address (100.64.0.0/10)' },
    { kind: 'missing_disk', stage: 'schema', error: 'disk: Field required' },
    { kind: 'wrong_type', stage: 'schema', error: 'system.uptime_seconds: Input should be a valid integer' },
    { kind: 'truncated_json', stage: 'decode', error: '<root>: Invalid JSON: EOF while parsing a string at line 1 column 40' },
  ];

  const action = (kind, rule, severity, value, message) => ({ kind, rule, severity, value, message });
  const short = (value) => String(Number(value.toPrecision(6)));

  function evaluate(reading, open) {
    const actions = [];
    if ('offline' in open) actions.push(action('resolve', 'offline', null, null, 'Device reporting again'));
    for (const rule of RULES) {
      const value = reading[rule.field];
      const message = `${rule.label} at ${short(value)}${rule.unit}`;
      const severity = rule.critical !== null && value > rule.critical ? 'critical' : value > rule.warning ? 'warning' : null;
      if (severity) actions.push(action('upsert', rule.name, severity, value, message));
      else if (rule.name in open) {
        if (value <= rule.clearAt) actions.push(action('resolve', rule.name, null, value, message));
        else actions.push(action('upsert', rule.name, open[rule.name], value, message)); // not cool enough yet: stays open
      }
    }
    const down = Object.keys(reading.services).filter((s) => reading.services[s] !== 'running').sort();
    if (down.length) actions.push(action('upsert', 'service_down', 'critical', down.length, `Services not running: ${down.join(', ')}`));
    else if ('service_down' in open) actions.push(action('resolve', 'service_down', null, 0, ''));
    return actions;
  }

  function applyActions(open, actions) {
    const result = { ...open };
    for (const a of actions) {
      if (a.kind === 'resolve') delete result[a.rule];
      else result[a.rule] = a.severity;
    }
    return result;
  }

  function deviceStatus(open) {
    if ('offline' in open) return 'offline';
    const severities = Object.values(open);
    return severities.includes('critical') ? 'critical' : severities.length ? 'warning' : 'healthy';
  }

  // ---- the pipeline ----
  // Seconds. cases.json holds these to the platform's defaults.
  const TIMING = { report_every: 300, offline_after: 900, sweep_every: 60 };
  const REPORT_EVERY = TIMING.report_every;
  const OFFLINE_AFTER = TIMING.offline_after;
  const SWEEP_EVERY = TIMING.sweep_every;
  const HOP = 60;                         // time a message spends on each stretch of the scene
  const HOT = [91, 94, 88, 72];           // temperatures an overheating device reports, then it is normal again
  const SERVICE_REPORTS = 3;
  const SILENT_REPORTS = 4;
  const FAULT_RATE = 0.005;               // per report, as in the simulator
  const BAD_RATE = 0.005;
  const FAULTS = ['overheat', 'offline', 'service'];
  const CLICKABLE = 5;                    // these only break when a visitor or the story says so
  const EVENT_MAX = 60;

  function createSim({ random = Math.random } = {}) {
    const sim = { t: 0, devices: [], messages: [], events: [], stored: 0, deadLettered: 0 };
    let owed = 0; // time given to step() but not simulated yet; ticks are whole seconds

    const pick = (list) => list[Math.floor(random() * list.length)];
    const normalTemp = () => Math.round(45 + 20 * random());

    function log(level, text) {
      const minutes = 600 + Math.floor(sim.t / 60);
      const clock = [Math.floor(minutes / 60) % 24, minutes % 60].map((n) => String(n).padStart(2, '0')).join(':');
      sim.events.push({ clock, level, text });
      if (sim.events.length > EVENT_MAX) sim.events.shift();
    }

    for (let i = 0; i < 50; i++) {
      // 7 is coprime with 50, so reports are spread evenly without neighbours firing in a row.
      const nextReportAt = 1 + ((i * 7) % 50) * (REPORT_EVERY / 50);
      const temp = normalTemp();
      sim.devices.push({
        host: `edge-${String(i + 1).padStart(3, '0')}`,
        fault: null,                      // {kind, done}: done counts the reports it has affected
        badNext: false,
        nextReportAt, lastSeen: nextReportAt - REPORT_EVERY,
        temp, lastTemp: temp,             // what it is now, and what the platform last heard
        open: {}, status: 'healthy',
        recoveredAt: -Infinity, rejectedAt: -Infinity, rejection: '',
      });
    }

    sim.trigger = (index, kind) => {
      const d = sim.devices[index];
      if (kind === 'bad') { d.badNext = true; return; }
      d.fault = { kind, done: 0 };
      d.temp = kind === 'overheat' ? HOT[0] : normalTemp();
    };

    function report(d, index) {
      d.nextReportAt += REPORT_EVERY;
      if (index >= CLICKABLE) {
        if (!d.fault && random() < FAULT_RATE) sim.trigger(index, pick(FAULTS));
        if (random() < BAD_RATE) d.badNext = true;
      }
      const { fault } = d;
      if (fault) {
        const lasts = { overheat: HOT.length, service: SERVICE_REPORTS, offline: SILENT_REPORTS }[fault.kind];
        if (fault.done === lasts) d.fault = null;
        else fault.done += 1;
      }
      const kind = d.fault && d.fault.kind;
      if (kind === 'offline') return;
      d.temp = kind === 'overheat' ? HOT[d.fault.done - 1] : normalTemp();
      const reading = {
        temp: d.temp, disk: 50, ram: 50, loss: 0, stopped: 0,
        services: { docker: 'running', postgresql: 'running', edge_streamer: kind === 'service' ? 'failed' : 'running' },
      };
      sim.messages.push({
        device: index, sentAt: sim.t, reading, bad: d.badNext ? pick(BAD_MESSAGES) : null, stage: 'toKafka', progress: 0,
      });
      d.badNext = false;
    }

    function setOpen(d, open) {
      const was = d.status;
      d.open = open;
      d.status = deviceStatus(open);
      if (was !== 'healthy' && d.status === 'healthy') d.recoveredAt = sim.t;
    }

    function store({ device, reading, sentAt }) {
      const d = sim.devices[device];
      sim.stored += 1;
      d.lastSeen = sentAt;
      d.lastTemp = reading.temp;
      const actions = evaluate(reading, d.open);
      for (const a of actions) {
        if (a.kind === 'resolve') log('INFO', `alert resolved ${d.host} ${a.rule}${a.message && `: ${a.message}`}`);
        else if (d.open[a.rule] !== a.severity) log('ERROR', `alert opened ${d.host} ${a.rule} ${a.severity}: ${a.message}`);
        else {
          const rule = RULES.find((r) => r.name === a.rule);
          if (rule && a.value <= rule.warning) log('INFO', `alert stays open ${d.host} ${a.rule}: ${a.message}, clears at ${rule.clearAt}${rule.unit}`);
        }
      }
      setOpen(d, applyActions(d.open, actions));
    }

    function arrive(m) {
      if (m.stage === 'toKafka') m.stage = 'toWorker';
      else if (m.stage === 'toWorker') {
        m.stage = m.bad ? 'toDlq' : 'toDb';
        if (m.bad) {
          const d = sim.devices[m.device];
          d.rejectedAt = sim.t;
          d.rejection = m.bad.error;
          log('WARNING', `message dead-lettered ${d.host} stage=${m.bad.stage} error="${m.bad.error}"`);
        }
      } else {
        if (m.stage === 'toDlq') sim.deadLettered += 1;
        else store(m);
        m.stage = 'done';
      }
      m.progress = 0;
    }

    function sweep() {
      for (const d of sim.devices) {
        if (sim.t - d.lastSeen <= OFFLINE_AFTER || 'offline' in d.open) continue;
        setOpen(d, { ...d.open, offline: 'critical' });
        log('ERROR', `alert opened ${d.host} offline critical: No health report for over 15 minutes`);
      }
    }

    function tick() {
      sim.t += 1;
      sim.devices.forEach((d, i) => { if (sim.t >= d.nextReportAt) report(d, i); });
      for (const m of sim.messages) {
        if (m.sentAt === sim.t) continue;
        m.progress = ((sim.t - m.sentAt) % HOP) / HOP;
        if (m.progress === 0) arrive(m);
      }
      sim.messages = sim.messages.filter((m) => m.stage !== 'done');
      if (sim.t % SWEEP_EVERY === 0) sweep();
    }

    sim.step = (dt) => {
      owed += dt;
      while (owed > 1 - 1e-6) { owed -= 1; tick(); }
    };
    return sim;
  }

  // Shown on a loop until a visitor takes over: a device overheats and recovers, then a bad message.
  const QUIET = 3600, GAP = 400;
  function createStory(sim) {
    const story = { focus: 2, leading: true }; // leading: the page follows the story, not the visitor
    let next = 'overheat', startAt = sim.t + 240, waitingFor = null;
    story.step = () => {
      if (waitingFor && waitingFor()) { waitingFor = null; startAt = sim.t + GAP; }
      if (waitingFor || sim.t < startAt) return;
      if (!sim.devices.slice(0, CLICKABLE).every((d) => d.status === 'healthy' && !d.fault && !d.badNext)) return;
      if (next === 'overheat') {
        const since = sim.t;
        story.focus = 2;
        waitingFor = () => sim.devices[2].recoveredAt > since;
      } else {
        const before = sim.t;
        story.focus = 1;
        waitingFor = () => sim.devices[1].rejectedAt > before;
      }
      story.leading = true;
      sim.trigger(story.focus, next);
      next = next === 'overheat' ? 'bad' : 'overheat';
    };
    story.takeOver = () => { story.leading = false; waitingFor = null; next = 'overheat'; startAt = sim.t + QUIET; };
    return story;
  }

  // What is going on with one device, in plain words.
  function caption(sim, index) {
    const d = sim.devices[index], kind = d.fault && d.fault.kind;
    if (d.status === 'offline') return `Nothing from ${d.host} for over 15 minutes, so it's marked offline.`;
    if (kind === 'offline') return `${d.host} has gone silent. If nothing arrives for 15 minutes, it counts as offline.`;
    if (d.badNext) return `The next message from ${d.host} will be broken.`;
    const broken = sim.messages.find((m) => m.device === index && m.bad);
    if (broken && broken.stage !== 'toDlq') return `${d.host} sent a broken message. Watch what the worker does with it.`;
    if (!kind && d.status === 'healthy' && sim.t - d.rejectedAt < 600) return `The worker rejected ${d.host}'s message and set it aside. Nothing bad was stored.`;
    if ('cpu_temp_high' in d.open) {
      return d.lastTemp <= 75
        ? `${d.host} is down to ${d.lastTemp} °C, but the alert stays open until 70 °C so it can't flicker.`
        : `${d.host} reported ${d.lastTemp} °C, so an alert is open.`;
    }
    if ('service_down' in d.open) return `${d.host} says a service has failed, so an alert is open.`;
    if (kind === 'overheat') return `${d.host} is overheating. The platform finds out with its next report.`;
    if (kind === 'service') return `A service crashed on ${d.host}. The platform finds out with its next report.`;
    if (sim.t - d.recoveredAt < 600) return `${d.host} is fine again, and its alert closed by itself.`;
    return `${d.host} is healthy. Break it with one of the buttons.`;
  }

  const api = { TIMING, BAD_MESSAGES, evaluate, applyActions, deviceStatus, createSim, createStory, caption };
  if (typeof module !== 'undefined') module.exports = api;
  else root.Edgeio = api;
})(this);
