// Draws the scene and connects it to the simulation and the buttons.
(function () {
  const { createSim, createStory, caption } = window.Edgeio;
  const art = window.EdgeioArt;
  const $ = (id) => document.getElementById(id);
  const scene = $('scene'), canvas = $('canvas'), ctx = canvas.getContext('2d');

  const SPEED = 60;       // simulated seconds per real second
  const MAX_FRAME = 0.1;  // real seconds; a hidden tab must not jump ahead
  const LOG_LINES = 5;
  const CLICKABLE = 5;
  const DEV_W = 30, DEV_H = 20;

  const css = getComputedStyle(document.documentElement);
  const theme = {};
  for (const name of ['bg', 'accent', 'dim', 'muted', 'err', 'panel']) theme[name] = css.getPropertyValue('--' + name).trim();

  const sim = createSim();
  sim.step(400);          // open with reports already flowing
  const story = createStory(sim);
  let clock = 10;         // real seconds of animation
  let playing = !window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  let selected = story.focus;
  const stored = sim.devices.map((d) => ({ seen: d.lastSeen, at: -1 }));
  const current = () => (story.leading ? story.focus : selected);

  // ---- layout: art pixels, recomputed on resize ----
  let L;
  function layout() {
    const dpr = window.devicePixelRatio || 1;
    const cssW = scene.parentElement.clientWidth;
    const compact = cssW < 680;
    // Whole-number scale keeps every art pixel the same size.
    const scale = Math.max(1, Math.floor((cssW * dpr) / (compact ? 196 : 330)));
    const px = scale / dpr;
    const W = Math.floor((cssW * dpr) / scale);
    const pitch = compact ? 36 : 30, top = 8;
    const cable = compact ? DEV_W + 4 : 66;
    const tile = compact ? 7 : 8, step = tile + 2;
    const sizes = compact ? [26, 28, 24, step * 5 - 2] : [40, 42, 34, step * 5 - 2];
    const gap = (W - 2 - cable - sizes.reduce((a, b) => a + b)) / 4;
    const xs = [];
    sizes.reduce((x, w) => { xs.push(Math.round(x + gap)); return x + gap + w; }, cable);
    const cy = top + Math.round(pitch * 2.5) + 4;
    const box = (i, h) => ({ x: xs[i], y: cy - h / 2, w: sizes[i], h });
    const kafka = box(0, 60), worker = box(1, 40), db = box(2, 44), board = box(3, step * 10 - 2);
    const dlq = { x: worker.x - 2, w: worker.w + 4, y: cy + (compact ? 48 : 40), h: 20 };
    const turns = (compact ? [3, 6, 9, 9, 6, 3] : [6, 12, 18, 18, 12, 6]);
    const rows = turns.map((d, i) => {
      const y = top + pitch * i, mid = y + (i < CLICKABLE ? 12 : 5), port = kafka.y + 8 + i * 9;
      return { y, mid, path: polyline([[cable, mid], [kafka.x - d, mid], [kafka.x - d, port], [kafka.x, port]]) };
    });
    const flat = (a, b) => polyline([[a.x + a.w, cy], [b.x, cy]]);
    const H = top + pitch * CLICKABLE + (compact ? 26 : 18);
    L = {
      W, H, px, compact, cable, tile, step, cy, rows, kafka, worker, db, board, dlq,
      hops: {
        toWorker: flat(kafka, worker), toDb: flat(worker, db), toBoard: flat(db, board),
        toDlq: polyline([[worker.x + worker.w / 2, worker.y + worker.h], [worker.x + worker.w / 2, dlq.y + dlq.h - 5]]),
      },
    };
    canvas.width = W * scale;
    canvas.height = H * scale;
    canvas.style.width = W * px + 'px';
    canvas.style.height = H * px + 'px';
    ctx.setTransform(scale, 0, 0, scale, 0, 0);
    scene.style.height = H * px + 'px';
    scene.classList.toggle('compact', compact);

    const place = (el, x, y) => Object.assign(el.style, { left: x * px + 'px', top: y * px + 'px' });
    buttons.forEach((b, i) => {
      place(b, 0, rows[i].y - 5);
      b.style.width = (compact ? cable + 3 : cable - 2) * px + 'px';
      b.style.height = (pitch - 1) * px + 'px';
      b.style.setProperty('--text-x', (compact ? 1 : DEV_W + 5) * px + 'px');
    });
    place($('crowd-label'), compact ? 1 : DEV_W + 5, rows[5].y + (compact ? 12 : 1));
    for (const [id, b] of [['kafka', kafka], ['worker', worker], ['db', db], ['board', board], ['dlq', dlq]]) {
      const label = $(id + '-label');
      const half = label.offsetWidth / 2 / px; // keep the words inside the scene on narrow screens
      place(label, Math.min(b.x + b.w / 2, W - half), b.y + b.h + 2);
    }
    draw();
  }

  function polyline(points) {
    let length = 0;
    const legs = points.slice(1).map((b, k) => {
      const a = points[k], len = Math.abs(b[0] - a[0]) + Math.abs(b[1] - a[1]);
      const leg = { a, b, start: length, len };
      length += len;
      return leg;
    });
    return { legs, length };
  }
  function pointOn({ legs, length }, at) {
    const s = at * length;
    const leg = legs.find((l) => s <= l.start + l.len) || legs[legs.length - 1];
    const k = leg.len ? Math.min(1, (s - leg.start) / leg.len) : 0;
    return [leg.a[0] + (leg.b[0] - leg.a[0]) * k, leg.a[1] + (leg.b[1] - leg.a[1]) * k];
  }

  // ---- drawing ----
  function drawWire(path, color) {
    ctx.fillStyle = color;
    for (const { a, b } of path.legs) {
      ctx.fillRect(Math.round(Math.min(a[0], b[0])), Math.round(Math.min(a[1], b[1])),
        Math.round(Math.abs(b[0] - a[0])) + 1, Math.round(Math.abs(b[1] - a[1])) + 1);
    }
  }

  function draw() {
    if (!L) return;
    const { kafka, worker, db, board, dlq } = L;
    ctx.clearRect(0, 0, L.W, L.H);
    L.rows.forEach((row, i) => drawWire(row.path, i < CLICKABLE ? art.shade(art.COLORS[i], 0.36) : theme.dim));
    Object.entries(L.hops).forEach(([name, path]) => drawWire(path, name === 'toDlq' && sim.deadLettered ? theme.err : theme.dim));

    art.drawKafka(ctx, kafka.x, kafka.y, kafka, clock, theme);
    art.drawDb(ctx, db.x, db.y, db, clock, theme);
    art.drawDlq(ctx, dlq.x, dlq.y, { ...dlq, count: sim.deadLettered }, clock, theme);
    const packets = [...sim.messages].sort((a, b) => (a.device < CLICKABLE) - (b.device < CLICKABLE)); // the five on top
    for (const m of packets) {
      const path = m.stage === 'toKafka' ? L.rows[Math.min(m.device, CLICKABLE)].path : L.hops[m.stage];
      const [x, y] = pointOn(path, m.progress);
      art.drawPacket(ctx, Math.round(x), Math.round(y), art.COLORS[m.device] || theme.muted, m.bad, theme);
    }
    const rejecting = sim.messages.some((m) => m.stage === 'toDlq');
    art.drawWorker(ctx, worker.x, worker.y, { ...worker, rejecting }, clock, theme);

    sim.devices.slice(0, CLICKABLE).forEach((d, i) =>
      art.drawDevice(ctx, 1, L.rows[i].y, { kind: d.fault && d.fault.kind, color: art.COLORS[i] }, clock, theme));
    art.drawCrowd(ctx, 1, L.rows[CLICKABLE].y, clock, theme);
    sim.devices.forEach((d, i) => {
      const x = board.x + (i % 5) * L.step, y = board.y + Math.floor(i / 5) * L.step;
      art.drawTile(ctx, x, y, L.tile, d.status, clock - stored[i].at < 0.25, theme);
    });
    art.drawSimulationLabel(ctx, (kafka.x + db.x + db.w) / 2, 1, L.compact ? 1 : 2);
  }

  // ---- words around the picture ----
  const setText = (el, text) => { if (el.textContent !== text) el.textContent = text; };
  let shownLog = null;
  function updateText() {
    const d = sim.devices[current()];
    setText($('caption'), caption(sim, current()));
    // Read captions out only once the visitor is the one breaking things.
    const live = story.leading ? 'off' : 'polite';
    if ($('caption').getAttribute('aria-live') !== live) $('caption').setAttribute('aria-live', live);
    setText($('target'), d.host);
    const count = (status) => sim.devices.filter((x) => x.status === status).length;
    setText($('board-count'), `${count('healthy')}/50 healthy`);
    $('board-count').classList.toggle('err', count('healthy') < 50);
    setText($('dlq-count'), `${sim.deadLettered} rejected`);
    buttons.forEach((b, i) => {
      const { status, host } = sim.devices[i];
      setText(b.querySelector('.dev-status'), status === 'healthy' ? '' : status);
      b.setAttribute('aria-pressed', String(i === current()));
      b.setAttribute('aria-label', `Select ${host}, ${status}`);
    });
    const last = sim.events[sim.events.length - 1] || null;
    if (last !== shownLog || !$('log').firstChild) {
      shownLog = last;
      const lines = sim.events.length ? sim.events.slice(-LOG_LINES) : [{ clock: '', level: 'INFO', text: 'No alerts yet.' }];
      $('log').replaceChildren(...lines.map((l) => {
        const div = document.createElement('div');
        div.className = l.level.toLowerCase();
        div.textContent = `${l.clock} ${l.text}`.trim();
        div.title = l.text;
        return div;
      }));
    }
  }

  // ---- buttons ----
  function select(index) {
    selected = index;
    story.takeOver();
  }
  const buttons = sim.devices.slice(0, CLICKABLE).map((d, i) => {
    const b = document.createElement('button');
    b.type = 'button';
    b.className = 'dev';
    for (const [cls, text] of [['dev-name', d.host], ['dev-status', '']]) {
      const span = document.createElement('span');
      span.className = cls;
      span.textContent = text;
      b.append(span);
    }
    b.addEventListener('click', () => { select(i); updateText(); });
    scene.append(b);
    return b;
  });
  document.querySelectorAll('[data-fault]').forEach((b) => b.addEventListener('click', () => {
    select(current());
    sim.trigger(selected, b.dataset.fault);
    setPlaying(true);
    updateText();
    draw();
  }));

  function setPlaying(on) {
    playing = on;
    $('play').textContent = on ? 'pause' : 'play';
  }
  $('play').addEventListener('click', () => setPlaying(!playing));

  // ---- the loop ----
  function advance(dt) {
    clock += dt;
    story.step();
    sim.step(dt * SPEED);
    sim.devices.forEach((d, i) => {
      if (d.lastSeen !== stored[i].seen) stored[i] = { seen: d.lastSeen, at: clock };
    });
  }

  let last = performance.now();
  function frame(now) {
    const dt = Math.min(MAX_FRAME, (now - last) / 1000);
    last = now;
    if (playing && dt > 0) { advance(dt); draw(); updateText(); }
    requestAnimationFrame(frame);
  }

  $('interactive').hidden = false;
  setPlaying(playing);
  layout();
  updateText();
  new ResizeObserver(layout).observe(scene.parentElement);
  requestAnimationFrame(frame);
})();
