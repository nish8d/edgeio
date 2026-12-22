// Pixel art. Everything is filled rectangles on a small canvas that CSS scales up.
(function (root) {
  const COLORS = ['#5ec8ff', '#ffd166', '#ff9f5e', '#c79bff', '#6ff0b0'];
  const HOT = '#ff7a3c', WARN = '#ffcf6b';

  const shade = (hex, k) => '#' + [1, 3, 5].map((i) =>
    Math.round(parseInt(hex.slice(i, i + 2), 16) * k).toString(16).padStart(2, '0')).join('');

  const pen = (ctx, ox, oy) => (color, x, y, w, h) => {
    ctx.fillStyle = color;
    ctx.fillRect(Math.round(ox + x), Math.round(oy + y), w, h);
  };
  const frame = (p, color, bg, w, h) => { p(color, 0, 0, w, h); p(bg, 1, 1, w - 2, h - 2); };

  // A small edge box, 30x20: antenna, screen, vents and a light.
  function drawDevice(ctx, x, y, { kind, color }, time, theme) {
    const p = pen(ctx, x, y);
    const off = kind === 'offline', hot = kind === 'overheat';
    const line = off ? theme.dim : hot ? HOT : color;
    p(line, 24, 0, 1, 6); p(line, 22, 0, 5, 1);
    p(line, 0, 6, 30, 13); p(off ? theme.bg : shade(line, hot ? 0.45 : 0.22), 1, 7, 28, 11);
    p(line, 3, 19, 3, 1); p(line, 24, 19, 3, 1);
    p(theme.bg, 3, 9, 12, 7);
    if (off) {
      for (let i = 0; i < 4; i++) { p(theme.dim, 7 + i, 11 + i, 1, 1); p(theme.dim, 10 - i, 11 + i, 1, 1); }
    } else if (kind === 'service') {
      if (time % 0.8 < 0.5) { p(theme.err, 8, 10, 2, 3); p(theme.err, 8, 14, 2, 1); }
    } else { // a little load graph
      for (let i = 0; i < 5; i++) {
        const h = hot ? 5 : 1 + Math.round(1.5 + 1.5 * Math.sin(time * 2 + i * 1.7 + x + y));
        p(line, 4 + i * 2, 15 - h, 1, h);
      }
    }
    for (let i = 0; i < 3; i++) p(off ? theme.dim : shade(line, 0.7), 18 + i * 2, 9, 1, 5);
    const light = off ? theme.dim : kind === 'service' ? theme.err : hot ? '#ffffff' : line;
    if (off || time % 1.2 < 0.8) p(light, 25, 14, 2, 2);
    if (hot) { // steam
      for (let i = 0; i < 4; i++) {
        const k = (time * 0.9 + i * 0.27) % 1;
        p(shade('#ffffff', 0.9 - k * 0.6), 4 + i * 5 + (Math.floor(k * 6) % 2), 4 - Math.round(k * 7), 1, 2);
      }
    }
  }

  // The 45 devices that only show up on the board.
  function drawCrowd(ctx, x, y, time, theme) {
    const p = pen(ctx, x, y);
    for (let i = 0; i < 12; i++) {
      const cx = (i % 6) * 5, cy = Math.floor(i / 6) * 6;
      p(theme.muted, cx, cy, 4, 4); p(theme.bg, cx + 1, cy + 1, 2, 2);
      if ((time * 2 + i * 1.3) % 4 < 1) p(theme.accent, cx + 1, cy + 1, 1, 1);
    }
  }

  // Six lanes, one per partition.
  function drawKafka(ctx, x, y, { w, h }, time, theme) {
    const p = pen(ctx, x, y);
    frame(p, theme.accent, theme.bg, w, h);
    const lane = (h - 6) / 6;
    for (let i = 0; i < 6; i++) {
      const ly = Math.round(3 + i * lane + lane / 2) - 2;
      p(theme.panel, 3, ly, w - 6, 5);
      for (let k = 0; k < 3; k++) {
        const at = (time * 9 + i * 5 + (k * (w - 6)) / 3) % (w - 6);
        p(theme.dim, 3 + Math.min(at, w - 9), ly + 1, 3, 3);
      }
    }
  }

  // A terminal with a tick or a cross for the latest message, and Meowch on top.
  function drawWorker(ctx, x, y, { w, h, rejecting }, time, theme) {
    const p = pen(ctx, x, y), c = rejecting ? theme.err : theme.accent;
    frame(p, c, theme.bg, w, h);
    p(c, 1, 1, w - 2, 3);
    const cx = Math.round(w / 2) - 5, cy = Math.round(h / 2) - 3;
    if (rejecting) for (let i = 0; i < 9; i++) { p(c, cx + i, cy + i, 2, 2); p(c, cx + 8 - i, cy + i, 2, 2); }
    else {
      for (let i = 0; i < 3; i++) p(c, cx + i, cy + 4 + i, 2, 2);
      for (let i = 0; i < 6; i++) p(c, cx + 3 + i, cy + 6 - i, 2, 2);
    }
    for (let i = 0; i < 3; i++) p(time * 3 % 3 > i ? c : theme.dim, 4 + i * 4, h - 5, 2, 2);
    drawCat(ctx, x + w - 19, y - 12, time, theme.accent);
  }

  function drawDb(ctx, x, y, { w, h }, time, theme) {
    const p = pen(ctx, x, y), c = theme.accent;
    p(c, 3, 0, w - 6, 1); p(c, 1, 1, w - 2, 1); p(c, 0, 2, w, h - 4); p(c, 1, h - 2, w - 2, 1); p(c, 3, h - 1, w - 6, 1);
    p(theme.bg, 1, 3, w - 2, h - 6); p(theme.bg, 3, h - 3, w - 6, 1);
    for (let i = 0; i < 3; i++) {
      const ry = Math.round(((i + 1) * h) / 4);
      p(c, 1, ry, w - 2, 1);
      if ((time * 1.5) % 3 > i) p(theme.dim, 4, ry + 3, w - 12, 2);
    }
  }

  function drawDlq(ctx, x, y, { w, h, count }, time, theme) {
    const p = pen(ctx, x, y), c = count ? theme.err : theme.dim;
    p(c, 0, 3, 1, h - 3); p(c, w - 1, 3, 1, h - 3); p(c, 0, h - 1, w, 1);
    p(c, 0, 3, 5, 1); p(c, w - 5, 3, 5, 1);
    const across = Math.floor((w - 4) / 6);
    for (let i = 0; i < Math.min(count, across * 2); i++) {
      drawPacket(ctx, x + 5 + (i % across) * 6, y + h - 4 - Math.floor(i / across) * 6, theme.err, true, theme);
    }
  }

  // One tile per device. Each status has its own shape as well as its own colour.
  function drawTile(ctx, x, y, size, status, fresh, theme) {
    const p = pen(ctx, x, y), s = size;
    if (status === 'healthy') p(fresh ? '#ffffff' : theme.accent, 1, 1, s - 2, s - 2);
    else if (status === 'warning') { p(WARN, 0, s - 3, s, 3); p(WARN, 2, s - 5, s - 4, 2); }
    else if (status === 'offline') { p(theme.muted, 0, 0, s, s); p(theme.bg, 1, 1, s - 2, s - 2); }
    else for (let i = 0; i < s - 1; i++) { p(theme.err, i, i, 2, 2); p(theme.err, s - 2 - i, i, 2, 2); }
  }

  // (x, y) is the centre. A broken message is a red, torn packet.
  function drawPacket(ctx, x, y, color, bad, theme) {
    const p = pen(ctx, x, y);
    if (!bad) { p(color, -2, -1, 4, 3); return; }
    p(theme.err, -2, -2, 2, 2); p(theme.err, 1, -2, 2, 2); p(theme.err, -1, 0, 3, 1);
    p(theme.err, -2, 1, 2, 2); p(theme.err, 1, 1, 2, 2);
  }

  const GLYPHS = {
    S: '111100111001111', I: '111010010010111', M: '101111111101101', U: '101101101101111', L: '100100100100111',
    A: '010101111101101', T: '111010010010010', O: '111101101101111', N: '110101101101101',
  };
  const textWidth = (text, k) => (text.length * 4 - 1) * k;
  function drawText(ctx, text, x, y, k, color) {
    const p = pen(ctx, x, y);
    [...text].forEach((ch, n) => [...GLYPHS[ch]].forEach((bit, i) => {
      if (bit === '1') p(color, (n * 4 + (i % 3)) * k, Math.floor(i / 3) * k, k, k);
    }));
  }

  // Drawn into the picture so it also shows in screenshots.
  function drawSimulationLabel(ctx, centre, y, k) {
    const w = textWidth('SIMULATION', k) + 6 * k, h = 9 * k, p = pen(ctx, Math.round(centre - w / 2), y);
    p(WARN, 0, 0, w, h); p('#15120a', 1, 1, w - 2, h - 2);
    drawText(ctx, 'SIMULATION', Math.round(centre - w / 2) + 3 * k, y + 2 * k, k, WARN);
  }

  // Meowch, from the portfolio, facing right.
  const CAT = ['...........#...#', '...........##.##', '...........#####', '...........#o#o#', '...........#####',
    '.........######.', '........#######.', '........#######.', '.#......#######.', '.#......#######.',
    '..#.....#######.', '...######.#.#...'];
  function drawCat(ctx, x, y, time, color) {
    const p = pen(ctx, x, y), blink = time % 4 > 3.8;
    CAT.forEach((row, j) => [...row].forEach((ch, i) => {
      if (ch !== '#' && !(ch === 'o' && blink)) return;
      p(color, i - (i < 2 && j < 10 && time % 5 > 4.4 ? 1 : 0), j, 1, 1); // the tail tip flicks now and then
    }));
  }

  root.EdgeioArt = {
    COLORS, shade, drawDevice, drawCrowd, drawKafka, drawWorker, drawDb, drawDlq, drawTile, drawPacket, drawSimulationLabel,
  };
})(window);
