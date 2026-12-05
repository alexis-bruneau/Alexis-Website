/* ═══════════════════════════════════════════════════════════
   A TRACED LOOP -> ONE SIMPLE POLYGON (D60). Screen pixels in, screen pixels out; no map, no server.

   The stroke is filled into a small bitmap and the outline of what it fills is read back, so a gap, an overshoot, a
   figure eight or a shaky hand need no case of their own: fill (a gap closes with a straight line), shave off slivers,
   keep the biggest piece, walk its outer edge, smooth it, and reduce it to a few dozen corners that never cross.

   window.drawShape.fromLoop(points)   points: [[x, y], ...] as traced
       {tap: true}                     a tap or a flick: nothing was meant
       {ring: null}                    no area in it (a line)
       {ring: [[x, y], ...], kept}     kept: the share of the filled surface the shape holds (1 unless there were two loops)
   ═══════════════════════════════════════════════════════════ */
(function drawShape() {
  const GRID = 600;              // longest side of the bitmap
  const TARGET = 40;             // corners aimed for
  const MOST = 50;               // the server's limit (analytics/drawn_area.py), never exceeded
  const MIN_LENGTH = 60, MIN_SPAN = 26;     // shorter or tighter than this is an accidental touch
  const MIN_WIDTH = 11;          // a loop whose mean width is under this holds nothing

  const dist = (a, b) => Math.hypot(a[0] - b[0], a[1] - b[1]);
  const pathLength = (pts) => pts.reduce((sum, p, i) => (i ? sum + dist(pts[i - 1], p) : 0), 0);
  const area = (ring) => Math.abs(ring.reduce((sum, p, i) => {
    const q = ring[(i + 1) % ring.length];
    return sum + p[0] * q[1] - q[0] * p[1];
  }, 0)) / 2;
  const cross = (o, a, b) => (a[0] - o[0]) * (b[1] - o[1]) - (a[1] - o[1]) * (b[0] - o[0]);

  const onSegment = (a, b, p) => Math.abs(cross(a, b, p)) < 1e-9 && p[0] >= Math.min(a[0], b[0]) && p[0] <= Math.max(a[0], b[0])
    && p[1] >= Math.min(a[1], b[1]) && p[1] <= Math.max(a[1], b[1]);
  function segmentsTouch(a, b, c, d) {
    const d1 = cross(c, d, a), d2 = cross(c, d, b), d3 = cross(a, b, c), d4 = cross(a, b, d);
    if (((d1 > 0 && d2 < 0) || (d1 < 0 && d2 > 0)) && ((d3 > 0 && d4 < 0) || (d3 < 0 && d4 > 0))) return true;
    return onSegment(c, d, a) || onSegment(c, d, b) || onSegment(a, b, c) || onSegment(a, b, d);
  }
  function isSimple(ring) {
    const n = ring.length;
    if (n < 3) return false;
    for (let i = 0; i < n; i++) {
      for (let j = i + 2; j < n; j++) {
        if (i === 0 && j === n - 1) continue;
        if (segmentsTouch(ring[i], ring[i + 1], ring[j], ring[(j + 1) % n])) return false;
      }
    }
    return true;
  }

  // ───────── the bitmap ─────────
  /** Square dilation (grow) or erosion by r pixels, one axis at a time. */
  function slide(mask, w, h, r, grow) {
    const pass = (src, lines, length, at) => {
      const out = new Uint8Array(src.length);
      for (let l = 0; l < lines; l++) {
        let set = 0;
        const get = (i) => (i >= 0 && i < length ? src[at(l, i)] : 0);
        for (let i = -r; i < r; i++) set += get(i);
        for (let i = 0; i < length; i++) {
          set += get(i + r);
          out[at(l, i)] = grow ? (set > 0 ? 1 : 0) : (set === 2 * r + 1 ? 1 : 0);
          set -= get(i - r);
        }
      }
      return out;
    };
    return pass(pass(mask, h, w, (y, x) => y * w + x), w, h, (x, y) => y * w + x);
  }

  function largestPiece(mask, w, h) {
    const label = new Int32Array(w * h);
    let best = 0, bestSize = 0, total = 0, next = 0;
    const stack = [];
    for (let start = 0; start < mask.length; start++) {
      if (!mask[start] || label[start]) continue;
      const id = ++next;
      let size = 0;
      label[start] = id;
      stack.push(start);
      while (stack.length) {
        const i = stack.pop(), x = i % w;
        size++;
        for (const j of [x > 0 ? i - 1 : -1, x < w - 1 ? i + 1 : -1, i - w, i + w]) {
          if (j >= 0 && j < mask.length && mask[j] && !label[j]) { label[j] = id; stack.push(j); }
        }
      }
      total += size;
      if (size > bestSize) { bestSize = size; best = id; }
    }
    const out = new Uint8Array(w * h);
    for (let i = 0; i < out.length; i++) out[i] = best && label[i] === best ? 1 : 0;
    return { mask: out, kept: total ? bestSize / total : 0 };
  }

  /** The outer edge of the piece, walking pixel sides. Corner-to-corner touches are filled first, so the walk never
      passes through a point twice. */
  function outline(mask, w, h) {
    for (let changed = true; changed;) {
      changed = false;
      for (let y = 0; y < h - 1; y++) {
        for (let x = 0; x < w - 1; x++) {
          const a = y * w + x, b = a + 1, c = a + w, d = c + 1;
          if (mask[a] && mask[d] && !mask[b] && !mask[c]) { mask[b] = 1; changed = true; }
          else if (mask[b] && mask[c] && !mask[a] && !mask[d]) { mask[a] = 1; changed = true; }
        }
      }
    }
    const on = (x, y) => x >= 0 && y >= 0 && x < w && y < h && mask[y * w + x] === 1;
    const first = mask.indexOf(1);
    if (first < 0) return [];
    const sx = first % w, sy = Math.floor(first / w);
    // directions east, south, west, north; for each, the pixels ahead-left and ahead-right of the corner reached
    const step = [[1, 0], [0, 1], [-1, 0], [0, -1]];
    const left = [[0, -1], [0, 0], [-1, 0], [-1, -1]], right = [[0, 0], [-1, 0], [-1, -1], [0, -1]];
    const ring = [];
    let x = sx, y = sy, dir = 0;
    do {
      ring.push([x, y]);
      x += step[dir][0];
      y += step[dir][1];
      if (on(x + left[dir][0], y + left[dir][1])) dir = (dir + 3) % 4;
      else if (!on(x + right[dir][0], y + right[dir][1])) dir = (dir + 1) % 4;
    } while ((x !== sx || y !== sy) && ring.length < 4 * w * h);
    return ring;
  }

  // ───────── the outline -> a few corners ─────────
  const smooth = (ring, r) => ring.map((_, i) => {
    let x = 0, y = 0;
    for (let k = -r; k <= r; k++) {
      const p = ring[(i + k + ring.length) % ring.length];
      x += p[0];
      y += p[1];
    }
    return [x / (2 * r + 1), y / (2 * r + 1)];
  });

  function reduce(pts, tolerance) {             // Douglas-Peucker on an open path
    if (pts.length < 3) return pts;
    const a = pts[0], b = pts[pts.length - 1], length = dist(a, b);
    let far = 0, index = 0;
    for (let i = 1; i < pts.length - 1; i++) {
      const t = length
        ? Math.max(0, Math.min(1, ((pts[i][0] - a[0]) * (b[0] - a[0]) + (pts[i][1] - a[1]) * (b[1] - a[1])) / (length * length)))
        : 0;
      const d = dist(pts[i], [a[0] + t * (b[0] - a[0]), a[1] + t * (b[1] - a[1])]);
      if (d > far) { far = d; index = i; }
    }
    if (far <= tolerance) return [a, b];
    return reduce(pts.slice(0, index + 1), tolerance).slice(0, -1).concat(reduce(pts.slice(index), tolerance));
  }
  function reduceRing(ring, tolerance) {
    let opposite = 0;
    ring.forEach((p, i) => { if (dist(p, ring[0]) > dist(ring[opposite], ring[0])) opposite = i; });
    return reduce(ring.slice(0, opposite + 1), tolerance).slice(0, -1)
      .concat(reduce(ring.slice(opposite).concat([ring[0]]), tolerance).slice(0, -1));
  }
  /** The finest outline with at most TARGET corners; a finer one if that one crosses itself. */
  function fewCorners(ring) {
    let low = 1.2, high = GRID / 4;
    if (reduceRing(ring, low).length <= TARGET) high = low;
    for (let i = 0; i < 14 && high - low > 0.1; i++) {
      const mid = (low + high) / 2;
      if (reduceRing(ring, mid).length <= TARGET) high = mid;
      else low = mid;
    }
    for (let tolerance = high; tolerance > 0.5; tolerance *= 0.8) {
      const out = reduceRing(ring, tolerance);
      if (out.length > MOST) break;
      if (isSimple(out)) return out;
    }
    return hull(ring);
  }
  function hull(pts) {                          // last resort: a convex shape never crosses itself
    const sorted = [...pts].sort((a, b) => a[0] - b[0] || a[1] - b[1]);
    const half = (list) => list.reduce((out, p) => {
      while (out.length > 1 && cross(out[out.length - 2], out[out.length - 1], p) <= 0) out.pop();
      out.push(p);
      return out;
    }, []).slice(0, -1);
    const out = half(sorted).concat(half(sorted.reverse()));
    return out.filter((_, i) => i % Math.ceil(out.length / TARGET) === 0);
  }

  function fromLoop(points) {
    const xs = points.map((p) => p[0]), ys = points.map((p) => p[1]);
    const minX = Math.min(...xs), minY = Math.min(...ys), spanX = Math.max(...xs) - minX, spanY = Math.max(...ys) - minY;
    if (pathLength(points) < MIN_LENGTH || Math.hypot(spanX, spanY) < MIN_SPAN) return { tap: true, ring: null };

    const pad = 24, x0 = minX - pad, y0 = minY - pad;
    const scale = Math.min(1, GRID / (Math.max(spanX, spanY) + 2 * pad));
    const w = Math.ceil((spanX + 2 * pad) * scale), h = Math.ceil((spanY + 2 * pad) * scale);
    const canvas = document.createElement("canvas");
    canvas.width = w;
    canvas.height = h;
    const g = canvas.getContext("2d", { willReadFrequently: true });
    g.beginPath();
    points.forEach((p, i) => g[i ? "lineTo" : "moveTo"]((p[0] - x0) * scale, (p[1] - y0) * scale));
    g.closePath();
    g.fill("nonzero");
    const alpha = g.getImageData(0, 0, w, h).data;
    let mask = new Uint8Array(w * h);
    for (let i = 0; i < mask.length; i++) mask[i] = alpha[i * 4 + 3] > 127 ? 1 : 0;
    // shrink then grow back: the slivers and tails of an overshoot disappear
    const r = Math.max(1, Math.round(4 * scale));
    mask = slide(slide(mask, w, h, r, false), w, h, r, true);

    const piece = largestPiece(mask, w, h);
    const edge = outline(piece.mask, w, h);
    const back = (p) => [p[0] / scale + x0, p[1] / scale + y0];
    if (edge.length < 8) return { ring: null };
    const traced = edge.map(back);
    if (2 * area(traced) / pathLength(traced) < MIN_WIDTH) return { ring: null };
    return { ring: fewCorners(smooth(edge, Math.max(2, Math.round(4 * scale)))).map(back), kept: piece.kept };
  }

  window.drawShape = { fromLoop };
})();
