/* ═══════════════════════════════════════════════════════════
   DRAW AN AREA (D59, D60): one polygon on the map, for both maps. Trace a loop around it, check it, OK.
   While tracing, one finger (or the mouse button) draws and the map holds still; two fingers and the wheel still zoom and
   pan. Lifting closes the loop (drawshape.js makes the polygon). Then OK or Redraw; Cancel or Esc at any time.
   The page decides what the shape filters (neighbourhoods.js, chat.js); the server decides whether it is a good shape
   (redfin/analytics/drawn_area.py), so its limits are not repeated here.
   Uses the page's global `map`; load after map.js / active.js and drawshape.js.

   window.drawArea:
     points()               the shape as [[lat, lng], ...] (not closed), or null
     isDrawing()
     start({done, cancel})  draw a new shape; done(points) once OK is pressed and the server accepts it
     cancel()               stop drawing; the previous shape comes back
     set(points)            put a shape on the map (null: none) without telling anyone
     show(how)              "edit" (solid outline, Redraw and Clear) | "held" (dashed outline only) | "none"
     onChange(fn)           fn(points | null): the shape was redrawn or cleared with the toolbar
   ═══════════════════════════════════════════════════════════ */
(function drawAreaTool() {
  if (typeof map === "undefined" || !window.L || !window.drawShape) return;
  const TOUCH = window.matchMedia("(pointer: coarse)");
  const ENDPOINT = document.body.classList.contains("active-map") ? "/active-points" : "/filtered-points";
  const NO_AREA = "Draw a loop around the homes you want";
  const color = () => (typeof cssVar === "function" ? cssVar("--accent", "#0f6b5c") : "#0f6b5c");
  const box = map.getContainer();

  let shape = null;               // the shape in use
  let how = "none";               // how it is shown
  // while drawing: {done, cancel, hidden, handlers, points (the traced shape, waiting for OK), check, error, note, busy}
  let draft = null;
  const listeners = [];
  const group = L.layerGroup().addTo(map);
  const trail = L.layerGroup().addTo(map);       // the line under the finger

  const copy = (points) => points.map((p) => [p[0], p[1]]);
  const emit = (points) => listeners.forEach((fn) => fn(points ? copy(points) : null));

  // ───────── the toolbar ─────────
  const bar = document.createElement("div");
  bar.className = "draw-bar";
  bar.hidden = true;
  bar.setAttribute("role", "toolbar");
  bar.setAttribute("aria-label", "Drawn area");
  bar.innerHTML = `<span class="draw-hint" role="status"></span><span class="draw-error" role="alert" hidden></span>
    <span class="draw-btns">
      <button type="button" data-draw-act="cancel">Cancel</button>
      <button type="button" data-draw-act="redraw">Redraw</button>
      <button type="button" data-draw-act="clear">Clear</button>
      <button type="button" data-draw-act="done" class="primary">OK</button>
    </span>`;
  document.body.appendChild(bar);
  const hint = bar.querySelector(".draw-hint"), errorEl = bar.querySelector(".draw-error");
  const button = (act) => bar.querySelector(`[data-draw-act="${act}"]`);

  function drawBar() {
    const drawing = !!draft, held = !drawing && how === "edit" && !!shape;
    bar.hidden = !drawing && !held;
    document.body.classList.toggle("has-draw-bar", !bar.hidden);
    document.body.classList.toggle("is-drawing", drawing);
    const error = drawing ? draft.error : "";
    errorEl.textContent = error;
    errorEl.hidden = !error;
    hint.hidden = !!error;
    button("cancel").hidden = !drawing;
    button("done").hidden = !drawing;
    button("redraw").hidden = !(held || (drawing && draft.points));
    button("clear").hidden = !held;
    button("redraw").disabled = drawing && draft.busy;       // off only while an OK is waiting for the server
    if (drawing) {
      button("done").disabled = !draft.points || !!draft.error || draft.busy;
      hint.textContent = draft.note || (draft.points ? "Use this area?"
        : TOUCH.matches ? "Circle the area with your finger" : "Hold and drag a loop around the area");
    } else if (held) hint.textContent = "Your drawn area";
  }

  // ───────── the shape on the map ─────────
  function render() {
    group.clearLayers();
    const points = draft ? draft.points : how !== "none" ? shape : null;
    if (points) {
      L.polygon(points, {
        color: draft && draft.error ? "#b91c1c" : color(), weight: draft ? 3 : 2,
        fillOpacity: draft ? 0.12 : how === "edit" ? 0.05 : 0.02,
        dashArray: !draft && how === "held" ? "6 6" : null, interactive: false, className: "drawn-shape",
      }).addTo(group);
    }
    drawBar();
  }

  // ───────── who the finger belongs to ─────────
  const tracing = () => !!draft && !draft.points && !draft.busy;

  /** Tracing: one finger draws, so the map must not drag with it. Leaflet keeps the pinch and the wheel. */
  function setTool() {
    const on = tracing();
    box.classList.toggle("is-tracing", on);
    box.classList.toggle("is-drawing", !!draft);
    if (!draft) return;
    draft.handlers.forEach((handler) => handler[on ? "disable" : "enable"]());
  }

  // ───────── tracing ─────────
  const down = new Set();     // the pointers on the map
  let stroke = null;          // {id, latlngs, screen, line, closing}
  let multi = false;          // a second finger joined: nothing is drawn until all are lifted

  const at = (e) => {
    const r = box.getBoundingClientRect();
    return L.point(e.clientX - r.left, e.clientY - r.top);
  };

  function dropStroke() {
    stroke = null;
    trail.clearLayers();
  }

  function pointerDown(e) {
    if (e.isPrimary) { down.clear(); multi = false; }
    if (e.target.closest(".leaflet-control")) return;
    down.add(e.pointerId);
    if (down.size > 1) { multi = true; dropStroke(); return; }       // two fingers: the map's, not the pen's
    if (!tracing() || multi || (e.pointerType === "mouse" && e.button !== 0)) return;
    e.preventDefault();
    const p = at(e), latlng = map.containerPointToLatLng(p);
    stroke = {
      id: e.pointerId, latlngs: [latlng], screen: [p],
      line: L.polyline([latlng], { color: color(), weight: 4, interactive: false }).addTo(trail),
      closing: L.polyline([latlng, latlng], { color: color(), weight: 2, dashArray: "4 7", opacity: 0.7, interactive: false }).addTo(trail),
    };
    draft.note = "";
    drawBar();
  }

  function pointerMove(e) {
    if (!stroke || e.pointerId !== stroke.id) return;
    const p = at(e);
    if (p.distanceTo(stroke.screen[stroke.screen.length - 1]) < 3) return;
    const latlng = map.containerPointToLatLng(p);
    stroke.screen.push(p);
    stroke.latlngs.push(latlng);
    stroke.line.addLatLng(latlng);
    stroke.closing.setLatLngs([latlng, stroke.latlngs[0]]);
  }

  function pointerUp(e) {
    down.delete(e.pointerId);
    if (!down.size) multi = false;
    if (!stroke || e.pointerId !== stroke.id) return;
    const { latlngs } = stroke;
    dropStroke();
    if (e.type !== "pointercancel" && tracing()) traced(latlngs);
  }

  /** The stroke is over: make the polygon and ask the server about it. Kept as places, so a zoom mid-stroke is fine. */
  function traced(latlngs) {
    const result = window.drawShape.fromLoop(latlngs.map((ll) => {
      const p = map.latLngToContainerPoint(ll);
      return [p.x, p.y];
    }));
    if (!result.ring) {
      draft.note = result.tap ? "Hold and drag all the way around" : NO_AREA;
      drawBar();
      return;
    }
    const points = result.ring
      .map(([x, y]) => {
        const ll = map.containerPointToLatLng(L.point(x, y));
        return [Number(ll.lat.toFixed(5)), Number(ll.lng.toFixed(5))];
      })
      .filter((p, i, all) => i === 0 || p[0] !== all[i - 1][0] || p[1] !== all[i - 1][1]);
    const current = draft;
    current.points = points;
    current.note = result.kept < 0.85 ? "Kept the biggest loop. Use it?" : "";
    current.check = refusal(points);
    current.check.then((error) => {
      if (draft !== current || current.points !== points || !error) return;
      current.error = error;
      render();
    });
    setTool();
    render();
  }

  /** The server's word on a shape: null when it is good, else its message. A server that can't be reached is not a
      verdict: the page's own request will say what went wrong. */
  async function refusal(points) {
    try {
      const res = await fetch(ENDPOINT, {
        method: "POST", headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ area: { type: "polygon", points }, filters: {}, mls_in: [] }),
      });
      if (res.status !== 400) return null;
      return (await res.json()).error || "That drawn area isn't valid. Draw it again.";
    } catch (e) {
      return null;
    }
  }

  function again() {
    if (!draft || draft.busy) return;
    Object.assign(draft, { points: null, check: null, error: "", note: "" });
    setTool();
    render();
  }

  async function finish() {
    const current = draft;
    if (!current || !current.points || current.error || current.busy) return;
    current.busy = true;
    drawBar();
    const points = current.points;
    const error = await current.check;
    if (draft !== current) return;           // cancelled while the server was checking
    current.busy = false;
    if (error) { current.error = error; render(); return; }
    shape = copy(points);
    how = "edit";
    stop();
    if (current.done) current.done(copy(points));
  }

  // ───────── starting and stopping ─────────
  function start(callbacks = {}) {
    if (draft) stop();
    // the circle and its drag handle would be in the way (the sold and active pages' own layers)
    const hidden = [typeof circle !== "undefined" && circle, typeof handle !== "undefined" && handle]
      .filter((layer) => layer && layer.addTo && map.hasLayer(layer));
    hidden.forEach((layer) => map.removeLayer(layer));
    draft = {
      done: callbacks.done, cancel: callbacks.cancel, hidden, points: null, check: null, error: "", note: "", busy: false,
      handlers: [map.dragging, map.boxZoom].filter((handler) => handler && handler.enabled()),
      zoomOnDouble: map.doubleClickZoom.enabled(),
    };
    map.closePopup();
    map.doubleClickZoom.disable();
    setTool();
    render();
  }

  /** Ends drawing and gives the map back; the caller then does what it wants with the shape. */
  function stop() {
    if (!draft) return;
    const { hidden, handlers, zoomOnDouble } = draft;
    dropStroke();
    draft = null;
    setTool();
    handlers.forEach((handler) => handler.enable());
    // a quick second click after OK must not zoom: switch it back on after this event
    if (zoomOnDouble) setTimeout(() => { if (!draft) map.doubleClickZoom.enable(); }, 300);
    hidden.forEach((layer) => layer.addTo(map));
    render();
  }

  function cancel() {
    if (!draft) return;
    const onCancel = draft.cancel;
    stop();
    if (onCancel) onCancel();
  }

  box.addEventListener("pointerdown", pointerDown, true);
  window.addEventListener("pointermove", pointerMove);
  window.addEventListener("pointerup", pointerUp);
  window.addEventListener("pointercancel", pointerUp);
  // while drawing, a click or a long press on the map means nothing to the page (it would close lists and selections)
  ["click", "dblclick", "contextmenu"].forEach((type) => box.addEventListener(type, (e) => {
    if (!draft || e.target.closest(".leaflet-control")) return;
    e.preventDefault();
    e.stopImmediatePropagation();
  }, true));

  bar.addEventListener("click", (e) => {
    const b = e.target.closest("button[data-draw-act]");
    if (!b) return;
    const act = b.dataset.drawAct;
    if (act === "done") finish();
    else if (act === "cancel") cancel();
    else if (act === "redraw") { if (draft) again(); else start({ done: (points) => emit(points) }); }
    else if (act === "clear") { shape = null; render(); emit(null); }
  });
  document.addEventListener("keydown", (e) => {
    if (e.key !== "Escape" || !draft) return;
    e.preventDefault();
    e.stopPropagation();
    cancel();
  }, true);

  window.drawArea = {
    points: () => (shape ? copy(shape) : null),
    isDrawing: () => !!draft,
    start,
    cancel,
    set(points) {
      shape = points && points.length >= 3 ? copy(points) : null;
      render();
    },
    show(next) {
      how = next;
      render();
    },
    onChange(fn) { listeners.push(fn); },
  };
})();
