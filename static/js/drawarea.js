/* ═══════════════════════════════════════════════════════════
   DRAW AN AREA (D59): one polygon on the map, for both maps. Draw it, drag its points, show it.
   Desktop: click to add points; double-click or click the first point to close; Esc cancels.
   Phone: tap to add points, then Done (Undo, Cancel). A tap adds a point, a drag still pans, so the two never fight.
   The page decides what the shape filters (neighbourhoods.js, chat.js); the server decides whether it is a good shape
   (redfin/analytics/drawn_area.py), so no rule is repeated here.
   Uses the page's global `map`; load after map.js / active.js.

   window.drawArea:
     points()               the shape as [[lat, lng], ...] (not closed), or null
     isDrawing()
     start({done, cancel})  draw a new shape; done(points) once it is closed and the server accepts it
     cancel()               stop drawing; the previous shape comes back
     set(points)            put a shape on the map (null: none) without telling anyone
     show(how)              "edit" (points to drag, toolbar) | "held" (dashed outline only) | "none"
     onChange(fn)           fn(points | null): the shape was changed by hand, or cleared with the toolbar
   ═══════════════════════════════════════════════════════════ */
(function drawAreaTool() {
  if (typeof map === "undefined" || !window.L) return;
  const PHONE = window.matchMedia("(max-width: 900px), (max-height: 500px) and (orientation: landscape)");
  const ENDPOINT = document.body.classList.contains("active-map") ? "/active-points" : "/filtered-points";
  const MAX_POINTS = 50;          // the server's limit; stop adding there instead of refusing at the end
  const SAME_PX = 8;              // a click this close to the last point is the same point (a double-click's second click)
  const color = () => (typeof cssVar === "function" ? cssVar("--accent", "#0f6b5c") : "#0f6b5c");

  let shape = null;               // the closed shape
  let how = "none";               // how a closed shape is shown
  let draft = null;               // {points, done, cancel, busy, hidden}
  let editSeq = 0;
  const listeners = [];
  const group = L.layerGroup().addTo(map);

  const copy = (points) => points.map((p) => [p[0], p[1]]);
  const round = (ll) => [Number(ll.lat.toFixed(5)), Number(ll.lng.toFixed(5))];
  const emit = (points) => listeners.forEach((fn) => fn(points ? copy(points) : null));

  // ───────── the toolbar ─────────
  const bar = document.createElement("div");
  bar.className = "draw-bar";
  bar.hidden = true;
  bar.setAttribute("role", "toolbar");
  bar.setAttribute("aria-label", "Drawn area");
  bar.innerHTML = `<span class="draw-hint" role="status"></span><span class="draw-error" role="alert" hidden></span>
    <span class="draw-btns">
      <button type="button" data-draw-act="done" class="primary">Done</button>
      <button type="button" data-draw-act="undo">Undo</button>
      <button type="button" data-draw-act="cancel">Cancel</button>
      <button type="button" data-draw-act="redraw">Redraw</button>
      <button type="button" data-draw-act="clear">Clear</button>
    </span>`;
  document.body.appendChild(bar);
  const hint = bar.querySelector(".draw-hint"), errorEl = bar.querySelector(".draw-error");
  const button = (act) => bar.querySelector(`[data-draw-act="${act}"]`);

  function say(error) { errorEl.textContent = error || ""; errorEl.hidden = !error; }
  function drawBar() {
    const drawing = !!draft, editing = !drawing && how === "edit" && !!shape;
    bar.hidden = !drawing && !editing;
    document.body.classList.toggle("has-draw-bar", !bar.hidden);
    document.body.classList.toggle("is-drawing", drawing);
    ["done", "undo", "cancel"].forEach((act) => { button(act).hidden = !drawing; });
    ["redraw", "clear"].forEach((act) => { button(act).hidden = !editing; });
    if (drawing) {
      const n = draft.points.length, verb = PHONE.matches ? "Tap" : "Click";
      button("done").disabled = n < 3 || draft.busy;
      button("undo").disabled = !n || draft.busy;
      hint.textContent = !n ? `${verb} the map to add points`
        : n < 3 ? `${verb} to add ${3 - n} more point${n === 2 ? "" : "s"}`
          : PHONE.matches ? "Tap more points, or Done" : "Click the first point or double-click to finish";
    } else if (editing) hint.textContent = "Drag a point to edit";
  }

  // ───────── drawing the layers ─────────
  function render() {
    group.clearLayers();
    if (draft) {
      const points = draft.points;
      if (points.length > 1) {
        L[points.length > 2 ? "polygon" : "polyline"](points, { color: color(), weight: 2, fillOpacity: 0.06, interactive: false }).addTo(group);
      }
      points.forEach((p, i) => L.marker(p, {
        interactive: false, keyboard: false, zIndexOffset: 11000,
        icon: L.divIcon({ className: `draw-dot${i === 0 && points.length > 2 ? " first" : ""}`, iconSize: [14, 14] }),
      }).addTo(group));
    } else if (shape && how !== "none") {
      const outline = L.polygon(shape, {
        color: color(), weight: 2, fillOpacity: how === "edit" ? 0.05 : 0.02,
        dashArray: how === "held" ? "6 6" : null, interactive: false, className: "drawn-shape",
      }).addTo(group);
      if (how === "edit") addHandles(outline);
    }
    drawBar();
  }

  function addHandles(outline) {
    const size = PHONE.matches ? 28 : 16;
    const live = copy(shape);
    shape.forEach((p, i) => {
      const handle = L.marker(p, {
        draggable: true, autoPan: true, zIndexOffset: 11000, title: "Drag to move this point",
        icon: L.divIcon({ className: "draw-handle", iconSize: [size, size] }),
      }).addTo(group);
      handle.on("drag", () => { live[i] = round(handle.getLatLng()); outline.setLatLngs(live); });
      handle.on("dragend", () => moved(copy(live)));
    });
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

  async function moved(points) {
    const seq = ++editSeq;
    const error = await refusal(points);
    if (seq !== editSeq || draft) return;
    say(error);
    if (!error) shape = points;
    render();                     // a refused move goes back
    if (!error) emit(shape);
  }

  // ───────── drawing a new shape ─────────
  const near = (latlng, point, pixels) => map.latLngToContainerPoint(latlng).distanceTo(map.latLngToContainerPoint(point)) <= pixels;

  function addPoint(e) {
    if (!draft || draft.busy) return;
    const points = draft.points, closing = PHONE.matches ? 22 : 14;
    if (points.length >= 3 && near(e.latlng, points[0], closing)) { finish(); return; }
    if (points.length && near(e.latlng, points[points.length - 1], SAME_PX)) return;
    if (points.length >= MAX_POINTS) { say(`A drawn area can have at most ${MAX_POINTS} points.`); return; }
    say("");
    points.push(round(e.latlng));
    render();
  }
  function onDoubleClick(e) {
    const points = draft && draft.points;
    if (points && points.length >= 3 && near(e.latlng, points[points.length - 1], 14)) finish();
  }

  async function finish() {
    const current = draft;
    if (!current || current.busy || current.points.length < 3) return;
    current.busy = true;
    drawBar();
    const points = copy(current.points);
    const error = await refusal(points);
    if (draft !== current) return;           // cancelled while the server was checking
    current.busy = false;
    if (error) { say(error); drawBar(); return; }
    shape = points;
    how = "edit";
    stop();
    if (current.done) current.done(copy(points));
  }

  function start(callbacks = {}) {
    if (draft) stop();
    say("");
    // the circle and its drag handle would be in the way (the sold and active pages' own layers)
    const hidden = [typeof circle !== "undefined" && circle, typeof handle !== "undefined" && handle]
      .filter((layer) => layer && layer.addTo && map.hasLayer(layer));
    hidden.forEach((layer) => map.removeLayer(layer));
    draft = { points: [], done: callbacks.done, cancel: callbacks.cancel, busy: false, hidden, zoom: map.doubleClickZoom.enabled() };
    map.closePopup();
    map.doubleClickZoom.disable();
    map.getContainer().classList.add("is-drawing");
    map.on("click", addPoint);
    map.on("dblclick", onDoubleClick);
    render();
  }

  /** Ends drawing and puts the page's layers back; the caller then does what it wants with them. */
  function stop() {
    if (!draft) return;
    const { hidden, zoom } = draft;
    draft = null;
    map.off("click", addPoint);
    map.off("dblclick", onDoubleClick);
    map.getContainer().classList.remove("is-drawing");
    // the double-click that closes the shape must not zoom: switch it back on after this event
    if (zoom) setTimeout(() => { if (!draft) map.doubleClickZoom.enable(); }, 300);
    hidden.forEach((layer) => layer.addTo(map));
    say("");
    render();
  }

  function cancel() {
    if (!draft) return;
    const onCancel = draft.cancel;
    stop();
    if (onCancel) onCancel();
  }

  bar.addEventListener("click", (e) => {
    const b = e.target.closest("button[data-draw-act]");
    if (!b) return;
    const act = b.dataset.drawAct;
    if (act === "done") finish();
    else if (act === "undo" && draft) { draft.points.pop(); say(""); render(); }
    else if (act === "cancel") cancel();
    else if (act === "redraw") start({ done: (points) => emit(points) });
    else if (act === "clear") { editSeq++; shape = null; say(""); render(); emit(null); }
  });
  document.addEventListener("keydown", (e) => {
    if (e.key !== "Escape" || !draft) return;
    e.preventDefault();
    e.stopPropagation();
    cancel();
  }, true);
  PHONE.addEventListener("change", () => render());

  window.drawArea = {
    points: () => (shape ? copy(shape) : null),
    isDrawing: () => !!draft,
    start,
    cancel,
    set(points) {
      editSeq++;
      shape = points && points.length >= 3 ? copy(points) : null;
      say("");
      render();
    },
    show(next) {
      how = next;
      render();
    },
    onChange(fn) { listeners.push(fn); },
  };
})();
