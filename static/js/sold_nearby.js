/* ═══════════════════════════════════════════════════════════
   "SOLD NEARBY" in the listing chat (experiment, D38). The server adds this script to /ottawa_active only with
   SOLD_NEARBY_ENABLED; it loads after chat.js and plugs into window.chatAddon / window.chatApi.
   The page only reports facts (what was picked, what the last answer was about). POST /ask/sold decides which home the
   chat is about and returns the offer line with its rows, so a tap needs no request. Every sentence and number comes
   from the server (redfin.search.nearby).
   Uses the page's globals: map, markersCluster, basePoints, focusedMls, locationKey, escapeHtml, highlightListing.
   ═══════════════════════════════════════════════════════════ */
(function soldNearby() {
  const api = window.chatApi;
  if (!api) return;
  const $ = (id) => document.getElementById(id);
  const esc = (s) => escapeHtml(s);
  const thread = $("chatThread"), box = $("chatBox"), panel = $("chatPanel");
  const STORE = "qi-sold-v1";
  const NO_ANSWER = { kind: "none", mls: [] };

  // answer: what the last answer was about; picked: a home (mls) or a pin's homes ([mls]) picked since then
  const A = { answer: NO_ANSWER, picked: null, seen: null, askedWhich: false, offer: null, block: null,
    dismissed: [], ready: false, busy: false, asked: null, pending: null, seq: 0, timer: null, nextId: 1 };

  try {
    const d = JSON.parse(sessionStorage.getItem(STORE) || "{}");
    A.answer = d.answer || NO_ANSWER;
    A.dismissed = d.dismissed || [];
  } catch (e) { /* private window or storage off */ }
  function keep() {
    try { sessionStorage.setItem(STORE, JSON.stringify({ answer: A.answer, dismissed: A.dismissed.slice(-60) })); } catch (e) { /* ignore */ }
  }

  // ───────── the offer line, above the suggestions and the box ─────────
  const offerEl = document.createElement("div");
  offerEl.id = "soldOffer";
  offerEl.className = "sold-offer";
  offerEl.hidden = true;
  $("chatSug").before(offerEl);

  const openMsg = () => api.messages().find((m) => m.who === "sold" && m.open);
  const threadAtEnd = () => thread.scrollHeight - thread.scrollTop - thread.clientHeight < 40;
  const scrollToEnd = () => { thread.scrollTop = thread.scrollHeight; };

  function renderOffer() {
    const o = A.offer, open = openMsg();
    // a comparison offer has nowhere to go yet: the chat shows no comparison table
    const show = o && A.block && A.block.kind !== "compare" && !A.busy && !box.value.trim()
      && !A.dismissed.includes(o.key) && !(open && open.data.key === o.key);
    const atEnd = threadAtEnd();                      // the offer takes height from the thread: keep its end in view
    offerEl.hidden = !show;
    if (!show) offerEl.replaceChildren();
    else {
      const labels = A.block.labels;
      const cut = o.title.lastIndexOf(" · ");          // a long address is shortened, never the count after it
      const head = cut < 0 ? o.title : o.title.slice(0, cut), tail = cut < 0 ? "" : o.title.slice(cut);
      offerEl.innerHTML = `<span class="so-dot" aria-hidden="true">$</span>
        <button type="button" class="so-text" data-so="show" title="${esc(`${o.title} — ${o.line}`)}"><b><span class="so-head">${esc(head)}</span><span class="so-tail">${esc(tail)}</span></b><span class="so-line">${esc(o.line)}</span></button>
        <button type="button" class="so-show" data-so="show">${esc(labels.show)}</button>
        <button type="button" class="so-x" data-so="dismiss" aria-label="${esc(labels.dismiss)}">×</button>`;
      const line = offerEl.querySelector(".so-line");
      if (o.short_line && line.scrollWidth > line.clientWidth) line.textContent = o.short_line;
    }
    if (atEnd) scrollToEnd();
  }
  offerEl.addEventListener("click", (e) => {
    const b = e.target.closest("[data-so]");
    if (!b || !A.offer) return;
    if (b.dataset.so === "dismiss") { A.dismissed.push(A.offer.key); keep(); renderOffer(); return; }
    addBlock(A.block);
  });
  box.addEventListener("input", renderOffer);

  /** Asks what to offer when the focus or the search changed. Waits until the chat is on screen. */
  function refresh() {
    if (!A.ready || !api.isOpen()) return;
    const nothing = !A.picked && A.answer.kind === "none";     // nothing to be about: no offer, no request
    const wanted = nothing ? null
      : JSON.stringify({ sold_focus: { picked: A.picked, answer: A.answer }, state: api.state() || {}, lang: api.lang() });
    if (wanted && wanted === A.pending) return;                // already on its way
    clearTimeout(A.timer);
    const seq = ++A.seq;                                       // an earlier answer still coming is ignored
    A.pending = null;
    if (wanted && wanted === A.asked) { renderOffer(); return; }
    A.offer = A.block = A.asked = null;     // never show the offer of the previous home while the new one loads
    renderOffer();
    if (!wanted) return;
    A.pending = wanted;
    A.timer = setTimeout(async () => {
      try {
        const res = await fetch("/ask/sold", { method: "POST", credentials: "same-origin",
          headers: { "Content-Type": "application/json" }, body: wanted });
        const data = res.ok ? await res.json() : null;
        if (seq !== A.seq) return;
        A.pending = null;
        if (!data) return;
        A.asked = wanted;
        A.offer = data.offer;
        A.block = data.block;
        renderOffer();
      } catch (e) {                                            // the offer is optional
        if (seq === A.seq) A.pending = null;
      }
    }, 150);
  }
  /** Forgets the offer and any request for it. */
  function dropOffer() {
    clearTimeout(A.timer);
    A.seq++;
    A.offer = A.block = A.asked = A.pending = null;
  }

  // ───────── the blocks in the thread (one open at a time) ─────────
  function blockHtml(m) {
    const b = m.data;
    if (!m.open) {
      return `<button type="button" class="sold-folded" data-id="${m.id}" data-sn="open"><span>${esc(b.folded)}</span><span class="sf-open">${esc(b.labels.open)} ▾</span></button>`;
    }
    const rows = (b.rows || []).map((r, i) => `<div class="sb-row" data-row="${i}" tabindex="0">
        <span class="sb-n" aria-hidden="true">${r.n}</span>
        <span class="sb-p">${esc(r.price)}${r.pct ? ` <span class="${r.under_asking ? "sb-under" : "sb-over"}">${esc(r.pct)}</span>` : ""}</span>
        <span class="sb-d">${esc(r.sold)}</span>
        <span class="sb-a" title="${esc(r.address)} · ${esc(r.home)}"><span>${esc(r.address)}</span><em> · ${esc(r.home)}</em></span>
        <span class="sb-w${r.far ? " far" : ""}">${esc(r.why)}</span></div>`).join("");
    const filters = b.kind === "filters"
      ? `${b.said ? "" : `<p class="sb-sum">${esc(b.summary)}</p>`}<p class="sb-note">${esc(b.detail)}</p>${(b.notes || []).map((n) => `<p class="sb-note">${esc(n)}</p>`).join("")}` : "";
    return `<div class="sold-block" data-id="${m.id}">
      <div class="sb-head"><b>${esc(b.title)}</b><span>${esc(b.period)}</span></div>
      ${rows}${filters}
      ${b.rows ? `<button type="button" class="c-btn cm-only" data-sn="map">${esc(b.map_button)}</button>` : ""}
      <div class="sb-foot"><button type="button" data-sn="fold">${esc(b.labels.fold)} ▴</button><a href="${esc(b.link)}" target="_blank" rel="noopener">${esc(b.footer)} →</a></div></div>`;
  }
  const element = (m) => thread.querySelector(`[data-id="${m.id}"]`);
  function redraw(m) {
    const el = element(m);
    if (el) el.outerHTML = blockHtml(m);
  }
  /** Folds every open block (and with it removes the pins). */
  function foldAll() {
    api.messages().forEach((m) => { if (m.who === "sold" && m.open) { m.open = false; redraw(m); } });
    clearPins();
  }
  function addBlock(data) {
    foldAll();
    const messages = api.messages();
    for (let i = messages.length - 1; i >= 0; i--) {       // one line per home: an earlier one makes way
      if (messages[i].who === "sold" && messages[i].data.key === data.key) {
        const el = element(messages[i]);
        if (el) el.remove();
        messages.splice(i, 1);
      }
    }
    const m = { who: "sold", id: `sn${Date.now()}-${A.nextId++}`, open: true, data };
    api.push(m);
    drawPins(data);
    renderOffer();
  }
  function openBlock(m) {
    foldAll();
    m.open = true;
    redraw(m);
    drawPins(m.data);
    api.save();
    renderOffer();
    const el = element(m);
    if (el) el.scrollIntoView({ block: "nearest" });
  }

  thread.addEventListener("click", (e) => {
    const holder = e.target.closest("[data-id]");
    if (!holder) return;
    const m = api.messages().find((x) => x.id === holder.dataset.id);
    if (!m) return;
    const act = e.target.closest("[data-sn]");
    if (act && act.dataset.sn === "open") openBlock(m);
    else if (act && act.dataset.sn === "fold") { m.open = false; redraw(m); clearPins(); api.save(); renderOffer(); }
    else if (act && act.dataset.sn === "map") showOnMap(m);
    else { const row = e.target.closest(".sb-row"); if (row) hot(Number(row.dataset.row)); }
  });
  thread.addEventListener("mouseover", (e) => { const row = e.target.closest(".sb-row"); hot(row ? Number(row.dataset.row) : -1); });
  thread.addEventListener("focusin", (e) => { const row = e.target.closest(".sb-row"); if (row) hot(Number(row.dataset.row)); });
  thread.addEventListener("mouseleave", () => hot(-1));

  // ───────── sold pins on the map: only while a block is open ─────────
  const layer = L.layerGroup().addTo(map);
  let pins = [];          // [{rows: [row indexes], marker}]
  let bounds = [];
  const tag = document.createElement("div");
  tag.className = "sold-tag";
  tag.hidden = true;
  tag.innerHTML = `<span></span><button type="button" aria-label="Remove the sold pins">×</button>`;
  $("mainPanel").appendChild(tag);
  tag.querySelector("button").addEventListener("click", clearPins);

  function clearPins() {
    layer.clearLayers();
    pins = [];
    bounds = [];
    tag.hidden = true;
  }
  function addPin(rows, latlng, html, className) {
    const marker = L.marker(latlng, { interactive: false, keyboard: false, zIndexOffset: 20000,
      icon: L.divIcon({ className, html, iconSize: [0, 0] }) });
    layer.addLayer(marker);
    pins.push({ rows, marker });
  }
  function drawPins(data) {
    clearPins();
    if (data.kind !== "home") return;
    const home = [data.home.latitude, data.home.longitude];
    bounds = [home];
    const stacked = [], places = new Map();
    data.rows.forEach((r, i) => {
      if (r.in_building) { stacked.push(i); return; }
      const key = `${r.latitude.toFixed(5)},${r.longitude.toFixed(5)}`;
      if (!places.has(key)) places.set(key, []);
      places.get(key).push(i);
    });
    places.forEach((indexes) => {
      const first = data.rows[indexes[0]], at = [first.latitude, first.longitude];
      bounds.push(at);
      L.polyline([home, at], { color: "#b45309", weight: 1.5, dashArray: "5 4", opacity: 0.75, interactive: false }).addTo(layer);
      const numbers = indexes.map((i) => `<i>${data.rows[i].n}</i>`).join("");
      addPin(indexes, at, `<span class="sold-pin">${numbers}${esc(first.short)}</span>`, "sold-marker");
    });
    // sales in the home's own building sit under the home's pin
    if (stacked.length) addPin(stacked, home, `<span class="sold-stack">${esc(data.stack)}</span>`, "sold-marker");
    tag.querySelector("span").textContent = data.pins;
    tag.hidden = false;
    if (!api.phone.matches && api.isOpen()) fitPins(false);
  }
  /** How far in from each edge of the map a pin must be to be seen: past the chat panel, the controls bar and the
   *  insights drawer (desktop), or the top bars, the tag and "Back to chat" (phone), plus half a pin's label. */
  function covered() {
    if (api.phone.matches) return { left: 70, top: 150, right: 70, bottom: 150 };
    const pad = visibleMapPadding(30), from = pad.paddingTopLeft || pad.padding, to = pad.paddingBottomRight || pad.padding;
    const chat = panel.getBoundingClientRect(), box = map.getContainer().getBoundingClientRect();
    return { left: Math.max(from[0], chat.width ? chat.right - box.left : 0) + 60, top: from[1] + 20, right: to[0] + 60,
      bottom: to[1] + 30 };
  }
  /** Brings the home and its sales into the part of the map that nothing covers; leaves the view alone if they are there. */
  function fitPins(always) {
    if (!bounds.length) return;
    const size = map.getSize(), { left, top, right, bottom } = covered();
    const seen = bounds.every((ll) => {
      const p = map.latLngToContainerPoint(ll);
      return p.x > left && p.x < size.x - right && p.y > top && p.y < size.y - bottom;
    });
    if (seen && !always) return;
    map.fitBounds(L.latLngBounds(bounds), { paddingTopLeft: [left, top], paddingBottomRight: [right, bottom], maxZoom: 17 });
  }
  function hot(row) {
    pins.forEach((p) => {
      const el = p.marker.getElement();
      if (el) el.classList.toggle("hot", p.rows.includes(row));
    });
  }
  /** Phone: the Map tab with the pins and "Back to chat". */
  function showOnMap(m) {
    if (!pins.length) drawPins(m.data);
    document.body.dataset.chatReturn = "1";
    api.goTab("map");
    setTimeout(() => { map.invalidateSize(); fitPins(true); }, 250);
  }

  // ───────── which home the chat is about ─────────
  function pick(value) {
    A.picked = value;
    if (value) {                                    // another home: the open block folds, its pins go
      const open = openMsg(), key = typeof value === "string" ? `home:${value}` : null;
      if (open && open.data.key !== key) { foldAll(); api.save(); }
    }
    refresh();
  }
  // a pin, a scatter dot or a chat card: the page marks the home through highlightListing
  const highlight = window.highlightListing;
  window.highlightListing = function (mls) {
    highlight(mls);
    if (focusedMls === mls) { A.seen = mls; pick(mls); }
  };
  // a desktop list row marks a home without it; so does the × that clears the "Selected" line
  const selectionChanged = window._onSelectionChange;
  window._onSelectionChange = function () {
    if (typeof selectionChanged === "function") selectionChanged();
    if (focusedMls === A.seen) return;
    A.seen = focusedMls;
    if (focusedMls) pick(focusedMls);
    else if (typeof A.picked === "string") pick(null);
  };
  // list rows (the phone list does not mark a home itself)
  ["listingRows", "mobileListingRows"].forEach((id) => {
    const rows = $(id);
    if (rows) rows.addEventListener("click", (e) => {
      if (e.target.closest("a, button")) return;
      const row = e.target.closest(".listing-row[data-mls]");
      if (row) pick(row.dataset.mls);
    });
  });
  // a pin that holds several homes: no single home, so no offer until one is picked
  markersCluster.on("click", (e) => {
    const marker = e.layer || e.propagatedFrom;
    if (!marker || !marker.getLatLng) return;
    const at = marker.getLatLng();
    const here = basePoints.filter((p) => locationKey(p) === locationKey({ latitude: at.lat, longitude: at.lng })).map((p) => p.mls);
    if (here.length > 1) pick(here.slice(0, 3));
  });

  // the chat opened (desktop panel or phone Ask tab): ask for what waited
  let wasOpen = api.isOpen();
  new MutationObserver(() => {
    const open = api.isOpen();
    if (open && !wasOpen) refresh();
    wasOpen = open;
  }).observe(document.body, { attributes: true, attributeFilter: ["class", "data-mtab"] });
  new MutationObserver(() => {
    const open = api.isOpen();
    if (open && !wasOpen) refresh();
    wasOpen = open;
  }).observe(panel, { attributes: true, attributeFilter: ["class"] });

  // ───────── what chat.js tells us ─────────
  window.chatAddon = {
    render: blockHtml,
    context: (base) => ({ ...base, sold_focus: { picked: A.picked, answer: A.answer }, asked_which: A.askedWhich }),
    onBusy(busy) { A.busy = busy; if (busy) renderOffer(); else refresh(); },
    onAnswer(payload) {
      const sold = payload.sold_nearby || {};
      foldAll();                                     // the next answer: the block folds, the pins go
      A.answer = sold.focus || NO_ANSWER;
      A.askedWhich = !!sold.asked_which;
      A.picked = null;
      A.seen = focusedMls;
      keep();
      if (sold.block) addBlock(sold.block);
      scrollToEnd();                                 // "Which one?" has more buttons: keep the question in view
    },
    onReady() {
      A.ready = true;
      foldAll();                                     // a reloaded page has no pins, so no open block
      A.asked = null;
      refresh();
    },
    onGate() { A.ready = false; dropOffer(); clearPins(); renderOffer(); },
    onStartOver() {
      clearPins();
      dropOffer();
      Object.assign(A, { answer: NO_ANSWER, picked: null, seen: null, askedWhich: false, dismissed: [] });
      keep();
      renderOffer();
      refresh();
    },
  };
})();
