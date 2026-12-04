/* ═══════════════════════════════════════════════════════════
   LISTING CHAT (work in progress, for signed-in accounts): /ask routes in app/chat.py, D35; accounts D51.
   One script for both maps. #chatPanel[data-map="sold"] switches to the sold map's chat (D48): it asks with
   "map": "sold", draws sale cards and drives the sold map through window.soldChatPage (map.js).
   The chat drives the map: an answer carries the matching MLS numbers, the filters and the home to highlight, and this
   file applies them through the page's own code (fetchActivePoints, the filter panel, highlightListing).
   One set of filters: the chat and the filter panel are two ways to edit it. Moving the area by hand (radius, Circle |
   Neighbourhood) ends "chat results" mode; the chat's filters stay in its strip.
   A drawn area (D59, drawarea.js): the search state holds it ("drawn_area"), the map shows it, and an answer that could
   not place a name offers to draw it. It stays on the map, the chat's, until the visitor clears it.
   Loaded last (after active.js, neighbourhoods.js, period.js, v2.js), whose globals it uses.
   ═══════════════════════════════════════════════════════════ */
(function listingChat() {
  const $ = (id) => document.getElementById(id);
  const panel = $("chatPanel");
  if (!panel) return;
  const PHONE = window.matchMedia("(max-width: 900px), (max-height: 500px) and (orientation: landscape)");
  const SOLD = panel.dataset.map === "sold";
  const PAGE = SOLD ? window.soldChatPage : null;   // what only the sold page knows how to do (map.js)
  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
  const STORE = SOLD ? "qi-chat-sold-v1" : "qi-chat-v1";   // one conversation per map in a tab
  const SESSION_STORE = "qi-chat-session-v1";   // a random id per tab, sent with every turn (chat telemetry, D44)
  const thread = $("chatThread"), chipsEl = $("chatChips"), sugEl = $("chatSug"), box = $("chatBox");

  // held: the drawn area as of the last answer. A shape on the map that differs from it was drawn since, and goes with
  // the next turn.
  const S = { state: null, history: [], msgs: [], stack: [], shown: [], home: null, held: null, busy: false, lang: "en", controller: null };
  const chatMap = { active: false, mls: [], panel: null, suppressEnd: false };

  // ───────── storage (per tab; the page works without it) ─────────
  function save() {
    try {
      sessionStorage.setItem(STORE, JSON.stringify({ state: S.state, history: S.history, msgs: S.msgs.slice(-40),
        stack: S.stack.slice(-10), shown: S.shown, home: S.home, held: S.held, lang: S.lang, chips: S.chips || [] }));
    } catch (e) { /* private window or storage off */ }
  }
  function load() {
    try {
      const raw = sessionStorage.getItem(STORE);
      if (!raw) return;
      const d = JSON.parse(raw);
      // older sessions stored a "welcome" bubble as the first message: the empty chat is drawn on its own now
      Object.assign(S, { state: d.state || null, history: d.history || [], msgs: (d.msgs || []).filter((m) => m.who !== "welcome"), stack: d.stack || [],
        shown: d.shown || [], home: d.home || null, held: d.held || null, lang: d.lang || "en", chips: d.chips || [] });
    } catch (e) { /* ignore */ }
  }
  // Groups the turns of one conversation in the logs; the server keeps it only if it is 8-40 of [A-Za-z0-9_-].
  function randomId() {
    const bytes = new Uint8Array(12);
    (window.crypto || {}).getRandomValues ? crypto.getRandomValues(bytes) : bytes.forEach((_, i) => { bytes[i] = Math.random() * 256; });
    return Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
  }
  function sessionId() {
    try {
      let id = sessionStorage.getItem(SESSION_STORE);
      if (!id || !/^[A-Za-z0-9_-]{8,40}$/.test(id)) { id = randomId(); sessionStorage.setItem(SESSION_STORE, id); }
      return id;
    } catch (e) { return S.sid || (S.sid = randomId()); }   // storage off: one id for this page load
  }

  // ───────── server ─────────
  async function api(path, body, method = "POST") {
    const res = await fetch(path, {
      method, credentials: "same-origin", signal: S.controller ? S.controller.signal : undefined,
      headers: method === "POST" ? { "Content-Type": "application/json", "X-Requested-With": "fetch" } : {},
      body: method === "POST" ? JSON.stringify(body || {}) : undefined,
    });
    let data = {};
    try { data = await res.json(); } catch (e) { /* not JSON */ }
    return { status: res.status, data };
  }

  // One turn in two steps (D47): with "stream": true a ranked search answers one JSON object per line, a "progress"
  // line as soon as the filters are done (chips, counts, "Checking 40 homes…"), then the "final" answer or an "error".
  // Every other turn sends the final line only; a refusal answers plain JSON with its status code, as before.
  async function askTurn(body, onProgress) {
    const res = await fetch("/ask", {
      method: "POST", credentials: "same-origin", signal: S.controller ? S.controller.signal : undefined,
      headers: { "Content-Type": "application/json", "X-Requested-With": "fetch" }, body: JSON.stringify({ ...body, stream: true }),
    });
    if (!(res.headers.get("Content-Type") || "").includes("application/x-ndjson") || !res.body) {
      let data = {};
      try { data = await res.json(); } catch (e) { /* not JSON */ }
      return { status: res.status, data };
    }
    const reader = res.body.getReader(), decoder = new TextDecoder();
    let buffer = "", end = null;
    const take = (line) => {
      if (!line.trim()) return;
      const { type, ...event } = JSON.parse(line);
      if (type === "progress") onProgress(event);
      else if (type === "final") end = { status: 200, data: event };
      else if (type === "error") end = { status: 500, data: event };
    };
    for (;;) {
      const { value, done } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });
      let i;
      while ((i = buffer.indexOf("\n")) >= 0) { take(buffer.slice(0, i)); buffer = buffer.slice(i + 1); }
    }
    take(buffer + decoder.decode());
    return end || { status: 0, data: {} };   // the stream broke before the answer
  }

  // ───────── panels: desktop side panel, phone Ask tab ─────────
  const isOpen = () => (PHONE.matches ? document.body.dataset.mtab === "ask" : !panel.classList.contains("hidden"));
  function openDesktop() {
    prevSetView("insights");   // closes the list and the table, keeps the drawer
    panel.classList.remove("hidden");
    requestAnimationFrame(() => panel.classList.add("open"));
    document.body.classList.add("side-open", "chat-open");
    setTimeout(() => map.invalidateSize(), 310);
    refreshTabs();
  }
  function closeDesktop() {
    if (panel.classList.contains("hidden")) return;
    panel.classList.remove("open");
    document.body.classList.remove("chat-open");
    setTimeout(() => { if (!document.body.classList.contains("chat-open")) panel.classList.add("hidden"); }, 300);
  }
  function goTab(tab) {
    if (typeof window._syncMobileTabs === "function") window._syncMobileTabs(tab);
    else document.body.dataset.mtab = tab;
  }
  function openChat() {
    if (PHONE.matches) goTab("ask"); else openDesktop();
    start();
    requestAnimationFrame(autoGrow);
  }
  const prevSetView = window.setView;
  window.setView = function (view) {
    if (view === "chat") { openChat(); return; }
    if (!PHONE.matches) closeDesktop();
    prevSetView(view);
    refreshTabs();
  };
  // A pin click opens the list; with the chat open on a desktop it stays in the chat and marks the home instead.
  const prevShowListings = window.showListings;
  window.showListings = function () {
    if (!PHONE.matches && isOpen()) return;
    prevShowListings();
  };
  $("toggleChat").addEventListener("click", () => (isOpen() && !PHONE.matches ? window.setView("insights") : openChat()));

  // Chat | List | Areas tabs at the top of the three side panels (desktop)
  function tabsHtml(on) {
    const n = (($("stat-count") || {}).textContent || "").trim();
    const areas = areaMode === "neighbourhood" ? `<button type="button" data-v="areas" class="${on === "areas" ? "on" : ""}">Areas</button>` : "";
    return `<button type="button" data-v="chat" class="${on === "chat" ? "on" : ""}">Chat</button>`
      + `<button type="button" data-v="listings" class="${on === "listings" ? "on" : ""}">List${n && n !== "–" ? ` (${esc(n)})` : ""}</button>${areas}`;
  }
  function refreshTabs() {
    [["chatPanel", "chat"], ["listingsPanel", "listings"], ["areasPanel", "areas"]].forEach(([id, on]) => {
      const host = $(id);
      if (!host) return;
      let bar = host.querySelector(":scope > .side-tabs");
      if (!bar) {
        bar = document.createElement("div");
        bar.className = "side-tabs";
        bar.setAttribute("role", "tablist");
        host.prepend(bar);
        bar.addEventListener("click", (e) => { const b = e.target.closest("button[data-v]"); if (b) window.setView(b.dataset.v); });
      }
      bar.innerHTML = tabsHtml(on);
    });
  }
  new MutationObserver(refreshTabs).observe($("stat-count"), { childList: true, characterData: true, subtree: true });

  // Phone: the Areas tab folds into Listings as a Homes / Areas switch
  function phoneSwitch() {
    ["mobileListingsPanel", "mobileAreasPanel"].forEach((id) => {
      const host = $(id);
      if (!host || host.querySelector(".homes-areas")) return;
      const sw = document.createElement("div");
      sw.className = "homes-areas";
      sw.innerHTML = `<button type="button" data-t="listings">Homes</button><button type="button" data-t="areas">Areas</button>`;
      sw.addEventListener("click", (e) => { const b = e.target.closest("button[data-t]"); if (b) goTab(b.dataset.t); });
      host.prepend(sw);
    });
  }
  phoneSwitch();
  new MutationObserver(() => {
    const tab = document.body.dataset.mtab;
    document.querySelectorAll(".homes-areas button").forEach((b) => b.classList.toggle("on", b.dataset.t === tab));
    const listTab = document.querySelector('.mobile-tab[data-tab="listings"]');
    if (listTab && tab === "areas") listTab.classList.add("active");
    if (tab === "ask") { delete document.body.dataset.chatReturn; start(); setTimeout(() => { scrollEnd(); autoGrow(); }, 30); }
  }).observe(document.body, { attributes: true, attributeFilter: ["data-mtab"] });
  $("chatBackPill").addEventListener("click", () => { delete document.body.dataset.chatReturn; goTab("ask"); });

  // ───────── sign-in gate (accounts: app/accounts.py, D51) and free questions when signed out (D58) ─────────
  // `free` is the server's word on a signed-out visitor: {remaining, total, reason: null|"used"|"paused", site_key},
  // from /ask/status and every answer; null when signed in (or when there are no free questions: the plain gate).
  let free = null;
  const spent = () => !!(free && free.reason);
  const gatePrompt = $("chatSignIn");
  const PLAIN = { title: gatePrompt.querySelector(".chat-signin-title").textContent, text: gatePrompt.querySelector(".chat-signin-text").textContent };
  // The sign-up prompt, plain ("Sign in to ask…") or with why the free questions stopped and what an account adds
  function fillPrompt(el, reason) {
    el.querySelector(".chat-signin-title").textContent = reason ? whyStopped(reason) : PLAIN.title;
    el.querySelector(".chat-signin-text").textContent = !reason ? PLAIN.text
      : fr() ? "Créez un compte gratuit pour continuer." : "Create a free account to keep asking.";
    el.querySelector(".chat-signin-perks").hidden = !reason;
    const [signIn, signUp] = el.querySelectorAll(".chat-signin-btn");
    signIn.classList.toggle("ghost", !!reason);
    signUp.classList.toggle("ghost", !reason);
  }
  const whyStopped = (reason) => (reason === "paused" ? (fr() ? "Les questions gratuites sont suspendues pour aujourd'hui" : "Free questions are paused for today")
    : fr() ? "Vos questions gratuites sont utilisées" : "You've used your free questions");
  // The line under the box: what is left, or (the box gone, the prompt maybe below the fold) why it stopped
  function freeLine() {
    if (!free) return;
    const n = free.remaining, t = free.total;
    $("chatFreeText").textContent = spent() ? whyStopped(free.reason)
      : fr() ? `Il reste ${n} de ${t} questions gratuites` : `${n} of ${t} free questions left`;
    $("chatFreeSignUp").textContent = spent() ? (fr() ? "Créer un compte" : "Create account")
      : fr() ? "Créer un compte pour en poser plus" : "Sign up for more";
  }
  // Draws what `free` says: the line under the box, or (none left) the sign-up prompt in the box's place
  function setFree(next) {
    free = next || null;
    [$("chatMenuAccount"), $("chatLogout"), panel.querySelector(".chat-menu-who")].forEach((el) => { el.hidden = !!free; });
    $("chatFree").hidden = !free;
    $("chatHint").hidden = !!free;
    $("chatForm").hidden = spent();
    $("chatTurnstile").hidden = !free || spent();
    sugEl.hidden = spent();
    freeLine();
    let card = thread.querySelector(".chat-join");
    if (!spent() || isEmpty()) { if (card) card.remove(); return; }
    const added = !card;
    if (added) {
      card = gatePrompt.cloneNode(true);
      card.removeAttribute("id");
      card.hidden = false;
      card.classList.add("chat-join");
      thread.appendChild(card);
    }
    fillPrompt(card, free.reason);
    if (added) {   // keep the last answer's start in view, with the prompt under it
      const last = [...thread.querySelectorAll(".bot, .me")].pop();
      if (last) thread.scrollTop += last.getBoundingClientRect().top - thread.getBoundingClientRect().top - 8;
    }
  }

  // Turnstile (Cloudflare's bot check) for free questions only; its script is loaded when a signed-out visitor can ask
  let tsWidget = null, tsLoading = false;
  function loadTurnstile() {
    if (window.turnstile || tsLoading) return;
    tsLoading = true;
    const s = document.createElement("script");
    s.src = "https://challenges.cloudflare.com/turnstile/v0/api.js?render=explicit";
    s.async = true;
    s.onerror = () => { tsLoading = false; s.remove(); };   // blocked or offline: tried again on the next question
    document.head.appendChild(s);
  }
  // The widget's token, waiting up to 20 s (it is usually ready before the visitor has typed). "" when there is none.
  async function humanToken() {
    const until = Date.now() + 20000;
    loadTurnstile();
    while (free && Date.now() < until) {
      if (window.turnstile) {
        if (tsWidget === null) tsWidget = window.turnstile.render("#chatTurnstile", { sitekey: free.site_key, appearance: "interaction-only" });
        const token = window.turnstile.getResponse(tsWidget);
        if (token) return token;
      }
      await new Promise((resolve) => setTimeout(resolve, 200));
    }
    return "";
  }
  function resetTurnstile() {   // a token works once
    if (tsWidget !== null && window.turnstile) window.turnstile.reset(tsWidget);
  }

  let started = false;
  async function start() {
    if (started) return;
    started = true;
    try {
      const { data } = await api("/ask/status", null, "GET");
      if (!data.authed) {
        setFree(data.free);
        if (!free || (spent() && isEmpty())) return showGate("signin");
        renderMeter(null);
        showMain();
        if (!spent()) humanToken();   // gets the check done before the first question
        return;
      }
      setFree(null);
      $("chatWho").textContent = data.username || "";
      renderMeter(data.meter);
      showMain();
    } catch (e) {
      started = false;
      showGate("error");
    }
  }
  function showGate(kind, note) {
    $("chatMain").hidden = true;
    $("chatLogin").hidden = false;
    $("chatSignIn").hidden = kind !== "signin";
    fillPrompt(gatePrompt, spent() ? free.reason : null);
    $("chatGateNote").textContent = note || (kind === "error" ? "Couldn't reach the chat. Try again later." : "");
  }
  $("chatLogout").addEventListener("click", async () => {
    closeMenu(false);
    try { await api("/account/logout", {}); } catch (e) { /* the cookie expires anyway */ }
    started = false;
    renderMeter(null);
    setFree(null);
    showGate("signin");
  });
  // Back from the account page (/account?next=/ottawa_active#chat): open the chat.
  if (location.hash === "#chat") {
    history.replaceState(null, "", location.pathname + location.search);
    setTimeout(() => openChat(), 0);
  }

  // ───────── usage meter (D52): today and this week, from /ask/status and every /ask answer ─────────
  // {admin: true} -> "Admin: no limit"; else {day: {percent, resets_at}, week: {percent, resets_at}} (UTC ISO times).
  let meterNow = null, meterTimer = null, meterRefetching = false;
  function resetsIn(iso) {
    const mins = Math.max(0, Math.ceil((Date.parse(iso) - Date.now()) / 60000));
    if (mins < 1) return fr() ? "réinitialisé dans moins d'une minute" : "resets in less than a minute";
    const h = Math.floor(mins / 60), m = mins % 60;
    return `${fr() ? "réinitialisé dans" : "resets in"} ${h ? `${h} h ` : ""}${h && !m ? "" : `${m} min`}`.trim();
  }
  const WEEK_RESET = () => (fr() ? "réinitialisé lundi à 0 h" : "resets Mon 12:00 a.m.");
  const pctOf = (part) => Math.max(0, Math.min(100, Math.round(part.percent || 0)));
  function meterRow(key, part, text) {
    const pct = pctOf(part);
    $(`meter${key}Fill`).style.width = `${pct}%`;
    $(`meter${key}Bar`).setAttribute("aria-valuenow", String(pct));
    $(`meter${key}Text`).textContent = `${fr() ? `${pct} % utilisé` : `${pct}% used`} · ${text}`;
    $(`meter${key}Bar`).closest(".meter-row").classList.toggle("full", pct >= 100);
  }
  // The one line under the box: what is left of the tighter limit, or which limit is reached (red). Opens About.
  function drawUsage(m) {
    const btn = $("chatUsage");
    btn.hidden = !m;
    if (!m) return;
    let pct = 0, text, full = false;
    if (m.admin) text = fr() ? "Admin : aucune limite" : "Admin: no limit";
    else {
      const day = pctOf(m.day), week = pctOf(m.week);
      if (week >= 100) { full = true; pct = 100; text = `${fr() ? "Limite de la semaine atteinte" : "Weekly limit reached"} · ${WEEK_RESET()}`; }
      else if (day >= 100) { full = true; pct = 100; text = `${fr() ? "Limite du jour atteinte" : "Daily limit reached"} · ${resetsIn(m.day.resets_at)}`; }
      else if (week > day) { pct = week; text = fr() ? `Il reste ${100 - week} % cette semaine` : `${100 - week}% left this week`; }
      else { pct = day; text = fr() ? `Il reste ${100 - day} % aujourd'hui` : `${100 - day}% left today`; }
    }
    btn.classList.toggle("full", full);
    btn.classList.toggle("admin", !!m.admin);
    $("chatUsageFill").style.width = `${pct}%`;
    $("chatUsageText").textContent = text;
  }
  function drawMeter() {
    const m = meterNow;
    $("chatMeter").hidden = !m;
    drawUsage(m);
    if (!m) return;
    $("meterAdmin").hidden = !m.admin;
    $("meterAdmin").textContent = fr() ? "Admin : aucune limite" : "Admin: no limit";
    document.querySelectorAll("#chatMeter .meter-row").forEach((row) => { row.hidden = !!m.admin; });
    if (m.admin) return;
    // A limit has reset since the numbers came: ask the server once for the new ones.
    if ([m.day, m.week].some((p) => Date.parse(p.resets_at) <= Date.now()) && !meterRefetching) {
      meterRefetching = true;
      api("/ask/status", null, "GET").then(({ data }) => { if (data.authed) renderMeter(data.meter); })
        .catch(() => {}).finally(() => { meterRefetching = false; });
    }
    meterRow("Day", m.day, resetsIn(m.day.resets_at));
    meterRow("Week", m.week, WEEK_RESET());
  }
  function renderMeter(meter) {
    if (meter === undefined) return;          // an answer without one (a refusal before the turn): keep the last
    meterNow = meter;
    drawMeter();
    clearInterval(meterTimer);
    if (meter && !meter.admin) meterTimer = setInterval(drawMeter, 60000);   // "resets in" counts down
  }

  function showMain() {
    $("chatLogin").hidden = true;
    $("chatMain").hidden = false;
    renderAll();
    setFree(free);
    autoGrow();
    box.focus({ preventScroll: true });
  }

  // ───────── rendering ─────────
  const fr = () => S.lang === "fr";
  const money = (n) => (n == null ? "–" : fr() ? `${Math.round(n).toLocaleString("fr-CA")} $` : `$${Math.round(n).toLocaleString("en-CA")}`);
  const shortK = (n) => (fr() ? `${Math.round(n / 1000)} k$` : `$${Math.round(n / 1000)}K`);
  // A percentage search (D50) sends r.change = {basis, amount, pct}: the dollars and percent of the price asked about
  const pctText = (v) => (fr() ? `${Math.abs(v).toFixed(1).replace(".", ",")} %` : `${Math.abs(v).toFixed(1)}%`);
  function activeChange(c) {
    const up = c.amount > 0, mark = !c.amount ? "=" : up ? "▲" : "▼";
    const since = c.basis === "last" ? (fr() ? "au dernier changement" : "at last change")
      : fr() ? "depuis le premier prix" : "since first ask";
    return `<span class="since ${!c.amount ? "" : up ? "upc" : "cut"}">${mark} ${money(Math.abs(c.amount))} (${pctText(c.pct)}) ${since}</span>`;
  }

  // ───────── sale cards (sold map): the sold price large, the date, the difference from asking in words, days to sell ─────────
  const MONTHS = { en: ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"],
    fr: ["janv.", "févr.", "mars", "avr.", "mai", "juin", "juill.", "août", "sept.", "oct.", "nov.", "déc."] };
  function saleDay(iso) {
    const m = /^(\d{4})-(\d{2})-(\d{2})/.exec(iso || "");
    if (!m) return "";
    const d = Number(m[3]), month = MONTHS[fr() ? "fr" : "en"][Number(m[2]) - 1];
    return fr() ? `${d} ${month} ${m[1]}` : `${month} ${d}, ${m[1]}`;
  }
  function vsAsking(r) {
    const change = r.change, diff = change ? change.amount : r.diff_vs_ask, first = change && change.basis === "original";
    if (diff == null) return "";
    const pct = change ? ` (${pctText(change.pct)})` : "";
    const asked = fr() ? (first ? "premier prix demandé" : "prix demandé") : first ? "first asking" : "asking";
    if (!diff) return `<span class="vs flat">= ${fr() ? "au" : "at"} ${asked}${pct}</span>`;
    const over = diff > 0, amount = money(Math.abs(diff)) + pct;
    const words = fr() ? `${amount} ${over ? "au-dessus du" : "sous le"} ${asked}` : `${amount} ${over ? "over" : "under"} ${asked}`;
    return `<span class="vs ${over ? "over" : "under"}">${over ? "▲" : "▼"} ${words}</span>`;
  }
  // a "pool" search finds private and building/community pools: each card says which (D60)
  function poolLine(r) {
    const words = { private: ["Private pool", "Piscine privée"], shared: ["Shared pool (building or community)", "Piscine partagée"],
      both: ["Private + shared pool", "Piscines privée et partagée"] }[r.pool_kind];
    return words ? `<span class="mt">${words[fr() ? 1 : 0]}</span>` : "";
  }

  function saleCard(r, big) {
    const photo = r.photo ? `<img src="${esc(r.photo)}" alt="" loading="lazy" referrerpolicy="no-referrer" onerror="this.remove()">` : "";
    const day = saleDay(r.sold_date), n = r.days_on_market;
    const when = day ? `${fr() ? "Vendue le" : "Sold"} ${day}` : fr() ? "Vendue, date non indiquée" : "Sold, date not stated";
    const took = n == null ? "" : fr() ? `${n} j pour vendre` : `${n} day${n === 1 ? "" : "s"} to sell`;
    return `<button type="button" class="c-card sale${big ? " big" : ""}" data-mls="${esc(r.mls)}"><span class="ph">${photo}</span>
      <span class="ci"><strong>${money(r.sold_price)}</strong><span class="sd">${when}</span>${vsAsking(r)}
      <span class="ad">${esc(r.address || "")}</span>
      <span class="mt">${r.beds ?? "–"} ${fr() ? "ch." : "bd"} · ${r.baths ?? "–"} ${fr() ? "sdb" : "ba"}${took ? ` · ${took}` : ""}</span>${poolLine(r)}</span></button>`;
  }

  function card(r, { big = false } = {}) {
    if (SOLD) return saleCard(r, big);
    const since = r.change ? 0 : r.price_vs_original;   // a percentage search shows its own line instead
    const cut = since && since < 0 ? `<span class="cut">▼ ${shortK(-since)}</span>` : "";
    const up = since && since > 0 ? `<span class="upc">▲ ${shortK(since)}</span>` : "";
    const photo = r.photo ? `<img src="${esc(r.photo)}" alt="" loading="lazy" referrerpolicy="no-referrer" onerror="this.remove()">` : "";
    const dom = r.days_on_market == null ? "" : ` · ${r.days_on_market} ${fr() ? "j" : r.days_on_market === 1 ? "day" : "days"}`;
    return `<button type="button" class="c-card${big ? " big" : ""}" data-mls="${esc(r.mls)}"><span class="ph">${photo}</span>
      <span class="ci"><strong>${money(r.list_price)}</strong> ${cut}${up}${r.change ? activeChange(r.change) : ""}<span class="ad">${esc(r.address || "")}</span>
      <span class="mt">${r.beds ?? "–"} ${fr() ? "ch." : "bd"} · ${r.baths ?? "–"} ${fr() ? "sdb" : "ba"}${dom}</span>${poolLine(r)}</span></button>`;
  }

  function botHtml(p) {
    const parts = [];
    if (p.question) parts.push(`<p class="ans">${esc(p.question)}</p>`);
    else if (p.headline) parts.push(`<p class="ans">${esc(p.headline)}</p>`);
    // an answer about one home: the words of the listing it rests on, checked on the server
    const quotes = (p.answer && p.answer.quotes) || [];
    if (quotes.length) {
      parts.push(`<div class="quotes"><span class="small">${fr() ? "Selon l'annonce" : "From the listing"}</span>`
        + `${quotes.map((q) => `<blockquote>${esc(q.text)}</blockquote>`).join("")}</div>`);
    }
    const ch = p.changes || {};
    const chg = [...(ch.added || []).map((x) => `+ ${esc(x)}`), ...(ch.removed || []).map((x) => `− ${esc(x)}`)];
    if (chg.length && p.route !== "one_home") parts.push(`<div class="chg">${chg.join(" · ")}</div>`);
    if (p.home && p.results && p.results[0]) {
      const r = p.results[0];
      parts.push(card(r, { big: true }));
      parts.push(`<dl class="facts">${p.home.facts.map((f) => `<div><dt>${esc(f.label)}</dt><dd>${esc(f.value)}</dd></div>`).join("")}</dl>`);
      parts.push(`<div class="row-btns"><a class="c-btn" href="${esc(r.url)}" target="_blank" rel="noopener">${fr() ? "Voir sur Redfin" : "View on Redfin"} ↗</a>`
        + `<button type="button" class="c-btn alt cm-only" data-go="map">${fr() ? "Voir sur la carte" : "Show on the map"}</button></div>`);
      const dated = SOLD ? (fr() ? "Vendue le" : "Sold on") : fr() ? "Données de l'annonce au" : "Listing data as of";
      parts.push(`<p class="small">${dated} ${esc(SOLD ? saleDay(p.home.as_of) : p.home.as_of || "")}.</p>`);
    } else if (p.results && p.results.length) {
      parts.push(p.results.slice(0, 5).map((r) => card(r)).join(""));
      // ranked: the map and list hold only the homes checked against the wish; otherwise every filter match
      // (a sold search can match more than the map holds: then the buttons count what the list really has)
      const n = p.ranked_mls ? p.ranked_mls.length : SOLD && p.matched_mls ? p.matched_mls.length : p.counts && p.counts.matched;
      if (n > p.results.length) parts.push(`<button type="button" class="c-link cd-only" data-go="listings">${fr() ? `Les ${n} dans la liste` : `All ${n} in the list`} →</button>`);
      if (n) parts.push(`<button type="button" class="c-btn cm-only" data-go="map">${fr() ? `Voir ${n} sur la carte` : `Show ${n} on the map`}</button>`);
    }
    (p.notes || []).forEach((n) => parts.push(`<p class="small">${esc(n)}</p>`));
    if (p.draw_offer && p.turn_id && window.drawArea) {
      parts.push(`<button type="button" class="c-btn" data-draw="${esc(p.turn_id)}">${fr() ? "Dessiner sur la carte" : "Draw it on the map"}</button>`);
    }
    if (p.data_note) parts.push(`<p class="small">${esc(p.data_note)}</p>`);
    return `<div class="bot">${parts.join("")}</div>`;
  }

  function msgHtml(m) {
    if (m.who === "me") return `<div class="me">${esc(m.text)}</div>`;
    if (m.who === "sys") return `<div class="sys">${esc(m.text)}</div>`;
    if (m.who === "welcome") return "";
    return botHtml(m.payload) + fbHtml(m);
  }

  // Line icons (24 px grid, 2 px stroke, currentColor), drawn at 16-18 px by CSS
  const ICONS = {
    up: '<path d="M7 10v12"/><path d="M15 5.88 14 10h5.83a2 2 0 0 1 1.92 2.56l-2.33 8A2 2 0 0 1 17.5 22H4a2 2 0 0 1-2-2v-8a2 2 0 0 1 2-2h2.76a2 2 0 0 0 1.79-1.11L12 2a3.13 3.13 0 0 1 3 3.88Z"/>',
    down: '<path d="M17 14V2"/><path d="M9 18.12 10 14H4.17a2 2 0 0 1-1.92-2.56l2.33-8A2 2 0 0 1 6.5 2H20a2 2 0 0 1 2 2v8a2 2 0 0 1-2 2h-2.76a2 2 0 0 0-1.79 1.11L12 22a3.13 3.13 0 0 1-3-3.88Z"/>',
    home: '<path d="M3 11l9-7 9 7v9h-6v-6H9v6H3z"/>',
    cut: '<path d="M22 17l-8.5-8.5-5 5L2 7"/><path d="M16 17h6v-6"/>',
    over: '<path d="M22 7l-8.5 8.5-5-5L2 17"/><path d="M16 7h6v6"/>',
    train: '<rect x="6" y="3" width="12" height="14" rx="3"/><path d="M8 21l2-4M16 21l-2-4M6 11h12"/>',
    chart: '<path d="M4 20V10M10 20V4M16 20v-7M22 20H2"/>',
    calendar: '<rect x="3" y="4" width="18" height="18" rx="2"/><path d="M16 2v4M8 2v4M3 10h18"/>',
  };
  const ico = (paths) => `<svg class="c-ico" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${paths}</svg>`;

  // ───────── feedback: thumbs up/down under each answer, a down opens reasons and a comment (POST /ask/feedback) ─────────
  const REASONS = [["wrong_homes", "Wrong homes", "Mauvaises propriétés"], ["missed_filter", "Missed a filter", "Filtre oublié"],
    ["wrong_fact", "Wrong fact", "Fait inexact"], ["too_slow", "Too slow", "Trop lent"], ["other", "Other", "Autre"]];
  function fbHtml(m) {
    const id = m.payload && m.payload.turn_id;
    if (!id || free) return "";   // ratings need an account
    const f = m.fb || {};
    const note = { sending: fr() ? "Envoi…" : "Sending…", sent: fr() ? "Merci !" : "Thanks!",
      error: fr() ? "Pas envoyé. Réessayez." : "Not sent. Try again." }[f.state] || "";
    const btn = (rate, icon, label) => `<button type="button" class="fb-btn" data-rate="${rate}" aria-pressed="${f.rating === rate}" aria-label="${label}" title="${label}">${icon}</button>`;
    let html = `<div class="fb" data-turn="${esc(id)}">${btn("up", ico(ICONS.up), fr() ? "Bonne réponse" : "Good answer")}${btn("down", ico(ICONS.down), fr() ? "Mauvaise réponse" : "Bad answer")}`
      + `<span class="fb-note" role="status">${esc(note)}</span>`;
    if (f.rating === "down" && f.open) {
      const picked = new Set(f.reasons || []);
      html += `<div class="fb-more"><span class="small">${fr() ? "Qu'est-ce qui n'allait pas ?" : "What went wrong?"}</span><div class="fb-reasons">`
        + REASONS.map(([key, en, frl]) => `<button type="button" data-reason="${key}" aria-pressed="${picked.has(key)}">${esc(fr() ? frl : en)}</button>`).join("")
        + `</div><label class="sr-only" for="fb-${esc(id)}">${fr() ? "Commentaire" : "Comment"}</label>`
        + `<textarea id="fb-${esc(id)}" class="fb-comment" rows="2" maxlength="300" placeholder="${fr() ? "Un commentaire ? (facultatif)" : "Anything to add? (optional)"}">${esc(f.comment || "")}</textarea>`
        + `<button type="button" class="c-btn fb-send" data-fbsend="1">${fr() ? "Envoyer" : "Send"}</button></div>`;
    }
    return html + "</div>";
  }
  function fbMsg(id) { return S.msgs.find((m) => m.payload && m.payload.turn_id === id); }
  function fbRender(m) {
    const el = [...thread.querySelectorAll(".fb[data-turn]")].find((x) => x.dataset.turn === m.payload.turn_id);
    if (el) el.outerHTML = fbHtml(m);
  }
  async function fbSend(m) {
    const f = m.fb;
    f.state = "sending";
    fbRender(m);
    let status = 0;
    try {
      const res = await fetch("/ask/feedback", { method: "POST", credentials: "same-origin", headers: { "Content-Type": "application/json", "X-Requested-With": "fetch" },
        body: JSON.stringify({ turn_id: m.payload.turn_id, rating: f.rating, reasons: f.rating === "down" ? f.reasons || [] : [],
          comment: f.rating === "down" ? (f.comment || "").slice(0, 300) : "" }) });
      status = res.status;
    } catch (e) { /* offline */ }
    if (status === 401) { started = false; showGate("signin", "Your session ended. Sign in again."); return; }
    f.state = status === 204 ? "sent" : "error";
    fbRender(m);
    save();
  }
  function onFeedback(e, el) {
    const m = fbMsg(el.dataset.turn);
    if (!m) return;
    const box_ = el.querySelector(".fb-comment");
    m.fb = m.fb || {};
    if (box_) m.fb.comment = box_.value;
    const rate = e.target.closest("[data-rate]"), reason = e.target.closest("[data-reason]");
    if (rate) {
      m.fb.rating = rate.dataset.rate;
      m.fb.open = m.fb.rating === "down";
      fbSend(m);                                   // the rating counts at once; reasons and a comment replace it later
    } else if (reason) {
      const set = new Set(m.fb.reasons || []);
      set.has(reason.dataset.reason) ? set.delete(reason.dataset.reason) : set.add(reason.dataset.reason);
      m.fb.reasons = REASONS.map((r) => r[0]).filter((k) => set.has(k));
      fbRender(m);
    } else if (e.target.closest("[data-fbsend]")) {
      m.fb.open = false;
      fbSend(m);
    }
  }
  // An empty chat (nothing asked yet) shows a short heading and the starters instead of a thread
  const isEmpty = () => !S.msgs.some((m) => m.who !== "welcome");
  function emptyHtml() {
    const title = SOLD ? (fr() ? "Quelles ventes voulez-vous voir ?" : "What sales do you want to look at?")
      : fr() ? "Que cherchez-vous ?" : "What are you looking for?";
    const sub = SOLD ? (fr() ? "Les épingles et la liste suivent vos réponses." : "The pins and the list follow your answers.")
      : fr() ? "La carte et la liste suivent vos réponses." : "The map and the list follow your answers.";
    return `<div class="chat-empty"><h3>${esc(title)}</h3><p>${esc(sub)} <button type="button" class="c-inline" data-about="1">${fr() ? "Que puis-je demander ?" : "What can I ask?"}</button></p></div>`;
  }
  function renderAll() {
    const empty = isEmpty();
    panel.classList.toggle("is-empty", empty);
    thread.innerHTML = empty ? emptyHtml() : S.msgs.map(msgHtml).join("");
    renderChips();
    const last = [...S.msgs].reverse().find((m) => m.who === "bot");
    renderSuggestions(last ? last.payload.suggestions : SOLD ? SOLD_STARTERS : STARTERS);
    chrome();
    scrollEnd();
  }
  // The first message leaves the empty state: the heading and the starter list go, the thread starts
  function leaveEmpty() {
    if (!panel.classList.contains("is-empty")) return;
    panel.classList.remove("is-empty");
    thread.innerHTML = "";
    sugEl.classList.remove("starters");
  }
  function scrollEnd() { thread.scrollTop = thread.scrollHeight; }
  function push(m) {
    leaveEmpty();
    S.msgs.push(m);
    thread.insertAdjacentHTML("beforeend", msgHtml(m));
    const join = thread.querySelector(".chat-join");
    if (join) thread.appendChild(join);   // the sign-up prompt stays last
    chrome();
    save();
    scrollEnd();
  }

  // ───────── the panel's fixed words and buttons (English or French, from the last answer's language) ─────────
  function setLabel(el, text) { el.setAttribute("aria-label", text); el.title = text; }
  function chrome() {
    $("chatUndo").hidden = !S.stack.length;
    $("chatReset").hidden = isEmpty();
    $("chatUndo").textContent = fr() ? "Annuler" : "Undo";
    $("chatReset").textContent = fr() ? "Recommencer" : "Start over";
    setLabel($("chatInfo"), fr() ? "À propos de ce clavardage" : "About this chat");
    setLabel($("chatMoreBtn"), fr() ? "Plus" : "More");
    setLabel($("chatSend"), fr() ? "Envoyer" : "Send");
    setLabel($("chatAboutClose"), fr() ? "Fermer" : "Close");
    $("chatAboutTitle").textContent = fr() ? "À propos de ce clavardage" : "About this chat";
    $("chatWhoLab").textContent = fr() ? "Connecté en tant que" : "Signed in as";
    $("chatMenuAccount").textContent = fr() ? "Compte" : "Account";
    $("chatMenuPrivacy").textContent = fr() ? "Confidentialité" : "Privacy";
    $("chatLogout").textContent = fr() ? "Se déconnecter" : "Sign out";
    $("chatCtxLab").textContent = fr() ? "Filtres utilisés :" : "Filters in use:";
    $("chatHint").textContent = fr() ? "Entrée pour envoyer · Maj+Entrée pour une nouvelle ligne" : "Enter to send · Shift+Enter for a new line";
    $("chatKeptText").textContent = fr() ? "Les conversations sont conservées 30 jours pour améliorer les réponses." : "Conversations are kept for 30 days to improve answers.";
    $("chatAboutPrivacy").textContent = fr() ? "Confidentialité" : "Privacy";
    $("meterDayLab").textContent = fr() ? "Aujourd'hui" : "Today";
    $("meterWeekLab").textContent = fr() ? "Cette semaine" : "This week";
    box.placeholder = SOLD ? (fr() ? "Questions sur les propriétés vendues à Ottawa" : "Ask about homes sold in Ottawa")
      : fr() ? "Questions sur les propriétés à vendre à Ottawa" : "Ask about homes for sale in Ottawa";
    if (meterNow) drawMeter();
    freeLine();
  }

  function renderChips(list) {
    const chips = list || S.chips || [];
    chipsEl.innerHTML = chips.length
      ? chips.map((c) => `<button type="button" class="chip" data-key="${esc(c.key)}"${c.index != null ? ` data-index="${c.index}"` : ""} title="${fr() ? "Retirer" : "Remove"}">${esc(c.label)} <span aria-hidden="true">×</span></button>`).join("")
      : `<span class="none">${SOLD ? (fr() ? "Tout Ottawa, vendues" : "All of Ottawa, sold") : fr() ? "Tout Ottawa, à vendre" : "All of Ottawa, for sale"}</span>`;
  }
  // On an empty chat the starters are a list of rows with an icon (phones; pills on a desktop), then one row of pills
  function renderSuggestions(list) {
    S.sugs = list || [];
    const starters = panel.classList.contains("is-empty");
    sugEl.classList.toggle("starters", starters);
    sugEl.innerHTML = S.sugs.map((s, i) => `<button type="button" data-i="${i}">${starters && s.icon ? ico(ICONS[s.icon]) : ""}<span>${esc(s.label)}</span></button>`).join("");
  }

  const WELCOME = {
    en: { title: "Ask me about Ottawa homes for sale.", body: "I search the homes for sale on this map, and the sales collected since June 2025. I answer with the map: your filters, the pins and the list follow the chat.",
      note: "Work in progress. I can't help with mortgages, schools or legal questions, and I don't judge neighbourhoods by who lives there." },
    fr: { title: "Posez-moi vos questions sur les propriétés à vendre à Ottawa.", body: "Je cherche parmi les propriétés à vendre de cette carte et les ventes recueillies depuis juin 2025.", note: "En développement." },
  };
  const SOLD_WELCOME = {
    en: { title: "Ask me about homes sold in Ottawa.", body: "I search the sales on this map: sold price and date, the asking price and the days to sell. The pins and the list follow the chat.",
      note: "Work in progress. Sales were collected mostly since June 2025, with some months missing. These homes have sold: they can't be visited or bought." },
    fr: { title: "Posez-moi vos questions sur les propriétés vendues à Ottawa.", body: "Je cherche parmi les ventes de cette carte : prix et date de vente, prix demandé et jours pour vendre.",
      note: "En développement. Ces propriétés sont vendues." },
  };
  const SOLD_STARTERS = [
    { label: "Sold over asking", icon: "over", action: { type: "set", values: { sold_vs_ask: "over" } } },
    { label: "Sold in the last 3 months", icon: "calendar", action: { type: "set", values: { sold_within_months: 3 } } },
    { label: "Townhouses sold under $650k", icon: "home", action: { type: "set", values: { ptypes: ["Townhome"], max_price: 650000 } } },
    { label: "Median sold price this year", icon: "chart", message: "What's the median sold price in Ottawa this year?" },
  ];
  const STARTERS = [
    { label: "3+ bedrooms under $700k", icon: "home", action: { type: "set", values: { beds_min: 3, max_price: 700000 } } },
    { label: "Homes with a price cut", icon: "cut", action: { type: "set", values: { price_cut: true } } },
    { label: "Condos near an O-Train station", icon: "train", action: { type: "set", values: { ptypes: ["Condo"], max_rail_km: 1.0 } } },
    { label: "Average sale price this year", icon: "chart", message: "What's the average sale price in Ottawa this year?" },
  ];
  // Example questions in About this chat (filters the chat knows: area, type, price, garage, basement, days listed)
  const EXAMPLES = {
    en: ["Detached homes in Kanata under $900k", "With a garage and a finished basement", "Only the ones listed this week"],
    fr: ["Maisons isolées à Kanata sous 900 000 $", "Avec un garage et un sous-sol fini", "Seulement celles affichées cette semaine"],
  };
  const SOLD_EXAMPLES = {
    en: ["Townhouses sold in Barrhaven this year", "Only the ones that sold over asking", "Detached homes sold in the last 6 months"],
    fr: ["Maisons en rangée vendues à Barrhaven cette année", "Seulement celles vendues au-dessus du prix demandé", "Maisons isolées vendues dans les 6 derniers mois"],
  };
  function aboutHtml() {
    const lang = fr() ? "fr" : "en";
    const w = (SOLD ? SOLD_WELCOME : WELCOME)[lang], ex = (SOLD ? SOLD_EXAMPLES : EXAMPLES)[lang];
    return `<p>${esc(w.body)}</p><div class="about-ex"><h3>${fr() ? "Exemples" : "Try asking"}</h3>`
      + `<ul>${ex.map((q) => `<li>${fr() ? `« ${esc(q)} »` : `“${esc(q)}”`}</li>`).join("")}</ul></div><p class="about-note">${esc(w.note)}</p>`;
  }

  // ───────── About this chat: a bottom sheet on phones, a popover beside the panel on a desktop ─────────
  const about = $("chatAbout");
  let aboutOpener = null;
  function openAbout(opener) {
    if (about.open) return;
    closeMenu(false);
    aboutOpener = opener || document.activeElement;
    $("chatAboutBody").innerHTML = aboutHtml();
    drawMeter();
    about.classList.toggle("sheet", PHONE.matches);
    if (!PHONE.matches) {
      const r = panel.getBoundingClientRect(), head = panel.querySelector(".chat-head").getBoundingClientRect();
      about.style.left = `${Math.round(r.right + 12)}px`;
      about.style.top = `${Math.round(head.top)}px`;
    } else { about.style.left = ""; about.style.top = ""; }
    about.showModal();
    $("chatAboutClose").focus();
  }
  about.addEventListener("close", () => {
    about.querySelector(".about-in").style.transform = "";
    if (aboutOpener && document.contains(aboutOpener)) aboutOpener.focus({ preventScroll: true });
    aboutOpener = null;
  });
  about.addEventListener("click", (e) => { if (e.target === about) about.close(); });   // the backdrop
  $("chatAboutClose").addEventListener("click", () => about.close());
  $("chatInfo").addEventListener("click", (e) => openAbout(e.currentTarget));
  $("chatUsage").addEventListener("click", (e) => openAbout(e.currentTarget));
  // Phone: drag the sheet down by its top edge to close it
  (function dragToClose() {
    const sheet = about.querySelector(".about-in"), grip = about.querySelector(".about-handle");
    let y0 = null;
    grip.addEventListener("pointerdown", (e) => { if (!about.classList.contains("sheet")) return; y0 = e.clientY; grip.setPointerCapture(e.pointerId); });
    grip.addEventListener("pointermove", (e) => { if (y0 != null) sheet.style.transform = `translateY(${Math.max(0, e.clientY - y0)}px)`; });
    const end = (e) => {
      if (y0 == null) return;
      const dy = e.clientY - y0;
      y0 = null;
      if (dy > 80) about.close(); else sheet.style.transform = "";
    };
    grip.addEventListener("pointerup", end);
    grip.addEventListener("pointercancel", end);
  })();

  // ───────── the ⋯ menu: Signed in as, Account, Privacy, Sign out (menu button pattern) ─────────
  const moreBtn = $("chatMoreBtn"), menu = $("chatMoreMenu");
  const menuItems = () => [...menu.querySelectorAll('[role="menuitem"]')].filter((el) => !el.hidden);
  function openMenu(focusLast) {
    menu.hidden = false;
    moreBtn.setAttribute("aria-expanded", "true");
    const items = menuItems();
    (focusLast ? items[items.length - 1] : items[0]).focus();
  }
  function closeMenu(refocus = true) {
    if (menu.hidden) return;
    menu.hidden = true;
    moreBtn.setAttribute("aria-expanded", "false");
    if (refocus) moreBtn.focus();
  }
  moreBtn.addEventListener("click", () => (menu.hidden ? openMenu(false) : closeMenu()));
  moreBtn.addEventListener("keydown", (e) => {
    if (e.key === "ArrowDown" || e.key === "ArrowUp") { e.preventDefault(); openMenu(e.key === "ArrowUp"); }
  });
  menu.addEventListener("keydown", (e) => {
    const items = menuItems(), i = items.indexOf(document.activeElement);
    const go = (n) => { e.preventDefault(); items[(n + items.length) % items.length].focus(); };
    if (e.key === "ArrowDown") go(i + 1);
    else if (e.key === "ArrowUp") go(i - 1);
    else if (e.key === "Home") go(0);
    else if (e.key === "End") go(items.length - 1);
    else if (e.key === "Escape") { e.preventDefault(); e.stopPropagation(); closeMenu(); }
    else if (e.key === "Tab") closeMenu(false);
    else if (e.key === " " && document.activeElement.tagName === "A") { e.preventDefault(); document.activeElement.click(); }
  });
  document.addEventListener("pointerdown", (e) => { if (!menu.hidden && !e.target.closest(".chat-more")) closeMenu(false); });

  // ───────── one turn ─────────
  // "it" is the home picked on the page, else the home the last answer was about (kept in S.home)
  function context() {
    const picked = SOLD ? S.picked && S.picked.mls : typeof focusedMls !== "undefined" && focusedMls;
    return { selected_mls: picked || S.home || null, shown_mls: S.shown };
  }
  // The shape to send with a turn: the map's drawn area when the chat has not seen it (drawn, or edited, by hand)
  function newShape(action) {
    if (SOLD || !window.drawArea || areaMode !== "draw") return null;
    if (action && (action.type === "draw" || (action.type === "remove" && action.key === "drawn_area"))) return null;
    const points = window.drawArea.points();
    return points && JSON.stringify(points) !== JSON.stringify(S.held) ? points : null;
  }
  async function send(body, { echo, undoTo } = {}) {
    if (S.busy) return;
    S.busy = true;
    leaveEmpty();
    sugEl.innerHTML = "";
    if (echo) push({ who: "me", text: echo });
    const work = document.createElement("div");
    work.className = "sys working";
    work.setAttribute("role", "status");
    const searching = fr() ? "Je cherche…" : SOLD ? "Searching sold homes…" : "Searching homes for sale…";
    work.textContent = body.message ? searching : (fr() ? "Mise à jour…" : "Updating…");
    thread.appendChild(work);
    scrollEnd();
    updateSend();
    S.controller = new AbortController();
    let token = "", next = null;   // a free question's check, and the free questions left after this turn
    try {
      if (free && body.message) {
        token = await humanToken();
        if (!token) {
          work.remove();
          S.history.pop();
          box.value = body.message;   // kept, to send again
          onBoxChange();
          push({ who: "sys", text: fr() ? "Impossible de vérifier que vous êtes humain. Rechargez la page ou connectez-vous." : "Couldn't check that you're human. Reload the page and try again, or sign in." });
          return;
        }
      }
      const drawn = newShape(body.action);
      const { status, data } = await askTurn({ ...body, ...(SOLD ? { map: "sold" } : {}), ...(drawn ? { drawn } : {}), state: S.state || {},
        history: S.history.slice(-4), context: context(), session_id: sessionId(),
        ...(free ? { free: true } : {}), ...(token ? { turnstile_token: token } : {}) }, (event) => showProgress(work, event));
      work.remove();
      if (status === 401) {
        const wasFree = !!free;
        started = false;
        renderMeter(null);
        setFree(null);
        showGate("signin", wasFree ? "" : "Your session ended. Sign in again.");
        return;
      }
      renderMeter(data.meter);
      next = free && data.free;
      if (status === 429 && next && next.reason) {   // no free question left: the prompt says why
        renderChips();
        if (body.message) S.history.pop();
        return;
      }
      if (status !== 200) {
        renderChips();      // a progress line may have shown the new filters: back to the ones in use
        push({ who: "sys", text: data.error || "I couldn't answer that. Your filters didn't change." });
        renderSuggestions(S.sugs);
        scrollEnd();        // the suggestions came back under the thread: keep the whole message in view
        return;
      }
      await applyAnswer(data, body, undoTo);
    } catch (e) {
      work.remove();
      renderChips();
      if (e.name !== "AbortError") push({ who: "sys", text: "I couldn't answer that. Your filters didn't change." });
    } finally {
      // a "Clear" that did not go through: the search still has its area, so the map shows it again
      if (window.drawArea && S.state && S.state.drawn_area && !window.drawArea.points()) window.drawArea.set(S.state.drawn_area);
      S.busy = false;
      S.controller = null;
      updateSend();
      if (token) resetTurnstile();
      if (next) {
        setFree(next);
        if (spent() && isEmpty()) showGate("signin");   // the last question was "start over": the prompt alone
      }
    }
  }
  // The filters are done and the slow ranking call is running: show the new chips and "Checking N homes for …" in the
  // answer's place. Nothing is committed yet (state, undo, history, the map): that happens on the final answer, so the
  // pins change once, from the old result straight to the ranked homes (D43).
  function showProgress(work, event) {
    renderChips(event.chips);
    const ch = event.changes || {};
    const chg = [...(ch.added || []).map((x) => `+ ${esc(x)}`), ...(ch.removed || []).map((x) => `− ${esc(x)}`)];
    work.className = "bot checking";
    work.innerHTML = `<p class="ans working">${esc(event.headline || "")}</p>`
      + (chg.length ? `<div class="chg">${chg.join(" · ")}</div>` : "")
      + `<p class="small">${event.language === "fr" ? "Je lis les descriptions des annonces…" : "Reading the listing descriptions…"}</p>`;
    scrollEnd();
  }
  function sendMessage(text) {
    text = (text || "").trim();
    if (!text) return;
    S.history.push({ role: "user", content: text });
    send({ message: text }, { echo: text });
  }
  function sendAction(action, label) {
    if (label) push({ who: "me", text: label });
    send({ action });
  }

  async function applyAnswer(p, body, undoTo) {
    if (p.route === "command") {
      if (p.command === "undo") return undo();
      if (p.command === "start_over") return startOver();
    }
    S.lang = p.language || S.lang;
    const isSearch = Array.isArray(p.matched_mls);
    if (isSearch && S.state && JSON.stringify(S.state) !== JSON.stringify(p.state) && !(body.action && body.action.type === "restore" && body.undo)) {
      S.stack.push(undoTo || S.state);
    }
    S.state = p.state;
    S.chips = p.chips;
    const aboutOne = p.route === "one_home" || p.route === "home_answer";
    if (p.results && p.results.length && !aboutOne) S.shown = p.results.slice(0, 5).map((r) => r.mls);
    if (aboutOne) S.home = p.select_mls || S.home;
    else if (isSearch) S.home = null;
    if (SOLD && isSearch && !aboutOne) pickSale(null);   // new results: the picked pin is forgotten
    if (p.route === "off_topic") S.history.pop();     // a blocked message is not sent back as context next turn
    else S.history.push({ role: "assistant", content: p.question || p.headline || "" });
    S.history = S.history.slice(-8);
    push({ who: "bot", payload: p });
    renderChips();
    renderSuggestions(p.suggestions);
    chrome();   // the answer's language may differ from the last one
    await followShape(p.state);
    if (isSearch) await showOnMap(p.state, p.ranked_mls || p.matched_mls);
    if (SOLD && isSearch && !p.ranked_mls && p.counts && p.counts.matched > p.matched_mls.length) {
      setDataStatus("limit", `The map and list show the newest ${p.matched_mls.length.toLocaleString()} of ${p.counts.matched.toLocaleString()} sales the chat found. The figures count only those.`);
    }
    if (p.select_mls) focusHome(p.select_mls, p.results && p.results[0]);
    save();
  }

  // ───────── the map follows the chat ─────────
  function bedsList(state) {
    const lo = state.beds_min, hi = state.beds_max;
    if (lo == null && hi == null) return [];
    const top = hi == null ? 5 : Math.min(hi, 5);
    const out = [];
    for (let n = Math.min(lo || 1, 5); n <= top; n++) out.push(n);
    return out.length ? out : [5];
  }
  function snapshot() {
    return JSON.stringify(SOLD ? { f: currentFilters() } : { f: currentFilters(), c: [...selectedChanges].sort() });
  }
  const redraw = () => (SOLD ? fetchFilteredPoints() : fetchActivePoints());
  function applyPanel(state) {
    priceSlider.noUiSlider.set([state.min_price ?? MIN_PRICE, state.max_price ?? MAX_PRICE]);
    domSlider.noUiSlider.set([MIN_DOM, state.max_dom ?? MAX_DOM]);
    selectedBeds = bedsList(state);
    rangeMode = false;
    document.querySelectorAll(".bed-btn").forEach((b) => b.classList.toggle("selected", selectedBeds.includes(Number(b.dataset.bed))));
    selectedPTypes = [...(state.ptypes || [])];
    document.querySelectorAll("#ptypeFilter .ptype-btn").forEach((b) => b.classList.toggle("selected", selectedPTypes.includes(b.dataset.ptype)));
    selectedChanges = state.price_cut ? ["down"] : [];
    document.querySelectorAll("#changeFilter .ptype-btn").forEach((b) => b.classList.toggle("selected", selectedChanges.includes(b.dataset.change)));
    chatMap.panel = snapshot();
  }
  // Switches the area buttons without that ending the chat's results
  async function switchArea(mode) {
    if (typeof setAreaMode !== "function") return;
    chatMap.suppressEnd = true;
    await setAreaMode(mode);
    chatMap.suppressEnd = false;
  }
  // The search's drawn area on the map. A shape drawn for the map alone, which the chat never had, is left alone.
  async function followShape(state) {
    const draw = window.drawArea;
    if (!draw) return;
    const shape = (state && state.drawn_area) || null;
    if (shape) {
      S.held = shape;
      draw.set(shape);
      draw.show(areaMode === "draw" || chatMap.active ? "edit" : "held");
    } else if (S.held) {
      S.held = null;
      draw.set(null);
      if (areaMode === "draw") await switchArea("circle");
    }
  }
  async function showOnMap(state, mls) {
    const shape = window.drawArea && state.drawn_area;
    if (window.drawArea) window.drawArea.cancel();
    chatMap.active = true;
    chatMap.mls = mls;
    if (shape && !SOLD) await switchArea("draw");            // the active map: the drawn area is the area
    else if (areaMode === "neighbourhood") await switchArea("circle");
    if (shape) window.drawArea.show("edit");
    map.closePopup();
    map.removeLayer(circle);
    map.removeLayer(handle);
    if (SOLD) { PAGE.applyPanel(state, bedsList(state)); chatMap.panel = snapshot(); } else applyPanel(state);
    $("chatMapBanner").hidden = false;
    await redraw();
    fitToResults();
  }
  function fitToResults() {
    const pts = ((SOLD ? PAGE.points() : basePoints) || []).filter((p) => p.latitude != null && p.longitude != null);
    const shape = (S.state && S.state.drawn_area) || null;
    if (!pts.length && !shape) return;
    // a drawn area stays whole on screen; otherwise the results
    const bounds = L.latLngBounds(shape || pts.map((p) => [p.latitude, p.longitude]));
    const pad = typeof visibleMapPadding === "function" ? visibleMapPadding(30) : { padding: [30, 30] };
    // sold map: the open chat panel covers the left of the map too (visibleMapPadding only knows the list and the table)
    if (SOLD && !PHONE.matches && isOpen() && pad.paddingTopLeft) {
      const covered = panel.offsetLeft + panel.offsetWidth + 60;   // 60: half a price label past the panel's edge
      pad.paddingTopLeft = [Math.max(pad.paddingTopLeft[0], covered), pad.paddingTopLeft[1]];
    }
    map.fitBounds(bounds, { ...pad, maxZoom: 15 });
  }
  function endChatMap(note) {
    if (!chatMap.active || chatMap.suppressEnd) return;
    chatMap.active = false;
    chatMap.mls = [];
    $("chatMapBanner").hidden = true;
    map.closePopup();
    if (areaMode === "circle") { circle.addTo(map); handle.addTo(map); }
    // "Back to my area" in draw mode: the shape is that area. In another mode it stays, dashed, the chat's until cleared
    if (window.drawArea) window.drawArea.show(areaMode === "draw" ? "edit" : chatHoldsArea() ? "held" : "none");
    if (note) push({ who: "sys", text: note });
    redraw();
  }
  function focusHome(mls, result) {
    if (SOLD) { PAGE.focus(mls, result); return; }
    const pt = (basePoints || []).find((p) => p.mls === mls);
    const lat = pt ? pt.latitude : result && result.latitude, lng = pt ? pt.longitude : result && result.longitude;
    if (lat != null && lng != null) map.setView([lat, lng], Math.max(map.getZoom(), 15));
    if (pt) { setTimeout(() => { highlightListing(mls); setEmphasis("is-linked", [pt]); }, 350); }
  }

  // A row of the List picked while the chat owns the map: zoom to that home and open its card on the map.
  // Desktop: the map beside the list. Phone: the Map tab, with "Back to chat" (the list is one tap away in Listings).
  function popupHtml(pt) {
    const photo = pt.photo ? `<img src="${esc(pt.photo)}" alt="" referrerpolicy="no-referrer" onerror="this.remove()">` : "";
    const dom = pt.dom == null ? "" : ` · ${pt.dom} day${pt.dom === 1 ? "" : "s"} on market`;
    return `<div class="map-card">${photo}<div class="mc-info"><strong>$${Math.round(pt.price || 0).toLocaleString("en-CA")}</strong> ${changeBadge(pt)}
      <p>${esc(pt.address || "Address not shown")}</p>
      <p>${pt.beds ?? "–"} bd · ${pt.baths ?? "–"} ba · ${esc(pt.ptype || "Unknown type")}${dom}</p>
      <a href="${esc(pt.url)}" target="_blank" rel="noopener" class="view-btn">View Details ↗</a></div></div>`;
  }
  function openOnMap(mls) {
    const pt = (basePoints || []).find((p) => p.mls === mls);
    if (!pt || pt.latitude == null || pt.longitude == null) return;
    const ll = L.latLng(pt.latitude, pt.longitude);
    // phone: the pin goes low on the screen so the card above it clears the floating Sold | Active header
    const pad = PHONE.matches ? { paddingTopLeft: [20, 320], paddingBottomRight: [20, 20] }
      : typeof visibleMapPadding === "function" ? visibleMapPadding(40) : { padding: [40, 40] };
    map.closePopup();
    let opened = false;
    const open = () => {
      if (opened) return;
      opened = true;
      L.popup({ className: "map-card-popup", offset: [0, -10], maxWidth: 280, minWidth: 240,
        autoPanPaddingTopLeft: PHONE.matches ? [12, 70] : pad.paddingTopLeft || [40, 40] }).setLatLng(ll).setContent(popupHtml(pt)).openOn(map);
      setEmphasis("is-linked", [pt]);
    };
    map.once("moveend", open);
    setTimeout(open, 700);   // already there: moveend may not fire
    map.fitBounds(L.latLngBounds([ll, ll]), { ...pad, maxZoom: 17 });   // 17: clustering is off, the pin shows on its own
  }
  function onRowPick(e) {
    if (!chatMap.active || e.target.closest("a, button")) return;
    const row = e.target.closest(".listing-row[data-mls]");
    if (!row) return;
    if (PHONE.matches) {
      document.body.dataset.chatReturn = "1";
      goTab("map");
      setTimeout(() => { map.invalidateSize(); openOnMap(row.dataset.mls); }, 250);
    } else openOnMap(row.dataset.mls);
  }
  // The sold list's rows keep what they do without the chat: a click opens the sale's listing page
  if (!SOLD) ["listingRows", "mobileListingRows"].forEach((id) => { const el = $(id); if (el) el.addEventListener("click", onRowPick); });

  // The filter panel changed by hand while the chat owns the map: tell the chat (free), then show the new result.
  function panelValues(prevSnap) {
    const now = JSON.parse(snapshot()), before = JSON.parse(prevSnap || snapshot());
    const f = now.f, b = before.f, values = {};
    if (f.min_dom != null || now.c.includes("up")) return null;   // the chat can't express these: leave chat mode
    if (f.min_price !== b.min_price || f.max_price !== b.max_price) { values.min_price = f.min_price ?? null; values.max_price = f.max_price ?? null; }
    if (f.max_dom !== b.max_dom) values.max_dom = f.max_dom ?? null;
    if (JSON.stringify(f.beds || []) !== JSON.stringify(b.beds || [])) {
      const list = f.beds || [];
      values.beds_min = list.length ? Math.min(...list) : null;
      values.beds_max = list.length && !list.includes(5) ? Math.max(...list) : null;
    }
    if (JSON.stringify(f.ptypes || []) !== JSON.stringify(b.ptypes || [])) values.ptypes = f.ptypes || [];
    if (JSON.stringify(now.c) !== JSON.stringify(before.c)) values.price_cut = now.c.includes("down") ? true : null;
    return values;
  }
  window.chatMap = {
    isActive: () => chatMap.active,
    mls: () => chatMap.mls,
    panelMatches: () => !chatMap.panel || snapshot() === chatMap.panel,
    syncFromPanel: () => {
      const values = SOLD ? PAGE.panelValues(chatMap.panel) : panelValues(chatMap.panel);
      if (!values) { endChatMap(fr() ? "Carte revenue à vos filtres." : "The map is back to your own filters."); return; }
      chatMap.panel = snapshot();
      push({ who: "sys", text: fr() ? "Vous avez changé les filtres." : "You changed the filters." });
      send({ action: { type: "set", values } });
    },
  };
  // ───────── the drawn area (D59) ─────────
  const chatHoldsArea = () => !!(S.state && S.state.drawn_area);
  window.chatHoldsArea = chatHoldsArea;
  // A drawn point dragged (points) or "Clear" (null), from neighbourhoods.js. True: the chat has taken it and will
  // redraw the map with its answer.
  window.chatDraw = (points) => {
    if (!chatHoldsArea()) return false;
    if (chatMap.active && !S.busy) {
      if (!points) push({ who: "sys", text: fr() ? "Retiré : Zone dessinée" : "Removed: Drawn area" });
      send({ action: points ? { type: "draw", points } : { type: "remove", key: "drawn_area" } });
      return true;
    }
    // the map is the visitor's own: the chat's search follows the change, for its next turn
    S.state = { ...S.state, drawn_area: points };
    if (!points) {
      S.held = null;
      S.chips = (S.chips || []).filter((c) => c.key !== "drawn_area");
      renderChips();
    }
    save();
    return false;
  };
  // "Draw it on the map": draw the place the search could not find, then run that search inside the shape
  function drawFor(offer) {
    const draw = window.drawArea;
    if (PHONE.matches) goTab("map");
    draw.start({
      cancel: () => { if (PHONE.matches) goTab("ask"); },
      done: async (points) => {
        if (!SOLD) await switchArea("draw");
        draw.show("edit");
        if (PHONE.matches) goTab("ask");
        if (S.busy) return;                    // a turn is running: the shape goes with the next one
        push({ who: "me", text: fr() ? "Chercher dans la zone dessinée" : "Search the area I drew" });
        if (offer.question) {                  // a question about sales: the same one, about the shape
          redraw();
          send({ action: { type: "draw", points, question: offer.question } });
        } else {
          S.state = offer.state;               // the search of that message; Undo goes back to it without the name
          send({ action: { type: "draw", points } }, { undoTo: { ...offer.state, areas: [] } });
        }
      },
    });
  }

  // Moving the area by hand ends chat results (capture phase: before the page's own handlers run)
  $("radiusInput").addEventListener("change", () => endChatMap(fr() ? "Carte revenue à votre secteur." : "The map is back to your own area. The chat's filters stay in its strip."), true);
  document.querySelectorAll("#areaToggle .area-btn").forEach((b) => b.addEventListener("click", () => endChatMap(fr() ? "Carte revenue à votre secteur." : "The map is back to your own area. The chat's filters stay in its strip."), true));
  $("chatMapExit").addEventListener("click", () => endChatMap(fr() ? "Carte revenue à votre secteur." : "The map is back to your own area. The chat's filters stay in its strip."));

  // "Selected: …" above the box: a pin, a list row or a chart dot picked while the chat is open; "this one" means it
  // Sold map: a single-sale pin picks that home (map.js calls window._onSalePick)
  function pickSale(pt) {
    S.picked = pt;
    const el = $("chatSelected");
    el.hidden = !pt;
    if (pt) el.innerHTML = `${fr() ? "Sélection" : "Selected"}: <b>${esc(pt.address || pt.mls)}</b> <button type="button" aria-label="Clear">×</button>`;
  }
  if (SOLD) window._onSalePick = pickSale;
  const prevSel = window._onSelectionChange;
  window._onSelectionChange = function () {
    if (typeof prevSel === "function") prevSel();
    const pt = typeof focusedPoint === "function" ? focusedPoint() : null;
    const el = $("chatSelected");
    if (!pt) { el.hidden = true; return; }
    el.hidden = false;
    el.innerHTML = `${fr() ? "Sélection" : "Selected"}: <b>${esc(pt.address || pt.mls)}</b> <button type="button" aria-label="Clear">×</button>`;
  };
  $("chatSelected").addEventListener("click", (e) => {
    if (!e.target.closest("button")) return;
    if (SOLD) pickSale(null); else window.clearFocusedListing();
  });

  // ───────── undo, start over ─────────
  function undo() {
    const previous = S.stack.pop();
    if (!previous) return;
    S.state = previous;
    push({ who: "me", text: fr() ? "Annuler" : "Undo" });
    send({ action: { type: "restore" }, undo: true });
  }
  function startOver() {
    const hadShape = window.drawArea && (chatHoldsArea() || S.held);
    S.state = null; S.history = []; S.msgs = []; S.stack = []; S.shown = []; S.chips = []; S.home = null; S.held = null;
    if (hadShape) {
      window.drawArea.set(null);
      if (areaMode === "draw") switchArea("circle");
    }
    endChatMap();
    chatMap.panel = null;
    $("clearFilters").click();   // back to the page's default filters, as the reset of the filter panel does
    renderAll();
    autoGrow();
    save();
    if (spent()) showGate("signin");   // an empty chat with no question left: the prompt alone
  }
  $("chatUndo").addEventListener("click", undo);
  $("chatReset").addEventListener("click", startOver);

  // ───────── events ─────────
  // "160/200" counter: the cap is the textarea's maxlength (app/chat.py MAX_MESSAGE). Hidden until 80%, amber, red when full.
  const counter = $("chatCount");
  function updateCount() {
    if (!counter) return;
    const max = box.maxLength > 0 ? box.maxLength : 200, n = box.value.length;
    counter.textContent = `${n}/${max}`;
    counter.hidden = n < Math.floor(max * 0.8);
    counter.classList.toggle("warn", n < max);
    counter.classList.toggle("full", n >= max);
  }
  // Send is dimmed while the box is empty or a turn is running
  function updateSend() { $("chatSend").disabled = S.busy || !box.value.trim(); }
  // The box grows with what is typed up to its CSS max-height (about 5 lines), then scrolls
  function autoGrow() {
    if (!box.offsetParent) { box.style.height = ""; return; }   // hidden: the CSS height until it shows
    const atEnd = thread.scrollHeight - thread.scrollTop - thread.clientHeight < 8;   // keep the last answer in view
    box.style.height = "auto";
    const max = parseFloat(getComputedStyle(box).maxHeight) || 120;
    box.style.height = `${Math.min(box.scrollHeight, max)}px`;
    box.style.overflowY = box.scrollHeight > max ? "auto" : "hidden";
    if (atEnd) scrollEnd();
  }
  function onBoxChange() { updateCount(); updateSend(); autoGrow(); }
  box.addEventListener("input", onBoxChange);
  window.addEventListener("pageshow", onBoxChange);   // a text the browser restored into the box
  PHONE.addEventListener("change", autoGrow);          // the max height differs between phone and desktop
  updateCount();
  updateSend();
  $("chatForm").addEventListener("submit", (e) => {
    e.preventDefault();
    const t = box.value;
    if (!t.trim() || S.busy) return;   // empty or only spaces: nothing is sent (the server refuses it too); busy: keep the text
    box.value = "";
    onBoxChange();
    sendMessage(t);
  });
  box.addEventListener("keydown", (e) => {
    if (e.key === "Enter" && !e.shiftKey) { e.preventDefault(); $("chatForm").requestSubmit(); }
    if (e.key === "Escape" && S.controller) S.controller.abort();
  });
  document.addEventListener("keydown", (e) => {
    if (e.key === "/" && isOpen() && !about.open && document.activeElement !== box && !/input|textarea|select/i.test(document.activeElement.tagName)) { e.preventDefault(); box.focus(); }
  });
  sugEl.addEventListener("click", (e) => {
    const b = e.target.closest("button[data-i]");
    if (!b) return;
    const s = S.sugs[Number(b.dataset.i)];
    if (!s) return;
    if (s.message) sendMessage(s.message);
    else if (s.action) sendAction(s.action, s.label);
  });
  chipsEl.addEventListener("click", (e) => {
    const b = e.target.closest("button.chip");
    if (!b || S.busy) return;
    const action = { type: "remove", key: b.dataset.key };
    if (b.dataset.index != null) action.index = Number(b.dataset.index);
    push({ who: "sys", text: `${fr() ? "Retiré" : "Removed"}: ${b.textContent.replace("×", "").trim()}` });
    send({ action });
  });
  thread.addEventListener("click", (e) => {
    const aboutLink = e.target.closest("[data-about]");
    if (aboutLink) { openAbout(aboutLink); return; }
    const fbEl = e.target.closest(".fb[data-turn]");
    if (fbEl) { onFeedback(e, fbEl); return; }
    const draw = e.target.closest("[data-draw]");
    if (draw) {
      const m = fbMsg(draw.dataset.draw);
      if (m && !S.busy) drawFor(m.payload.draw_offer);
      return;
    }
    const go = e.target.closest("[data-go]");
    if (go) {
      if (go.dataset.go === "listings") window.setView("listings");
      else { document.body.dataset.chatReturn = "1"; goTab("map"); }
      return;
    }
    const c = e.target.closest(".c-card");
    if (c && !c.classList.contains("big") && !S.busy) sendAction({ type: "focus", mls: c.dataset.mls });
    else if (c) focusHome(c.dataset.mls, null);
  });
  thread.addEventListener("mouseover", (e) => {
    const c = e.target.closest(".c-card");
    if (!c || PHONE.matches) return;
    if (SOLD) { PAGE.emphasise(c.dataset.mls); return; }
    const pt = (currentPoints || []).find((p) => p.mls === c.dataset.mls);
    setEmphasis("is-linked", pt ? [pt] : []);
  });
  thread.addEventListener("mouseleave", () => (SOLD ? PAGE.emphasise(null) : setEmphasis("is-linked", [])));

  // ───────── restore the conversation of this tab ─────────
  load();
  if (window.drawArea && chatHoldsArea()) {
    window.drawArea.set(S.state.drawn_area);
    window.drawArea.show("held");
  }
  renderChips();
  refreshTabs();
  if (document.body.dataset.mtab === "ask") start();
})();
