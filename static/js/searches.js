/* The saved-search tabs of /account (D54, app/searches.py): one tab per search (#search-<id>) listing every home that
   matches today, and #new-search to describe one in words (read once, shown, then saved).
   account.js calls window.accountSearches(page) with its helpers and then show(view) on every tab change. */
window.accountSearches = function accountSearches(page) {
  const { post, note, esc, money, https, day, onSubmit } = page;
  const $ = (id) => document.getElementById(id);
  const PAGE_SIZE = 24;
  const TYPES = ["Condo", "Townhome", "Single-family", "Multi-family"];
  const SEARCH_ICON = '<svg class="ico" viewBox="0 0 24 24" aria-hidden="true"><circle cx="11" cy="11" r="8"/><path d="m21 21-4.3-4.3"/></svg>';
  const PLUS_ICON = '<svg class="ico" viewBox="0 0 24 24" aria-hidden="true"><path d="M12 5v14M5 12h14"/></svg>';

  let list = null;            // {searches, can_add} once loaded
  let view = null;            // the hash this module is showing, or null
  let current = null;         // the opened search, with its homes
  let shown = 0;
  let sequence = 0;
  let editToken = null;       // the preview token of a changed prompt, in the edit form
  let newToken = null;        // the same, in the new-search form

  const owns = (hash) => hash === "new-search" || /^search-[a-z0-9]{24}$/.test(hash);

  async function get(path) {
    const res = await fetch(path, { credentials: "same-origin" });
    let data = {};
    try { data = await res.json(); } catch (e) { /* not JSON */ }
    return { status: res.status, data };
  }

  // ───────── tabs ─────────
  function tab(hash, icon, label, count) {
    const on = view === hash;
    return `<a role="tab" id="tab-${hash}" href="#${hash}" aria-selected="${on}" class="${on ? "on" : ""}">${icon}`
      + ` <span class="name">${esc(label)}</span>${count ? ` <span class="count new" aria-label="${count} new">${count}</span>` : ""}</a>`;
  }
  function renderTabs() {
    const searches = list ? list.searches : [];
    $("searchTabs").innerHTML = searches.map((s) => tab(`search-${s.id}`, SEARCH_ICON, s.name, s.new)).join("")
      + (list && list.can_add ? tab("new-search", PLUS_ICON, "New search", 0) : "");
  }
  async function loadList() {
    const { status, data } = await get("/account/searches");
    if (status === 401) return page.signedOut();
    if (status !== 200) throw new Error("list");
    list = data;
    renderTabs();
  }

  async function show(hash) {
    view = hash;
    const mine = ++sequence;
    $("panel-search").hidden = !hash || hash === "new-search";
    $("panel-new-search").hidden = hash !== "new-search";
    renderTabs();
    try {
      if (!list || hash) await loadList();
      if (mine !== sequence || !hash || !list) return;
      if (hash === "new-search") {
        if (!list.can_add) location.hash = "favourites";
        return;
      }
      await open(hash.slice("search-".length), mine);
    } catch (e) {
      if (hash) note("Couldn't load your saved searches. Try again.", "error");
    }
  }

  // ───────── one search ─────────
  async function open(id, mine) {
    if (!current || current.id !== id) { $("srView").hidden = true; $("srLoading").hidden = false; }
    closeEdit();
    const { status, data } = await get(`/account/searches/${id}`);
    if (mine !== sequence) return;
    $("srLoading").hidden = true;
    if (status === 401) return page.signedOut();
    if (status === 404) { location.hash = "favourites"; return; }
    if (status !== 200) return note(data.error || "Couldn't load that search.", "error");
    render(data);
  }

  function homeHtml(h) {
    const photo = https(h.photo), url = https(h.url);
    const facts = [h.beds != null ? `${h.beds} bd` : "", h.baths != null ? `${h.baths} ba` : "", h.ptype || ""].filter(Boolean).join(" · ");
    const dom = h.dom == null ? "" : `${h.dom} day${h.dom === 1 ? "" : "s"} on market`;
    return `<article class="fav-card is-active" data-mls="${esc(h.mls)}">
      <div class="fav-photo">${photo ? `<img src="${esc(photo)}" alt="" loading="lazy" referrerpolicy="no-referrer" onerror="this.remove()">` : ""}</div>
      <div class="fav-body">
        <div class="fav-status">${h.new ? '<span class="badge new">New</span>' : ""}<strong class="fav-price">${money(h.price)}</strong></div>
        <p class="fav-addr">${esc(h.address || "Address not shown")}</p>
        <p class="fav-facts">${esc(facts)}${h.neighbourhood ? ` · ${esc(h.neighbourhood)}` : ""}</p>
        ${dom ? `<p class="fav-facts">${dom}</p>` : ""}
        ${h.quote ? `<blockquote class="sr-quote">“${esc(h.quote)}”</blockquote>` : ""}
        ${h.reason ? `<p class="sr-reason">${esc(h.reason)}</p>` : ""}
        <div class="fav-actions">${url ? `<a href="${esc(url)}" target="_blank" rel="noopener">View listing</a>` : ""}</div>
      </div>
    </article>`;
  }
  function showMore() {
    const next = current.homes.slice(shown, shown + PAGE_SIZE);
    $("srList").insertAdjacentHTML("beforeend", next.map(homeHtml).join(""));
    shown += next.length;
    $("srMore").hidden = shown >= current.homes.length;
    $("srMore").textContent = `Show more (${current.homes.length - shown} left)`;
  }
  const chipsHtml = (chips) => chips.map((c) => `<li>${esc(c)}</li>`).join("");

  function render(s) {
    current = s;
    $("srView").hidden = false;
    $("srName").textContent = s.name;
    $("srPrompt").hidden = !s.prompt;
    $("srPrompt").textContent = s.prompt ? `You searched: “${s.prompt}”` : "";
    $("srChips").innerHTML = chipsHtml(s.chips);
    const count = s.homes.length, fresh = s.homes.filter((h) => h.new).length;
    $("srStatus").textContent = s.as_of
      ? `${count} home${count === 1 ? "" : "s"} for sale match${count === 1 ? "es" : ""}${fresh ? `, ${fresh} new` : ""} · listings as of ${day(s.as_of)}`
      : "Not run yet. The daily run will fill it in.";
    $("srPending").hidden = !s.pending;
    $("srPending").textContent = s.pending
      ? `Still checking ${s.pending.toLocaleString("en-CA")} of ${s.candidates.toLocaleString("en-CA")} homes against your wishes. The daily run checks more each morning, so this list will grow.`
      : "";
    $("srTip").hidden = !s.tip;
    $("srTip").textContent = s.tip || "";
    $("srEmpty").hidden = count > 0 || !s.as_of;
    $("srEmpty").textContent = s.pending ? "No match among the homes checked so far." : "No home for sale matches right now.";
    $("srList").innerHTML = "";
    $("srList").classList.add("sr-list-gap");
    shown = 0;
    showMore();
  }
  $("srMore").addEventListener("click", showMore);

  // ───────── delete ─────────
  $("srDelete").addEventListener("click", () => { $("srConfirm").hidden = false; $("srDeleteNo").focus(); });
  $("srDeleteNo").addEventListener("click", () => { $("srConfirm").hidden = true; });
  $("srDeleteYes").addEventListener("click", async () => {
    $("srDeleteYes").disabled = true;
    try {
      const { status, data } = await post(`/account/searches/${current.id}/delete`);
      if (status !== 200) return note(data.error || "Couldn't delete it.", "error");
      current = null;
      await loadList();
      history.replaceState(null, "", "#favourites");
      window.dispatchEvent(new HashChangeEvent("hashchange"));
      note("The saved search is deleted.", "ok");
    } catch (e) { note("Couldn't reach the server. Try again.", "error"); }
    finally { $("srDeleteYes").disabled = false; }
  });

  // ───────── what was understood from a text ─────────
  function previewHtml(p) {
    const now = p.first_run;
    const later = p.matched - now;
    let cost = "";
    if (now) {
      cost = later > 0
        ? `Saving checks the best ${now} of ${p.matched.toLocaleString("en-CA")} homes against your wishes now; the daily run checks the rest.`
        : `Saving checks ${now === 1 ? "that home" : `all ${now} homes`} against your wishes now.`;
      cost += " It can take half a minute and uses a little of your chat allowance.";
    }
    return `<p><strong>This is what we understood:</strong></p>
      <ul class="sr-chips">${chipsHtml(p.chips)}</ul>
      ${p.wishes.length ? `<p>Wishes checked in each listing's text: ${esc(p.wishes.join("; "))}.</p>` : ""}
      ${p.notes.map((n) => `<p>${esc(n)}</p>`).join("")}
      <p>${p.matched.toLocaleString("en-CA")} home${p.matched === 1 ? "" : "s"} for sale pass${p.matched === 1 ? "es" : ""} the filters today. ${esc(cost)}</p>`;
  }
  async function check(prompt, id) {
    const { status, data } = await post("/account/searches/preview", id ? { prompt, id } : { prompt });
    if (status === 401) { page.signedOut(); return null; }
    if (status !== 200) { note(data.error || "Couldn't read that search.", "error"); return null; }
    return data;
  }
  async function saved(data) {
    current = null;
    await loadList();
    const hash = `search-${data.search.id}`;
    if (location.hash === `#${hash}`) await show(hash);
    else location.hash = hash;
    // after the hash change (which clears the note)
    setTimeout(() => note(data.note || "Saved.", data.note ? "" : "ok"), 50);
  }

  // ───────── new text search ─────────
  function resetNew() {
    newToken = null;
    $("nsPreview").hidden = true;
    $("nsSubmit").textContent = "Check my search";
  }
  $("nsPrompt").addEventListener("input", resetNew);
  onSubmit($("newSearchForm"), async () => {
    const name = $("nsName").value.trim(), prompt = $("nsPrompt").value.trim();
    if (!name) return note("Give the search a name.", "error");
    if (!prompt) return note("Describe the home you're looking for.", "error");
    if (!newToken) {
      $("nsSubmit").textContent = "Reading…";
      let preview = null;
      try { preview = await check(prompt); } finally { if (!preview) resetNew(); }
      if (!preview) return;
      newToken = preview.token;
      $("nsPreview").innerHTML = previewHtml(preview);
      $("nsPreview").hidden = false;
      $("nsSubmit").textContent = "Save this search";
      return;
    }
    $("nsSubmit").textContent = "Saving…";
    const { status, data } = await post("/account/searches/create", { name, token: newToken });
    if (status !== 200) { resetNew(); return note(data.error || "Couldn't save the search.", "error"); }
    $("newSearchForm").reset();
    resetNew();
    await saved(data);
  });

  // ───────── edit ─────────
  const checks = (id, name, options, selected, type = "checkbox") => {
    $(id).innerHTML = options.map(([value, label]) =>
      `<label><input type="${type}" name="${name}" value="${esc(value)}"${selected.includes(value) ? " checked" : ""}> ${esc(label)}</label>`).join("");
  };
  const checked = (id) => [...$(id).querySelectorAll("input:checked")].map((el) => el.value);

  function closeEdit() {
    $("srEditForm").hidden = true;
    $("srConfirm").hidden = true;
    editToken = null;
  }
  $("srEdit").addEventListener("click", () => {
    const s = current, isPrompt = s.kind === "prompt";
    closeEdit();
    $("seName").value = s.name;
    $("sePromptFields").hidden = !isPrompt;
    $("seFilterFields").hidden = isPrompt;
    $("sePreview").hidden = true;
    $("seSubmit").textContent = "Save changes";
    if (isPrompt) {
      $("sePrompt").value = s.prompt || "";
    } else {
      const f = s.filters || {};
      $("seMinPrice").value = f.min_price ?? "";
      $("seMaxPrice").value = f.max_price ?? "";
      $("seMinDom").value = f.min_dom ?? "";
      $("seMaxDom").value = f.max_dom ?? "";
      checks("seBeds", "bed", [1, 2, 3, 4, 5].map((n) => [String(n), n === 5 ? "5+" : String(n)]), (f.beds || []).map(String));
      checks("seTypes", "type", TYPES.map((t) => [t, t]), f.ptypes || []);
      checks("seChanges", "change", [["down", "Price cut"], ["up", "Price increase"]], f.changes || []);
      const areaLabel = s.chips[0];       // the area is always the first chip of a filter search
      checks("seArea", "area", s.area.type === "all" ? [["keep", "All of Ottawa"]]
        : [["keep", `Keep: ${areaLabel}`], ["all", "All of Ottawa"]], ["keep"], "radio");
    }
    $("srEditForm").hidden = false;
    $("seName").focus();
  });
  $("seCancel").addEventListener("click", closeEdit);
  $("sePrompt").addEventListener("input", () => {
    editToken = null;
    $("sePreview").hidden = true;
    $("seSubmit").textContent = "Save changes";
  });
  function editedFilters() {
    const filters = {};
    [["min_price", "seMinPrice"], ["max_price", "seMaxPrice"], ["min_dom", "seMinDom"], ["max_dom", "seMaxDom"]]
      .forEach(([key, id]) => { const v = $(id).value.trim(); if (v !== "") filters[key] = Math.round(Number(v)); });
    const beds = checked("seBeds").map(Number), types = checked("seTypes"), changes = checked("seChanges");
    if (beds.length) filters.beds = beds;
    if (types.length) filters.ptypes = types;
    if (changes.length) filters.changes = changes;
    return filters;
  }
  onSubmit($("srEditForm"), async () => {
    const id = current.id, name = $("seName").value.trim();
    if (!name) return note("Give the search a name.", "error");
    const body = { name };
    if (current.kind === "prompt") {
      const prompt = $("sePrompt").value.trim();
      if (prompt !== (current.prompt || "")) {
        if (!editToken) {                          // a changed text is read and shown before it is saved
          $("seSubmit").textContent = "Reading…";
          let preview = null;
          try { preview = await check(prompt, id); } finally { if (!preview) $("seSubmit").textContent = "Save changes"; }
          if (!preview) return;
          editToken = preview.token;
          $("sePreview").innerHTML = previewHtml(preview);
          $("sePreview").hidden = false;
          $("seSubmit").textContent = "Save this search";
          return;
        }
        body.token = editToken;
      }
    } else {
      body.filters = editedFilters();
      if (checked("seArea")[0] === "all") body.area = { type: "all" };
    }
    const { status, data } = await post(`/account/searches/${id}/update`, body);
    if (status !== 200) { editToken = null; return note(data.error || "Couldn't save the changes.", "error"); }
    closeEdit();
    await saved(data);
  });

  return {
    owns,
    show,
    forget() { list = null; current = null; view = null; renderTabs(); $("newSearchForm").reset(); resetNew(); },
  };
};
