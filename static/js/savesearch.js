/* "Save this search" at the end of the active map's filter panel (D54, app/searches.py): saves the map's area (circle,
   neighbourhood, drawn shape or all of Ottawa) and its filters under a name. Signed out, it asks to sign in. Reads active.js's
   currentFilters(), areaMode, selectedNeighbourhood and circle; its tab is on /account (searches.js). */
(function saveSearch() {
  const box = document.getElementById("saveSearch");
  if (!box) return;
  const button = document.getElementById("saveSearchBtn");
  const panel = document.getElementById("saveSearchBody");
  const NEXT = encodeURIComponent("/ottawa_active");
  const esc = (v) => String(v ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));

  function close() { panel.hidden = true; panel.innerHTML = ""; button.setAttribute("aria-expanded", "false"); }
  function open(html) {
    panel.innerHTML = html;
    panel.hidden = false;
    button.setAttribute("aria-expanded", "true");
    panel.scrollIntoView({ block: "center" });          // on a phone the page's fixed footer covers the bottom
  }
  const say = (html) => open(`<p class="save-text" role="status">${html}</p>`);

  /** The area as the server takes it, with the words for it. */
  function area() {
    if (areaMode === "neighbourhood") {
      return selectedNeighbourhood
        ? { value: { type: "neighbourhood", id: selectedNeighbourhood.id }, words: selectedNeighbourhood.name }
        : { value: { type: "all" }, words: "All of Ottawa (no neighbourhood is picked)" };
    }
    if (areaMode === "draw") return { value: { type: "polygon", points: window.drawArea.points() }, words: "Your drawn area" };
    const center = circle.getLatLng(), km = circle.getRadius() / 1000;
    return { value: { type: "circle", center: [center.lat, center.lng], radius_km: km }, words: `Within ${Number(km.toFixed(2))} km of the circle's centre` };
  }
  function filters() {
    const out = currentFilters();
    if (selectedChanges.length) out.changes = selectedChanges.slice();
    return out;
  }

  function form() {
    open(`<form id="saveSearchForm" novalidate>
        <label for="saveSearchName">Name</label>
        <input id="saveSearchName" type="text" maxlength="40" required autocomplete="off" />
        <p class="save-text">Saves these filters and the area: <strong>${esc(area().words)}</strong>.</p>
        <p class="save-error" id="saveSearchError" role="alert" hidden></p>
        <button type="submit" class="save-go">Save</button>
      </form>`);
    const input = document.getElementById("saveSearchName");
    input.focus({ preventScroll: true });
    document.getElementById("saveSearchForm").addEventListener("submit", submit);
  }

  async function submit(e) {
    e.preventDefault();
    const error = document.getElementById("saveSearchError");
    const fail = (text) => { error.textContent = text; error.hidden = false; };
    const name = document.getElementById("saveSearchName").value.trim();
    if (!name) return fail("Give the search a name.");
    const go = e.target.querySelector(".save-go");
    go.disabled = true;
    try {
      const res = await fetch("/account/searches/create", {
        method: "POST", credentials: "same-origin",
        headers: { "Content-Type": "application/json", "X-Requested-With": "fetch" },
        body: JSON.stringify({ name, filters: filters(), area: area().value }),
      });
      let data = {};
      try { data = await res.json(); } catch (err) { /* not JSON */ }
      if (res.status === 401) return signIn();
      if (res.status !== 200) return fail(data.error || "Couldn't save the search.");
      const s = data.search;
      say(`Saved. ${s.homes.length} home${s.homes.length === 1 ? "" : "s"} match today. <a href="/account#search-${esc(s.id)}">Open it on your account</a>`
        + (data.note ? ` <br>${esc(data.note)}` : ""));
    } catch (err) {
      fail("Couldn't reach the server. Try again.");
    } finally {
      go.disabled = false;
    }
  }

  function signIn() {
    open(`<p class="save-text">Sign in to save searches. New matches show up on your account page.</p>
      <p class="save-links"><a href="/account?next=${NEXT}#signin">Sign in</a><a href="/account?next=${NEXT}#signup">Create account</a></p>`);
  }

  button.addEventListener("click", async (e) => {
    e.preventDefault();
    if (!panel.hidden) return close();
    // While the listing chat owns the map, the filters on screen are not the map's area
    if (window.chatMap && window.chatMap.isActive()) {
      return say("The map is showing the chat's results. Choose “Back to my area” first, then save the filters.");
    }
    button.disabled = true;
    try {
      const res = await fetch("/account/searches", { credentials: "same-origin" });
      if (res.status === 401) return signIn();
      if (!res.ok) return say("Couldn't check your saved searches. Try again.");
      const data = await res.json();
      if (!data.can_add) {
        return say(`You can keep ${Number(data.max)} saved searches. <a href="/account#search-${esc(data.searches[0].id)}">Delete one</a> to save another.`);
      }
      form();
    } catch (err) {
      say("Couldn't reach the server. Try again.");
    } finally {
      button.disabled = false;
    }
  });
})();
