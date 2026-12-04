/* Favourites on the active map (D53, app/favourites.py): a heart at the top right of the opened listing (the
   highlighted row of the desktop list, the pinned "Selected listing" card on a phone) and the Account link in the
   header. Filled when the home is saved; a click toggles it. Signed out, a click opens a small sign-in prompt.
   active.js calls window._decorateOpened(card, pt) each time it draws the opened card. */
(function favourites() {
  const saved = new Set();
  let signedIn = false;
  const HEART = '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M19 14c1.5-1.5 3-3.2 3-5.5A5.5 5.5 0 0 0 16.5 3c-1.8 0-3 .5-4.5 2-1.5-1.5-2.7-2-4.5-2A5.5 5.5 0 0 0 2 8.5c0 2.3 1.5 4 3 5.5l7 7Z"/></svg>';
  const NEXT = encodeURIComponent("/ottawa_active");

  async function post(path, body) {
    const res = await fetch(path, {
      method: "POST", credentials: "same-origin",
      headers: { "Content-Type": "application/json", "X-Requested-With": "fetch" }, body: JSON.stringify(body),
    });
    let data = {};
    try { data = await res.json(); } catch (e) { /* not JSON */ }
    return { status: res.status, data };
  }

  function paint(btn) {
    const on = saved.has(btn.dataset.mls);
    btn.setAttribute("aria-pressed", String(on));
    const label = on ? "Remove from favourites" : "Save to favourites";
    btn.setAttribute("aria-label", label);
    btn.title = label;
  }
  const paintAll = () => document.querySelectorAll(".fav-heart").forEach(paint);

  // ───────── the small prompt next to the heart: sign in, or a short message ─────────
  function closePrompt() { document.querySelectorAll(".fav-prompt").forEach((el) => el.remove()); }
  function prompt(card, html) {
    closePrompt();
    const box = document.createElement("div");
    box.className = "fav-prompt";
    box.setAttribute("role", "dialog");
    box.setAttribute("aria-label", "Favourites");
    box.innerHTML = `${html}<button type="button" class="fav-prompt-x" aria-label="Close">×</button>`;
    box.addEventListener("click", (e) => {
      e.stopPropagation();                      // not a click on the row (which re-picks the listing)
      if (e.target.closest(".fav-prompt-x")) closePrompt();
    });
    card.appendChild(box);
    const first = box.querySelector("a, button");
    if (first) first.focus({ preventScroll: true });
  }
  function signInPrompt(card) {
    prompt(card, `<p class="fav-prompt-title">Sign in to save homes</p>
      <p class="fav-prompt-text">Saved homes stay on your account page, also after they sell.</p>
      <div class="fav-prompt-actions">
        <a class="fav-prompt-btn" href="/account?next=${NEXT}#signin">Sign in</a>
        <a class="fav-prompt-btn ghost" href="/account?next=${NEXT}#signup">Create account</a>
      </div>`);
  }
  const say = (card, text) => prompt(card, `<p class="fav-prompt-text">${text.replace(/[&<>]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;" }[c]))}</p>`);
  document.addEventListener("keydown", (e) => { if (e.key === "Escape") closePrompt(); });

  async function toggle(btn, card) {
    const mls = btn.dataset.mls;
    if (!signedIn) return signInPrompt(card);
    const adding = !saved.has(mls);
    adding ? saved.add(mls) : saved.delete(mls);   // at once; undone if the server says no
    paintAll();
    btn.disabled = true;
    try {
      const { status, data } = await post(`/account/favourites/${adding ? "add" : "remove"}`, { mls });
      if (status === 401) { signedIn = false; saved.clear(); paintAll(); return signInPrompt(card); }
      if (status !== 200) {
        adding ? saved.delete(mls) : saved.add(mls);
        paintAll();
        return say(card, data.error || "Couldn't save it. Try again.");
      }
      closePrompt();
    } catch (e) {
      adding ? saved.delete(mls) : saved.add(mls);
      paintAll();
      say(card, "Couldn't reach the server. Try again.");
    } finally {
      btn.disabled = false;
    }
  }

  window._decorateOpened = function (card, pt) {
    if (!card || !pt || !pt.mls) return;
    card.querySelectorAll(".fav-heart, .fav-prompt").forEach((el) => el.remove());
    card.classList.add("has-heart");
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "fav-heart";
    btn.dataset.mls = String(pt.mls);
    btn.innerHTML = HEART;
    btn.addEventListener("click", (e) => {
      e.stopPropagation();                      // the row's own click handler would redraw the card
      toggle(btn, card);
    });
    paint(btn);
    // The phone's pinned card has a "Selected listing" row at its top: the heart goes at its right end
    const head = card.querySelector(":scope > .sel-head");
    if (head) head.appendChild(btn); else card.appendChild(btn);
  };

  // Who is signed in, and which homes they saved. Signed out: hearts are empty and open the sign-in prompt.
  fetch("/account/favourites/ids", { credentials: "same-origin" })
    .then((res) => res.json())
    .then((data) => {
      signedIn = !!data.signed_in;
      (data.mls || []).forEach((m) => saved.add(String(m)));
      const link = document.getElementById("accountLink");
      if (link) link.hidden = !signedIn;
      paintAll();
    })
    .catch(() => { /* the map works without favourites */ });
})();
