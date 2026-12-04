/* The account entry in the maps' header (D56), on the sold map and the active map. The page itself carries "Sign in"
   (templates/ottawa_map.html, ottawa_active.html), so the entry is there for every visitor even when the check below is
   slow or fails. It opens the popover from templates/_account_join.html, which says what an account adds before asking
   for anything. Signed in, this swaps it for "Account", a link to the account page. On a phone the entry is one round
   button at the top right (accountnav.css). Server: GET /account/me (app/accounts.py). */
(function accountNav() {
  const slot = document.getElementById("acctNav");
  const pop = document.getElementById("acctPop");
  const btn = slot && slot.querySelector(".mode-join");
  if (!slot || !btn || !pop) return;
  const USER = '<svg class="ico" aria-hidden="true" viewBox="0 0 24 24"><path d="M19 21v-2a4 4 0 0 0-4-4H9a4 4 0 0 0-4 4v2"/><circle cx="12" cy="7" r="4"/></svg>';
  const next = encodeURIComponent(location.pathname);
  pop.querySelectorAll("[data-acct-href]").forEach((a) => { a.href = `/account?next=${next}#${a.dataset.acctHref}`; });

  function close(returnFocus) {
    if (pop.hidden) return;
    pop.hidden = true;
    btn.setAttribute("aria-expanded", "false");
    if (returnFocus && btn.isConnected) btn.focus({ preventScroll: true });
  }
  function open() {
    pop.hidden = false;
    btn.setAttribute("aria-expanded", "true");
    pop.querySelector(".acct-pop-btn:not(.ghost)").focus({ preventScroll: true });
  }

  btn.addEventListener("click", (e) => {
    e.stopPropagation();
    pop.hidden ? open() : close(false);
  });
  pop.querySelector(".acct-pop-x").addEventListener("click", () => close(true));
  pop.addEventListener("click", (e) => e.stopPropagation());
  document.addEventListener("click", () => close(false));
  document.addEventListener("keydown", (e) => { if (e.key === "Escape") close(true); });

  fetch("/account/me", { credentials: "same-origin" })
    .then((res) => res.json())
    .then((me) => {
      if (!me.signed_in) return;
      close(false);
      slot.innerHTML = `<a id="accountLink" class="mode-acct mode-account" href="/account#favourites" title="Your saved homes and searches">`
        + `${USER}<span>Account</span></a>`;
    })
    .catch(() => { /* keep "Sign in": the account page says if accounts are unavailable */ });
})();
