/* The account entry in the maps' header (D56), on the sold map and the active map. Signed in: "Account", a link to the
   account page. Signed out: "Sign in" and "Create account"; the second opens the popover from templates/_account_join.html,
   which says what an account adds before asking for anything. On a phone both collapse into one round button at the top
   right that opens the same popover. Server: GET /account/me (app/accounts.py). */
(function accountNav() {
  const slot = document.getElementById("acctNav");
  const pop = document.getElementById("acctPop");
  if (!slot) return;
  const USER = '<svg class="ico" aria-hidden="true" viewBox="0 0 24 24"><path d="M19 21v-2a4 4 0 0 0-4-4H9a4 4 0 0 0-4 4v2"/><circle cx="12" cy="7" r="4"/></svg>';
  const next = encodeURIComponent(location.pathname);
  const accountUrl = (view) => `/account?next=${next}#${view}`;
  let opener = null;

  function close(returnFocus) {
    if (!pop || pop.hidden) return;
    pop.hidden = true;
    if (opener) {
      opener.setAttribute("aria-expanded", "false");
      if (returnFocus) opener.focus({ preventScroll: true });
    }
  }
  function open(btn) {
    opener = btn;
    pop.hidden = false;
    btn.setAttribute("aria-expanded", "true");
    pop.querySelector(".acct-pop-btn:not(.ghost)").focus({ preventScroll: true });
  }

  function signedOut() {
    slot.innerHTML = `<button type="button" class="mode-acct mode-join" title="Sign in or create an account" aria-haspopup="dialog" aria-expanded="false" aria-controls="acctPop">`
      + `${USER}<span>Sign in</span></button>`;
    if (!pop) return;
    pop.querySelectorAll("[data-acct-href]").forEach((a) => { a.href = accountUrl(a.dataset.acctHref); });
    const btn = slot.querySelector(".mode-join");
    btn.addEventListener("click", (e) => {
      e.stopPropagation();
      pop.hidden ? open(btn) : close(false);
    });
    pop.querySelector(".acct-pop-x").addEventListener("click", () => close(true));
    pop.addEventListener("click", (e) => e.stopPropagation());
    document.addEventListener("click", () => close(false));
    document.addEventListener("keydown", (e) => { if (e.key === "Escape") close(true); });
  }
  function signedIn() {
    slot.innerHTML = `<a id="accountLink" class="mode-acct mode-account" href="/account#favourites" title="Your saved homes and searches">`
      + `${USER}<span>Account</span></a>`;
  }

  fetch("/account/me", { credentials: "same-origin" })
    .then((res) => res.json())
    .then((me) => (me.signed_in ? signedIn() : signedOut()))
    .catch(() => { /* no account entry; the maps work without it */ });
})();
