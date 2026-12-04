/* The account page (templates/account.html): sign in, sign up with an emailed code, password reset; signed in, the
   Favourites and Settings tabs, with one tab per saved search between them (searches.js, loaded before this file).
   Server: app/accounts.py (D51), app/favourites.py (D53), app/searches.py (D54). Every POST sends X-Requested-With, which the server requires. */
(function accountPage() {
  const $ = (id) => document.getElementById(id);
  const SITE_KEY = document.body.dataset.turnstile || "";
  const NEXT = document.body.dataset.next || "/ottawa_active";
  const widgets = {};
  let me = { signed_in: false };

  async function post(path, body) {
    const res = await fetch(path, {
      method: "POST", credentials: "same-origin",
      headers: { "Content-Type": "application/json", "X-Requested-With": "fetch" },
      body: JSON.stringify(body || {}),
    });
    let data = {};
    try { data = await res.json(); } catch (e) { /* not JSON */ }
    return { status: res.status, data };
  }

  function note(text, kind) {
    const el = $("acctNote");
    el.textContent = text || "";
    el.className = "note" + (kind ? " " + kind : "");
    el.hidden = !text;
  }

  // ───────── Turnstile (only when the server has a site key) ─────────
  function renderWidget(id) {
    if (!SITE_KEY || widgets[id] !== undefined) return;
    if (!window.turnstile) { setTimeout(() => renderWidget(id), 300); return; }
    widgets[id] = window.turnstile.render("#" + id, { sitekey: SITE_KEY });
  }
  function token(id) {
    if (!SITE_KEY) return "";
    return window.turnstile && widgets[id] !== undefined ? window.turnstile.getResponse(widgets[id]) || "" : "";
  }
  function resetWidget(id) {
    if (SITE_KEY && window.turnstile && widgets[id] !== undefined) window.turnstile.reset(widgets[id]);
  }

  // ───────── views (the URL hash picks one) ─────────
  // Signed out: signin | signup | reset. Signed in: the account view with one of its tabs.
  const TABS = ["favourites", "settings"];
  function show(view) {
    const signedIn = !!me.signed_in;
    if (!signedIn && !["signin", "signup", "reset"].includes(view)) view = "signin";
    ["signin", "signup", "reset"].forEach((v) => { $("view-" + v).hidden = signedIn || v !== view; });
    $("view-account").hidden = !signedIn;
    const pitch = !signedIn && view !== "reset";      // what an account adds, beside sign-in and sign-up (D56)
    $("acctPitch").hidden = !pitch;
    document.querySelector("main.acct").classList.toggle("with-pitch", pitch);
    document.querySelector("main.acct").classList.toggle("wide", signedIn);
    document.body.classList.toggle("has-tabs", signedIn);
    if (view === "signup") renderWidget("tsSignup");
    if (view === "reset") renderWidget("tsReset");
    if (signedIn) showTab(view);
  }
  function showTab(view) {
    const isSearch = searches.owns(view);
    const tab = isSearch ? view : TABS.includes(view) ? view : "favourites";
    searches.show(isSearch ? view : null);
    $("whoName").textContent = me.username || "";
    TABS.forEach((t) => {
      $("panel-" + t).hidden = t !== tab;
      const link = $("tab-" + t);
      link.setAttribute("aria-selected", String(t === tab));
      link.classList.toggle("on", t === tab);
    });
    if (tab === "settings") {
      $("userSettings").hidden = !!me.admin;
      $("adminNote").hidden = !me.admin;
    }
    if (tab === "favourites") loadFavourites();
  }
  window.addEventListener("hashchange", () => { note(""); show(location.hash.slice(1)); });

  async function refresh() {
    try {
      const res = await fetch("/account/me", { credentials: "same-origin" });
      me = await res.json();
    } catch (e) { me = { signed_in: false }; }
    if (!me.signed_in && me.signup_available === false && ["signup", "reset"].includes(location.hash.slice(1))) {
      note("Sign-up and password reset are not available right now.", "error");
    }
    show(location.hash.slice(1));
  }

  // A form handler that disables its button while waiting and shows the server's error.
  function onSubmit(form, handler) {
    form.addEventListener("submit", async (e) => {
      e.preventDefault();
      const btn = form.querySelector('button[type="submit"]');
      btn.disabled = true;
      note("");
      try { await handler(); } catch (err) { note("Couldn't reach the server. Try again.", "error"); }
      finally { btn.disabled = false; }
    });
  }
  const done = () => { location.href = NEXT; };

  // ───────── sign in ─────────
  onSubmit($("signinForm"), async () => {
    const { status, data } = await post("/account/login", { login: $("siLogin").value, password: $("siPassword").value });
    $("siPassword").value = "";
    if (status === 200) return done();
    note(data.error || "Couldn't sign in.", "error");
  });

  // ───────── sign up: details (step 1), then the emailed code (step 2) ─────────
  let signupEmail = "";
  function signupStep(two) {
    $("signupForm").hidden = two;
    $("verifyForm").hidden = !two;
    $("suStep").textContent = two ? "Step 2 of 2" : "Step 1 of 2";
    $("suTitle").textContent = two ? "Check your email" : "Create your free account";
  }
  onSubmit($("signupForm"), async () => {
    signupEmail = $("suEmail").value.trim();
    const { status, data } = await post("/account/signup", {
      email: signupEmail, username: $("suUsername").value.trim(), password: $("suPassword").value,
      turnstile_token: token("tsSignup"),
    });
    resetWidget("tsSignup");
    if (status !== 200) return note(data.error || "Couldn't sign up.", "error");
    $("suPassword").value = "";
    signupStep(true);
    $("verifyEmail").textContent = signupEmail;
    $("vCode").focus();            // the card says where the code went; no note repeating it
  });
  onSubmit($("verifyForm"), async () => {
    const { status, data } = await post("/account/signup/verify", { email: signupEmail, code: $("vCode").value.trim() });
    if (status === 200) return done();
    note(data.error || "Couldn't check the code.", "error");
  });
  $("resendSignup").addEventListener("click", async () => {
    const btn = $("resendSignup");
    btn.disabled = true;
    try {
      const { data } = await post("/account/signup/resend", { email: signupEmail });
      note(data.message || data.error, data.ok ? "ok" : "error");
    } catch (e) { note("Couldn't reach the server. Try again.", "error"); }
    finally { setTimeout(() => { btn.disabled = false; }, 2000); }
  });

  $("changeEmail").addEventListener("click", () => {
    note("");
    $("vCode").value = "";
    signupStep(false);
    $("suEmail").focus();
  });

  // ───────── password reset ─────────
  let resetEmail = "";
  onSubmit($("resetForm"), async () => {
    resetEmail = $("rEmail").value.trim();
    const { status, data } = await post("/account/reset/request", { email: resetEmail, turnstile_token: token("tsReset") });
    resetWidget("tsReset");
    if (status !== 200) return note(data.error || "Couldn't send a code.", "error");
    $("resetForm").hidden = true;
    $("resetConfirmForm").hidden = false;
    $("resetEmail").textContent = resetEmail;
    $("rCode").focus();
  });
  onSubmit($("resetConfirmForm"), async () => {
    const { status, data } = await post("/account/reset/confirm", {
      email: resetEmail, code: $("rCode").value.trim(), password: $("rPassword").value,
    });
    if (status === 200) { $("rPassword").value = ""; return done(); }
    note(data.error || "Couldn't reset the password.", "error");
  });

  // ───────── favourites (app/favourites.py) ─────────
  const esc = (v) => String(v ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
  const money = (n) => (n == null ? "–" : `$${Math.round(n).toLocaleString("en-CA")}`);
  const https = (u) => (typeof u === "string" && u.startsWith("https://") ? u : "");
  function day(iso) {
    if (!iso) return "";
    const d = new Date(`${iso.slice(0, 10)}T12:00:00`);
    return isNaN(d) ? "" : d.toLocaleDateString("en-CA", { year: "numeric", month: "short", day: "numeric" });
  }
  function statusHtml(f) {
    if (f.status === "active") {
      const moved = f.change ? `<span class="fav-change ${f.change < 0 ? "down" : "up"}">${f.change < 0 ? "▼" : "▲"} ${money(Math.abs(f.change))} since you saved it</span>` : "";
      return `<span class="badge active">Active</span><strong class="fav-price">${money(f.price)}</strong>${moved}`;
    }
    if (f.status === "sold") {
      const when = day(f.sold_date);
      return `<span class="badge sold">Sold</span><strong class="fav-price">${money(f.sold_price)}</strong>`
        + `<span class="fav-sub">Sold${when ? ` ${esc(when)}` : ""} · asking ${money(f.saved_price)} when you saved it</span>`;
    }
    return `<span class="badge off">Off market</span><strong class="fav-price">${money(f.saved_price)}</strong>`
      + `<span class="fav-sub">Asking price when you saved it</span>`;
  }
  function cardHtml(f) {
    const photo = https(f.photo), url = https(f.url);
    const facts = [f.beds != null ? `${f.beds} bd` : "", f.baths != null ? `${f.baths} ba` : "", f.ptype || ""].filter(Boolean).join(" · ");
    return `<article class="fav-card is-${esc(f.status)}" data-mls="${esc(f.mls)}">
      <div class="fav-photo">${photo ? `<img src="${esc(photo)}" alt="" loading="lazy" referrerpolicy="no-referrer" onerror="this.remove()">` : ""}</div>
      <div class="fav-body">
        <div class="fav-status">${statusHtml(f)}</div>
        <p class="fav-addr">${esc(f.address || "Address not shown")}</p>
        <p class="fav-facts">${esc(facts)}${f.neighbourhood ? ` · ${esc(f.neighbourhood)}` : ""}</p>
        <div class="fav-actions">
          ${url ? `<a href="${esc(url)}" target="_blank" rel="noopener">View listing</a>` : ""}
          <button type="button" class="ghost small" data-remove="${esc(f.mls)}">Remove</button>
        </div>
      </div>
    </article>`;
  }
  let favLoad = 0;
  async function loadFavourites() {
    const mine = ++favLoad;
    $("favLoading").hidden = !!$("favList").children.length;
    try {
      const res = await fetch("/account/favourites", { credentials: "same-origin" });
      const data = await res.json();
      if (mine !== favLoad) return;
      if (res.status === 401) { me = { signed_in: false }; show("signin"); return; }
      const list = data.favourites || [];
      $("favList").innerHTML = list.map(cardHtml).join("");
      $("favEmpty").hidden = list.length > 0;
      $("favCount").textContent = list.length ? String(list.length) : "";
    } catch (e) {
      note("Couldn't load your favourites. Try again.", "error");
    } finally {
      if (mine === favLoad) $("favLoading").hidden = true;
    }
  }
  $("favList").addEventListener("click", async (e) => {
    const btn = e.target.closest("[data-remove]");
    if (!btn) return;
    btn.disabled = true;
    try {
      const { status, data } = await post("/account/favourites/remove", { mls: btn.dataset.remove });
      if (status !== 200) { btn.disabled = false; return note(data.error || "Couldn't remove it.", "error"); }
      btn.closest(".fav-card").remove();
      $("favEmpty").hidden = $("favList").children.length > 0;
      $("favCount").textContent = data.count ? String(data.count) : "";
    } catch (err) { btn.disabled = false; note("Couldn't reach the server. Try again.", "error"); }
  });

  // ───────── saved searches (searches.js) ─────────
  const searches = window.accountSearches({
    post, note, esc, money, https, day, onSubmit,
    signedOut() { me = { signed_in: false }; show("signin"); },
  });

  // ───────── settings ─────────
  $("logoutBtn").addEventListener("click", async () => {
    try { await post("/account/logout"); } catch (e) { /* the cookie expires anyway */ }
    searches.forget();
    me = { signed_in: false };
    history.replaceState(null, "", "#signin");   // no hashchange: it would clear the note
    show("signin");
  });
  onSubmit($("passwordForm"), async () => {
    const { status, data } = await post("/account/password", { current: $("pCurrent").value, password: $("pNew").value });
    if (status !== 200) return note(data.error || "Couldn't change the password.", "error");
    $("pCurrent").value = $("pNew").value = "";
    note("Your password is changed. Other browsers are signed out.", "ok");
  });
  onSubmit($("deleteForm"), async () => {
    if (!$("dConfirm").checked) return note("Tick the box to confirm.", "error");
    const { status, data } = await post("/account/delete", { password: $("dPassword").value });
    $("dPassword").value = "";
    if (status !== 200) return note(data.error || "Couldn't delete the account.", "error");
    searches.forget();
    me = { signed_in: false };
    history.replaceState(null, "", "#signup");
    show("signup");
    note("Your account and everything stored with it are deleted.", "ok");
  });

  // ───────── Show / Hide on every password field ─────────
  document.querySelectorAll('input[type="password"]').forEach((input) => {
    const wrap = document.createElement("span");
    wrap.className = "pw";
    input.replaceWith(wrap);
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "pw-toggle";
    btn.textContent = "Show";
    btn.setAttribute("aria-controls", input.id);
    btn.setAttribute("aria-pressed", "false");
    btn.setAttribute("aria-label", "Show password");
    wrap.append(input, btn);
    btn.addEventListener("click", () => {
      const show = input.type === "password";
      input.type = show ? "text" : "password";
      btn.textContent = show ? "Hide" : "Show";
      btn.setAttribute("aria-pressed", String(show));
      btn.setAttribute("aria-label", show ? "Hide password" : "Show password");
    });
    input.form && input.form.addEventListener("submit", () => {   // never leave a password showing after a submit
      input.type = "password"; btn.textContent = "Show"; btn.setAttribute("aria-pressed", "false"); btn.setAttribute("aria-label", "Show password");
    });
  });

  $("backLink").href = NEXT;
  refresh();
})();
