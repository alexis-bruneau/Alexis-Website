/* The account page (templates/account.html): sign in, sign up with an emailed code, password reset, settings.
   Server: app/accounts.py (D51). Every POST sends X-Requested-With, which the server requires. */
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
  function show(view) {
    if (me.signed_in) view = "settings";
    else if (!["signin", "signup", "reset"].includes(view)) view = "signin";
    ["signin", "signup", "reset", "settings"].forEach((v) => { $("view-" + v).hidden = v !== view; });
    if (view === "signup") renderWidget("tsSignup");
    if (view === "reset") renderWidget("tsReset");
    if (view === "settings") {
      $("whoName").textContent = me.username || "";
      $("userSettings").hidden = !!me.admin;
      $("adminNote").hidden = !me.admin;
    }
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

  // ───────── sign up ─────────
  let signupEmail = "";
  onSubmit($("signupForm"), async () => {
    signupEmail = $("suEmail").value.trim();
    const { status, data } = await post("/account/signup", {
      email: signupEmail, username: $("suUsername").value.trim(), password: $("suPassword").value,
      turnstile_token: token("tsSignup"),
    });
    resetWidget("tsSignup");
    if (status !== 200) return note(data.error || "Couldn't sign up.", "error");
    $("suPassword").value = "";
    $("signupForm").hidden = true;
    $("verifyForm").hidden = false;
    $("verifyEmail").textContent = signupEmail;
    $("vCode").focus();
    note(data.message, "ok");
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

  // ───────── settings ─────────
  $("logoutBtn").addEventListener("click", async () => {
    try { await post("/account/logout"); } catch (e) { /* the cookie expires anyway */ }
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
    me = { signed_in: false };
    history.replaceState(null, "", "#signup");
    show("signup");
    note("Your account and everything stored with it are deleted.", "ok");
  });

  refresh();
})();
