# Accounts: setup runbook (phase 1)

What the accounts need before the PR that adds them (D51, [ACCOUNTS_PLAN.md](ACCOUNTS_PLAN.md) phase 1) is merged to
master. **Do steps 1-6 before the merge**: the deploy that follows the merge starts the new code, and without these
values sign-up answers "Sign-up is not available right now" (503), so nobody can use either chat, on the active map or
the sold map (the old chat password stops working with this change; both chats need sign-in, D51).

Code: [app/accounts.py](../app/accounts.py). Tests: `python -m pytest tests/test_accounts.py`.

## Rules for every step

- **A secret is typed or pasted only into the Azure portal, the Cloudflare dashboard, or the `read -rs` prompts below.**
  Never into a file in the repo, a workflow, an issue, a chat, or a command line where it would land in the shell
  history. Before you send a screenshot, hide every key, connection string, hash and the Turnstile secret.
- The app never logs a secret, a code, a password or an email address: errors are logged as the exception type only.
- Names used below: Container App `ca-alexis-web`, resource group `rg-alexis-web` (as in [AZURE_DEPLOY.md](AZURE_DEPLOY.md)).

## What the app reads

| Env var | Container App secret | Plain or secret | What |
|---|---|---|---|
| `SECRET_KEY` | `flask-secret` | secret | signs the login cookie and the code HMACs. 32+ characters. Changing it signs everyone out and voids pending codes |
| `ACS_EMAIL_CONNECTION_STRING` | `acs-email` | secret | Azure Communication Services connection string (step 1) |
| `EMAIL_SENDER` | - | plain | `DoNotReply@quartierinsights.ca` now; `no-reply@quartierinsights.ca` once the domain's limits are raised (step 1.6; decided 2026-12-03) |
| `TURNSTILE_SITE_KEY` | - | plain (public: it is in the page) | Cloudflare Turnstile site key (step 2) |
| `TURNSTILE_SECRET` | `turnstile-secret` | secret | Cloudflare Turnstile secret key (step 2) |
| `ADMIN_PASSWORD_HASH` | `admin-password-hash` | secret | scrypt hash of the admin password (step 3) |
| `PRIVACY_CONTACT_EMAIL` | - | plain | the address shown on `/privacy` for questions about personal data. Unset: the page links to the contact page |
| `EMAIL_DEV_LOG` | - | local only | `1` on your machine without ACS: the code is printed to the console. Ignored on any host but localhost |

`CHAT_PASSWORD` is no longer read (step 7 removes it). Without `TURNSTILE_SECRET` the bot check is skipped and the app
logs one warning at start: fine locally, never in production.

The same two Turnstile values also guard the chat's free questions for signed-out visitors (D58): without both, there
are none. Optional plain environment variables: `FREE_QUESTIONS` (2, per browser), `FREE_PER_NETWORK` (6, per connection
per 24 h) and `CHAT_ANON_DAILY_USD` (0.50 per Ottawa day, all signed-out turns); 0 in any of them switches the free
questions off. The widget should be in **Managed** or **Invisible** mode (the chat shows it only when it needs a click).

## Step 1: Azure Communication Services Email and the domain

Cost: about $0.25 per 1,000 emails, plus a tiny per-MB charge. No monthly fee.

1. **Email Communication Service.** Azure portal → **Create a resource** → search **Email Communication Services** →
   **Create**. Subscription: yours. Resource group: `rg-alexis-web`. Name: e.g. `ecs-alexis-web`. **Data location**:
   pick one (e.g. Canada or United States) and use the same one in 1.2. **Review + create** → **Create**.
2. **Communication Service.** **Create a resource** → **Communication Services** → **Create**. Same resource group,
   name e.g. `acs-alexis-web`, the **same data location** as 1.1 (a domain can only be connected within one geography).
3. **Add the domain.** Open the Email Communication Service → **Overview** → **Setup** under "Setup a custom domain"
   (or left menu **Provision Domains** → **Add domain** → **Custom domain**). Enter `quartierinsights.ca` twice →
   **Confirm** → **Add**.
4. **Verify ownership.** Click **Verify Domain**. The dialog "Verify Domain via TXT record" shows one TXT record. At the
   registrar where the DNS of quartierinsights.ca is managed, add it **exactly as shown** (the host is the domain
   itself, written `@` at most registrars; the value starts `ms-domain-verification=`). Back in the portal: **Next** →
   **Done**. DNS changes take 15-30 minutes; **Provision Domains** shows **Domain Status: Verified** when it is done.
   The existing records of the domain (the ones pointing it at the Container App, the `asuid` TXT) stay as they are.
5. **SPF and DKIM.** On **Provision Domains**, click **Configure** next to the domain. Add these three records at the
   registrar (the portal shows the same values; if it shows different ones, the portal wins):

   | Type | Host (name) | Value |
   |---|---|---|
   | TXT | `@` (quartierinsights.ca) | `v=spf1 include:spf.protection.outlook.com -all` |
   | CNAME | `selector1-azurecomm-prod-net._domainkey` | `selector1-azurecomm-prod-net._domainkey.azurecomm.net` |
   | CNAME | `selector2-azurecomm-prod-net._domainkey` | `selector2-azurecomm-prod-net._domainkey.azurecomm.net` |

   **A domain may have only one SPF record.** If quartierinsights.ca already has a TXT record starting `v=spf1` (for
   example from an email-forwarding service), do not add a second one: add `include:spf.protection.outlook.com` to the
   existing record, before its `~all` / `-all`. Some registrars add the domain to the host by themselves: if the
   CNAME host would become `selector1-azurecomm-prod-net._domainkey.quartierinsights.ca.quartierinsights.ca`, enter only
   the part shown above. Then **Next** → **Done**, wait 15-30 minutes, and check that SPF, DKIM and DKIM2 show
   **Verified** on **Provision Domains**.

   Recommended, not required: a DMARC record, TXT host `_dmarc`, value `v=DMARC1; p=none;`. It helps Gmail and Outlook
   trust the domain.
6. **The sender address.** The default sender of a custom domain is `DoNotReply@quartierinsights.ca`. **The plan's
   `no-reply@quartierinsights.ca` is a "sender username"**, and Microsoft's docs say sender usernames can only be added
   to a custom domain *with higher than default sending limits*, which takes a quota-increase support request (Microsoft
   asks for a few weeks of sending with under 1% failures, and up to 72 hours to approve). Until that is done, the only
   address that works is `DoNotReply@quartierinsights.ca`. Once the limits are raised: Email Communication Service →
   **Provision Domains** → the domain → **MailFrom addresses** → **Add** → display name `QuartierInsights`, MailFrom
   `no-reply` → **Save**.
7. **Connect the domain.** Open the Communication Service (1.2) → left menu **Email** → **Domains** → **Connect
   domain** → pick the subscription, resource group, the Email Communication Service and `quartierinsights.ca` →
   **Connect**.
8. **The connection string.** Communication Service → left menu **Keys** → copy **Connection string** (primary). It goes
   into step 4; do not save it anywhere else.

Default sending limits of a custom domain: **30 emails per minute and 100 per hour** for the whole subscription. The
app's own limits (one code per email per minute, 5 per email per hour, 20 requests per visitor per hour, Turnstile)
keep a person far below that; a large bot wave from many addresses could reach it, and sign-ups would then answer 503
until the hour passes.

## Step 2: Cloudflare Turnstile

Free. The domain does not need to be on Cloudflare.

1. Sign in to (or create) a Cloudflare account at dash.cloudflare.com.
2. Left menu **Turnstile** → **Add widget**. Widget name: `quartierinsights`. **Hostnames**: add `quartierinsights.ca`
   and `www.quartierinsights.ca`. Widget mode: **Managed**. Pre-clearance: **No**. **Create**.
3. Copy the **Site Key** (public, a plain env var) and the **Secret Key** (a secret, step 4).

Local testing with the widget: Cloudflare publishes test keys that always pass, site key `1x00000000000000000000AA`
and secret `1x0000000000000000000000000000000AA`. Use them only on your machine, never in the Container App.

## Step 3: the admin password hash

On your machine, from the repo root (the venv with `requirements.txt`):

```bash
python -m app.make_password_hash
```

It asks for the password twice (16-128 characters; nothing is shown while you type) and prints only the hash, one line
starting `scrypt:`. Keep the password in your password manager. The hash is what goes into the Container App. Close the
terminal afterwards (the hash is not the password, but there is no reason to leave it on the screen).

The admin signs in on the same form with the username `admin`. Changing the hash later signs out admin sessions.

## Step 4: the Container App secrets

In **Azure Cloud Shell** (portal, `>_` icon, Bash) or a terminal after `az login`. `read -rs` reads a value without
showing it and without writing it to the shell history; paste the value, press Enter.

```bash
FLASK_SECRET=$(openssl rand -base64 48)                 # made here, never printed
read -rsp "ACS connection string: " ACS_CONN; echo
read -rsp "Turnstile secret key: " TS_SECRET; echo
read -rsp "Admin password hash: " ADMIN_HASH; echo

az containerapp secret set -n ca-alexis-web -g rg-alexis-web -o none --secrets \
  "flask-secret=$FLASK_SECRET" "acs-email=$ACS_CONN" \
  "turnstile-secret=$TS_SECRET" "admin-password-hash=$ADMIN_HASH"

unset FLASK_SECRET ACS_CONN TS_SECRET ADMIN_HASH
```

The admin hash contains `$` characters: passing it through the variable in double quotes, as above, keeps it intact.
Do not type it directly inside double quotes (the shell would expand the `$` parts).

**Check:** portal → Container App → **Settings** → **Secrets** lists `flask-secret`, `acs-email`, `turnstile-secret`,
`admin-password-hash` (values hidden).

## Step 5: the environment variables

Same shell. Put the real site key in place of `<site key>` and the contact address in place of `<contact address>`
(both are public, so they may be typed):

```bash
az containerapp update -n ca-alexis-web -g rg-alexis-web -o none --set-env-vars \
  "SECRET_KEY=secretref:flask-secret" \
  "ACS_EMAIL_CONNECTION_STRING=secretref:acs-email" \
  "TURNSTILE_SECRET=secretref:turnstile-secret" \
  "ADMIN_PASSWORD_HASH=secretref:admin-password-hash" \
  "TURNSTILE_SITE_KEY=<site key>" \
  "EMAIL_SENDER=DoNotReply@quartierinsights.ca" \
  "PRIVACY_CONTACT_EMAIL=<contact address>"
```

`EMAIL_SENDER` is `DoNotReply@` until step 1.6's limits are raised; then `--set-env-vars
"EMAIL_SENDER=no-reply@quartierinsights.ca"` and run **Deploy to Azure**.

This creates a revision of the **current** image with the new variables; the current code ignores them. As
[AZURE_DEPLOY.md](AZURE_DEPLOY.md) part 8 explains, a revision made this way gets no traffic until the next **Deploy to
Azure** run, and later deploys keep every variable and secret (`az containerapp update --image` carries them over).

## Step 6: check before merging

- Portal → Container App → **Settings** → **Environment variables** (on the latest revision): the seven names above.
- Email Communication Service → **Provision Domains**: Domain, SPF, DKIM, DKIM2 all **Verified**; the Communication
  Service → **Email** → **Domains** lists `quartierinsights.ca` as connected.

## Step 7: after the merge and the deploy

1. Open https://quartierinsights.ca/account#signup, create an account with your own email. The code should arrive
   within a minute; if it is in spam, check step 1.5 (SPF, DKIM).
2. https://quartierinsights.ca/ottawa_active → **Chat**: "Signed in as ...", the chat bar answers. Same on
   https://quartierinsights.ca/ottawa_map (the sold chat). Signed out, both show "Sign in to ask ...".
3. Sign in as `admin` on another browser.
4. Container App → **Monitoring** → **Log stream**: no line starting `WARNING accounts:` after the start. Each line names
   what is missing (`SECRET_KEY`, the email settings, `TURNSTILE_SECRET`, a bad `ADMIN_PASSWORD_HASH`).
5. Remove the old chat password, which nothing reads any more:

   ```bash
   az containerapp update -n ca-alexis-web -g rg-alexis-web -o none --remove-env-vars CHAT_PASSWORD
   az containerapp secret remove -n ca-alexis-web -g rg-alexis-web --secret-names chat-password
   ```

   Then run **Deploy to Azure** once (a revision made by `update` gets no traffic until a deploy).

## Changing or switching off

| What | How |
|---|---|
| Rotate `SECRET_KEY` | `secret set` with a new `flask-secret` (as in step 4), then restart the active revision. Everyone is signed out, pending codes stop working |
| New admin password | step 3, `secret set` `admin-password-hash`, restart the revision |
| New Turnstile secret | Cloudflare → Turnstile → the widget → rotate secret; `secret set` `turnstile-secret`; restart |
| ACS key rotated | Communication Service → **Keys** → regenerate; `secret set` `acs-email`; restart |
| Stop sign-ups | `az containerapp update ... --remove-env-vars ACS_EMAIL_CONNECTION_STRING` then **Deploy to Azure**: sign-up and reset answer 503, existing accounts still sign in |

Restart the active revision: portal → Container App → **Revisions and replicas** → the active revision → **Restart**.

## Saved searches (phase 4, D54)

No new Container App secret or variable: the web app uses the storage account, `ANTHROPIC_API_KEY` and `SECRET_KEY` it
already has. The daily run is a GitHub Actions workflow, [saved_searches.yml](../.github/workflows/saved_searches.yml),
which starts when **Daily Redfin Scrape** succeeds on master.

1. **Before the merge:** GitHub → Settings → Secrets and variables → Actions lists `AZURE_STORAGE_CONNECTION_STRING`
   (used by the scrape) and `ANTHROPIC_API_KEY` (used by the chat eval). Without the second, the run still updates the
   filter searches, then fails: no new verdicts for typed searches.
2. **Optional:** a repository **variable** `SAVED_SEARCH_DAILY_USD` changes the job's cap per Ottawa day (unset: 0.25;
   `0`: no model calls at all). The web app's calls on save are not under this cap but under the user's allowance and
   `CHAT_DAILY_USD`.
3. **After the merge:** save a search on the site, then GitHub → Actions → **Saved searches** → **Run workflow**. The
   run's summary shows counts only (searches, listings judged, cost, matches, errors).
4. **Locally**, to see what a run would do without a model call or a write:
   `python -m redfin.saved.daily --dry-run` (needs the storage connection string in `.env`).

A filter search's area is `all`, a `circle`, a `neighbourhood` or a drawn `polygon` (D59; checks:
[drawn_area.py](../redfin/src/redfin/analytics/drawn_area.py)). The polygon needs no new setting, table or model call.
It is stored in the search's `criteria`. **Before rolling back to a build without D59**, note that the old code does not
know the area type and skips the area: a drawn search would then match all of Ottawa. Disable the daily workflow first,
or delete those searches.

Switch the daily run off: Actions → **Saved searches** → **···** → **Disable workflow**. Saved searches then keep the
matches of their last run, and only saving or editing one runs it.

## Tables

Created on first use in the existing storage account (no setup): `users`, `useremail`, `username`, `pendingsignups`,
`passwordresets`; later phases add `userspend`, `favourites`, and `savedsearches`, `searchmatches`, `searchranked`,
`searchspend`. What each holds: the docstrings of [app/accounts.py](../app/accounts.py) and
[redfin/saved/store.py](../redfin/src/redfin/saved/store.py). Unfinished sign-ups and old
codes are deleted when read after they expire and swept once a day by the app.
