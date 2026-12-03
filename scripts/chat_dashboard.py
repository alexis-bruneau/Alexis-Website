"""Builds a dashboard of the listing chat's turns and feedback (D44, docs/CHAT_TELEMETRY.md) as ONE self-contained HTML
file, redfin/output/chat_dashboard.html (gitignored), and opens it. Read-only: it reads the chatturns, chatcontent and
chatfeedback tables of AZURE_STORAGE_CONNECTION_STRING (environment or .env) and writes nothing to Azure.

    python scripts/chat_dashboard.py               # last 30 days
    python scripts/chat_dashboard.py --days 7
    python scripts/chat_dashboard.py --sample      # generated fake rows: no Azure needed
    python scripts/chat_dashboard.py --no-open     # write the file only

The number crunching is in pure functions (summarize, percentile, ...) so tests can check it on sample rows.
"""
import argparse
import html
import json
import random
import sys
import webbrowser
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))  # so `app.chat_telemetry` imports

from app import chat_telemetry as telemetry  # noqa: E402  (no Flask / data loading)

OUTPUT = ROOT / "redfin" / "output" / "chat_dashboard.html"
FLAGGED_LIMIT = 50


# ---------------- pure: numbers --------------------------------------------
def percentile(values, p):
    """Linear-interpolated percentile (p in 0..100) of a list of numbers; None when empty."""
    values = sorted(v for v in values if v is not None)
    if not values:
        return None
    k = (len(values) - 1) * p / 100.0
    lo, hi = int(k), min(int(k) + 1, len(values) - 1)
    return values[lo] + (values[hi] - values[lo]) * (k - lo)


def _mean(values):
    values = [v for v in values if v is not None]
    return sum(values) / len(values) if values else None


def _share(part, whole):
    return part / whole if whole else None


def _loads(value, default):
    try:
        out = json.loads(value) if value else default
        return out if isinstance(out, type(default)) else default
    except (TypeError, ValueError):
        return default


def summarize(turns, feedback, contents, days, today):
    """The dashboard's numbers. `turns`, `feedback`, `contents`: table rows (dicts); `today`: a date.
    Rows before the window are ignored. Returns a dict of plain values (see the keys below)."""
    start = (today - timedelta(days=days - 1)).isoformat()
    turns = [t for t in turns if t.get("PartitionKey", "") >= start]
    fb = {f["RowKey"]: f for f in feedback}
    text = {c["RowKey"]: c for c in contents}
    n = len(turns)

    def rating(t):
        return (fb.get(t["RowKey"]) or {}).get("rating")

    def errored(t):
        return bool(t.get("error_type"))

    usd = [float(t.get("usd") or 0.0) for t in turns]
    secs = [float(t.get("seconds") or 0.0) for t in turns]
    rated = [t for t in turns if rating(t)]
    ups = sum(1 for t in rated if rating(t) == "up")
    top = {
        "turns": n,
        "conversations": len({t.get("session_id") for t in turns if t.get("session_id")}),
        "usd_total": round(sum(usd), 6),
        "usd_mean": _mean(usd), "usd_p95": percentile(usd, 95),
        "latency_p50": percentile(secs, 50), "latency_p95": percentile(secs, 95),
        "error_rate": _share(sum(1 for t in turns if errored(t)), n),
        "feedback_rate": _share(len(rated), n),
        "up_share": _share(ups, len(rated)),
        "rated": len(rated), "downs": len(rated) - ups,
    }

    per_day = []
    by_day = defaultdict(list)
    for t in turns:
        by_day[t["PartitionKey"]].append(t)
    for i in range(days):
        day = (today - timedelta(days=days - 1 - i)).isoformat()
        rows = by_day.get(day, [])
        per_day.append({"day": day, "turns": len(rows), "usd": round(sum(float(t.get("usd") or 0) for t in rows), 6),
                        "errors": sum(1 for t in rows if errored(t))})

    def group_stats(rows):
        g_rated = [t for t in rows if rating(t)]
        return {"turns": len(rows), "usd_mean": _mean([float(t.get("usd") or 0) for t in rows]),
                "latency_p50": percentile([float(t.get("seconds") or 0) for t in rows], 50),
                "latency_p95": percentile([float(t.get("seconds") or 0) for t in rows], 95),
                "rated": len(g_rated),
                "down_rate": _share(sum(1 for t in g_rated if rating(t) == "down"), len(g_rated)),
                "errors": sum(1 for t in rows if errored(t))}

    by_map = defaultdict(list)
    for t in turns:
        by_map[t.get("map") or "active"].append(t)        # rows from before the column are active turns (D48)
    per_map = [{"map": m, **group_stats(rows)} for m, rows in sorted(by_map.items())]

    by_route = defaultdict(list)
    for t in turns:
        by_route[t.get("route") or ("(error)" if errored(t) else "(none)")].append(t)
    per_route = sorted(({"route": r, **group_stats(rows)} for r, rows in by_route.items()),
                       key=lambda g: (-g["turns"], g["route"]))

    step_values = defaultdict(list)
    for t in turns:
        for step, value in _loads(t.get("timings"), {}).items():
            if isinstance(value, (int, float)):
                step_values[step].append(float(value))
    order = {s: i for i, s in enumerate(telemetry.STEPS)}
    per_step = [{"step": s, "count": len(v), "p50": percentile(v, 50), "p95": percentile(v, 95)}
                for s, v in sorted(step_values.items(), key=lambda kv: (order.get(kv[0], 99), kv[0]))]

    by_prompt = defaultdict(list)
    for t in turns:
        for purpose, version in _loads(t.get("prompt_version"), {}).items():
            by_prompt[(purpose, version)].append(t)
    per_prompt = []
    for (purpose, version), rows in by_prompt.items():
        days_seen = sorted(t["PartitionKey"] for t in rows)
        per_prompt.append({"purpose": purpose, "version": version, "first": days_seen[0], "last": days_seen[-1],
                           **group_stats(rows)})
    per_prompt.sort(key=lambda g: (order.get(g["purpose"], 99), g["first"], g["version"]))

    reasons = Counter()
    for t in rated:
        for r in (fb[t["RowKey"]].get("reasons") or "").split(","):
            if r:
                reasons[r] += 1
    reason_counts = [(r, reasons.get(r, 0)) for r in telemetry.REASONS]

    flagged = []
    for t in sorted(turns, key=lambda t: t["RowKey"], reverse=True):
        if rating(t) == "down" or errored(t):
            c, f = text.get(t["RowKey"]) or {}, fb.get(t["RowKey"]) or {}
            flagged.append({"turn_id": t["RowKey"], "day": t["PartitionKey"], "route": t.get("route") or "",
                            "map": t.get("map") or "active",
                            "kind": t.get("kind") or "", "error_type": t.get("error_type") or "",
                            "http_status": t.get("http_status"), "rating": f.get("rating") or "",
                            "reasons": [r for r in (f.get("reasons") or "").split(",") if r],
                            "comment": f.get("comment") or "", "usd": float(t.get("usd") or 0),
                            "seconds": float(t.get("seconds") or 0), "mls": _loads(t.get("mls"), []),
                            "message": c.get("message") or "", "action": c.get("action") or "",
                            "answer": c.get("headline") or c.get("summary") or "", "state": c.get("state") or "",
                            "has_text": bool(c)})
            if len(flagged) >= FLAGGED_LIMIT:
                break

    return {"start": start, "end": today.isoformat(), "days": days, "top": top, "per_day": per_day,
            "per_map": per_map, "per_route": per_route, "per_step": per_step, "per_prompt": per_prompt,
            "reasons": reason_counts,
            "flagged": flagged}


# ---------------- sample rows (no Azure) -----------------------------------
ROUTES = [("filters_only", 40), ("rerank", 14), ("one_home", 12), ("ui_action", 18), ("market_stats", 6),
          ("clarify", 5), ("off_topic", 3), ("home_answer", 6), ("no_match", 4)]
MESSAGES = ["3 bed under 700k in Kanata", "condos near an O-Train station", "houses with a big backyard",
            "does it have a garage?", "average sale price this year", "townhouses with a finished basement",
            "something quiet near a park", "call me at 613-555-0199", "under 500k with parking"]


def sample_rows(days=30, today=None, seed=7):
    """(turns, feedback, contents): fake but plausible rows over `days` days, with two criteria prompt versions so the
    per-prompt table has something to compare."""
    rng = random.Random(seed)
    today = today or datetime.now(timezone.utc).date()
    turns, feedback, contents = [], [], []
    old_v, new_v = "a1b2c3d4e5f6", "0f9e8d7c6b5a"
    switch = today - timedelta(days=days // 3)
    sessions = [f"s{rng.getrandbits(48):012x}" for _ in range(max(5, days * 2))]
    for i in range(days):
        day = today - timedelta(days=days - 1 - i)
        for _ in range(rng.randint(3, 25)):
            now = datetime(day.year, day.month, day.day, rng.randint(0, 23), rng.randint(0, 59), rng.randint(0, 59),
                           rng.randint(0, 999999), tzinfo=timezone.utc)
            turn_id = telemetry.new_turn_id(now)
            route = rng.choices([r for r, _ in ROUTES], [w for _, w in ROUTES])[0]
            kind = "action" if route == "ui_action" else "message"
            error = rng.choices(["", "ModelOutputError", "BudgetExceeded", "KeyError"], [94, 3, 1, 2])[0]
            versions = {}
            records = []
            if kind == "message" and error != "BudgetExceeded":
                versions["criteria"] = new_v if day >= switch else old_v
                records.append({"purpose": "criteria", "model": "claude-haiku-5-5", "seconds": rng.uniform(0.9, 2.6),
                                "input_tokens": rng.randint(5000, 7000), "output_tokens": rng.randint(80, 300),
                                "cache_read_input_tokens": rng.choice([0, 4500]), "cache_creation_input_tokens": 0})
            if route == "rerank":
                versions["rerank"] = "1234abcd5678"
                records.append({"purpose": "rerank", "model": "claude-haiku-5-5", "seconds": rng.uniform(1.5, 4.0),
                                "input_tokens": rng.randint(9000, 14000), "output_tokens": rng.randint(200, 600),
                                "cache_read_input_tokens": 0, "cache_creation_input_tokens": 0})
            if route == "home_answer":
                versions["answer"] = "feedc0ffee12"
                records.append({"purpose": "answer", "model": "claude-haiku-5-5", "seconds": rng.uniform(1.5, 3.5),
                                "input_tokens": rng.randint(2000, 4000), "output_tokens": rng.randint(60, 200),
                                "cache_read_input_tokens": 0, "cache_creation_input_tokens": 0})
            usd = sum(r["input_tokens"] * 0.10 / 1e6 + r["output_tokens"] * 0.50 / 1e6 for r in records)
            timings = {"filters": rng.uniform(0.005, 0.06)}
            if route == "rerank":
                timings.update(bm25=rng.uniform(0.01, 0.08), verify=rng.uniform(0.001, 0.01))
            for r in records:
                timings[r["purpose"]] = round(r["seconds"], 3)
            seconds = sum(timings.values()) + rng.uniform(0.01, 0.2)
            turns.append({
                "PartitionKey": day.isoformat(), "RowKey": turn_id, "turn_id": turn_id,
                "session_id": rng.choice(sessions), "kind": kind, "route": "" if error else route,
                "cached": rng.random() < 0.1, "guard": "", "verdict": "yes" if route == "home_answer" else "",
                "models": json.dumps(sorted({r["model"] for r in records})),
                "prompt_version": json.dumps(versions, sort_keys=True), "app_version": "sample",
                "calls": len(records), "input_tokens": sum(r["input_tokens"] for r in records),
                "output_tokens": sum(r["output_tokens"] for r in records), "cache_read_tokens": 0,
                "cache_write_tokens": 0, "usd": round(usd, 6), "seconds": round(seconds, 3),
                "timings": json.dumps({k: round(v, 4) for k, v in timings.items()}),
                "matched": rng.randint(0, 400), "searched": 2171, "mls": json.dumps([f"X{rng.randint(1000000, 9999999)}"
                                                                                     for _ in range(rng.randint(0, 5))]),
                "error_type": error, "http_status": {"": 200, "ModelOutputError": 502, "BudgetExceeded": 429}.get(error, 500)})
            if (today - day).days < telemetry.CONTENT_KEEP_DAYS:
                message = rng.choice(MESSAGES) if kind == "message" else ""
                contents.append({"PartitionKey": day.isoformat(), "RowKey": turn_id, "kind": kind,
                                 "message": telemetry.scrub(message),
                                 "action": json.dumps({"type": "set", "values": {"max_price": 600000}}) if kind == "action" else "",
                                 "headline": "" if error else f"{rng.randint(1, 300)} homes match; showing the 5 newest.",
                                 "summary": "", "answer": "", "state": json.dumps({"max_price": 700000, "beds_min": 3})})
            if not error and rng.random() < 0.25:
                down_odds = 0.45 if versions.get("criteria") == old_v else 0.2
                down = rng.random() < down_odds
                feedback.append({"PartitionKey": day.isoformat(), "RowKey": turn_id, "rating": "down" if down else "up",
                                 "reasons": ",".join(rng.sample(telemetry.REASONS, rng.randint(0, 2))) if down else "",
                                 "comment": rng.choice(["", "", "it ignored my price limit", "wrong neighbourhood"]) if down else "",
                                 "created_at": now.isoformat()})
    return turns, feedback, contents


# ---------------- HTML ----------------------------------------------------------------------------------------------
def _e(value):
    return html.escape("" if value is None else str(value))


def _money(v, digits=4):
    return "–" if v is None else f"${v:,.{digits}f}"


def _pct(v):
    return "–" if v is None else f"{v * 100:.1f}%"


def _sec(v):
    return "–" if v is None else (f"{v * 1000:.0f} ms" if v < 1 else f"{v:.2f} s")


def bar_chart(points, key, label, fmt):
    """A single-series bar chart (one bar per day) as inline SVG, with a native tooltip on each day's full column."""
    width, height, pad_l, pad_b, pad_t = 340, 130, 44, 20, 10     # about the width it is shown at, so text stays 11 px
    values = [p[key] for p in points]
    top = max(values) or 1
    n = len(points)
    step = (width - pad_l) / max(n, 1)
    bar_w = max(2.0, min(18.0, step - 2))
    plot_h = height - pad_b - pad_t
    parts = [f'<svg viewBox="0 0 {width} {height}" role="img" aria-label="{_e(label)} per day" class="chart">',
             f'<line x1="{pad_l}" y1="{height - pad_b}" x2="{width}" y2="{height - pad_b}" class="axis"/>',
             f'<line x1="{pad_l}" y1="{pad_t}" x2="{width}" y2="{pad_t}" class="grid"/>',
             f'<text x="{pad_l - 6}" y="{pad_t + 4}" class="tick" text-anchor="end">{_e(fmt(top))}</text>',
             f'<text x="{pad_l - 6}" y="{height - pad_b + 4}" class="tick" text-anchor="end">0</text>']
    for i, p in enumerate(points):
        x = pad_l + i * step + (step - bar_w) / 2
        h = (p[key] / top) * plot_h if top else 0
        y = height - pad_b - h
        r = min(4.0, bar_w / 2, h / 2) if h else 0
        parts.append(f'<g class="col"><title>{_e(p["day"])}: {_e(fmt(p[key]))}</title>'
                     f'<rect x="{pad_l + i * step:.1f}" y="{pad_t}" width="{step:.1f}" height="{plot_h}" class="hit"/>')
        if h:
            # rounded data end at the top, square at the baseline
            parts.append(f'<path d="M{x:.1f},{height - pad_b} V{y + r:.1f} Q{x:.1f},{y:.1f} {x + r:.1f},{y:.1f} '
                         f'H{x + bar_w - r:.1f} Q{x + bar_w:.1f},{y:.1f} {x + bar_w:.1f},{y + r:.1f} V{height - pad_b} Z" class="bar"/>')
        parts.append("</g>")
    for i in sorted({0, n // 2, n - 1}):
        anchor, x = "middle", pad_l + i * step + step / 2
        if i == n - 1 and n > 1:
            anchor, x = "end", width                       # the edges: the label stays inside the chart
        elif i == 0:
            anchor, x = "start", pad_l
        parts.append(f'<text x="{x:.1f}" y="{height - 6}" class="tick" text-anchor="{anchor}">{_e(points[i]["day"][5:])}</text>')
    parts.append("</svg>")
    return "".join(parts)


def _table(headers, rows, numeric=()):
    head = "".join(f'<th class="{"num" if i in numeric else ""}">{_e(h)}</th>' for i, h in enumerate(headers))
    body = "".join("<tr>" + "".join(f'<td class="{"num" if i in numeric else ""}">{c}</td>' for i, c in enumerate(r))
                   + "</tr>" for r in rows) or f'<tr><td colspan="{len(headers)}" class="empty">No rows.</td></tr>'
    return f'<div class="tbl"><table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table></div>'


def render_html(s, source):
    t = s["top"]
    tiles = [("Turns", f'{t["turns"]:,}'), ("Conversations", f'{t["conversations"]:,}'),
             ("Total cost", _money(t["usd_total"], 2)), ("Cost / turn (mean)", _money(t["usd_mean"])),
             ("Cost / turn (p95)", _money(t["usd_p95"])), ("Latency p50", _sec(t["latency_p50"])),
             ("Latency p95", _sec(t["latency_p95"])), ("Error rate", _pct(t["error_rate"])),
             ("Feedback rate", _pct(t["feedback_rate"])), ("👍 share", f'{_pct(t["up_share"])} <small>of {t["rated"]}</small>')]
    tiles_html = "".join(f'<div class="tile"><div class="tl">{_e(a)}</div><div class="tv">{b}</div></div>' for a, b in tiles)
    days = s["per_day"]
    charts = "".join(f'<figure><figcaption>{_e(label)}</figcaption>{bar_chart(days, key, label, fmt)}</figure>' for key, label, fmt in (
        ("turns", "Turns", lambda v: f"{v:,.0f}"), ("usd", "Cost (USD)", lambda v: f"${v:,.3f}"),
        ("errors", "Errors", lambda v: f"{v:,.0f}")))
    day_table = _table(["Day", "Turns", "Cost", "Errors"],
                       [[_e(d["day"]), f'{d["turns"]:,}', _money(d["usd"]), f'{d["errors"]:,}'] for d in reversed(days)],
                       numeric=(1, 2, 3))
    group_cols = ["Turns", "Mean cost", "p50", "p95", "Errors", "Rated", "👎 rate"]

    def group_cells(g):
        return [f'{g["turns"]:,}', _money(g["usd_mean"]), _sec(g["latency_p50"]), _sec(g["latency_p95"]),
                f'{g["errors"]:,}', f'{g["rated"]:,}', _pct(g["down_rate"])]

    routes = _table(["Route", *group_cols], [[_e(g["route"]), *group_cells(g)] for g in s["per_route"]],
                    numeric=range(1, 8))
    maps = _table(["Map", *group_cols], [[_e(g["map"]), *group_cells(g)] for g in s["per_map"]], numeric=range(1, 8))
    steps = _table(["Step", "Turns", "p50", "p95"],
                   [[_e(g["step"]), f'{g["count"]:,}', _sec(g["p50"]), _sec(g["p95"])] for g in s["per_step"]],
                   numeric=(1, 2, 3))
    prompts = _table(["Purpose", "Version", "First day", "Last day", *group_cols],
                     [[_e(g["purpose"]), f'<code>{_e(g["version"])}</code>', _e(g["first"]), _e(g["last"]),
                       *group_cells(g)] for g in s["per_prompt"]], numeric=range(4, 11))
    top_reason = max((n for _, n in s["reasons"]), default=0) or 1
    reasons = "".join(f'<div class="rrow"><span class="rl">{_e(r)}</span><span class="rbar"><span style="width:{n / top_reason * 100:.1f}%">'
                      f'</span></span><span class="rn">{n}</span></div>' for r, n in s["reasons"])

    def flagged_row(f):
        what = f["message"] or f["action"] or ("(text not kept)" if not f["has_text"] else "")
        label = "👎" if f["rating"] == "down" else ""
        err = f'{_e(f["error_type"])} ({_e(f["http_status"])})' if f["error_type"] else ""
        detail = (f'<dl><dt>Turn</dt><dd><code>{_e(f["turn_id"])}</code></dd><dt>Map</dt><dd>{_e(f["map"])}</dd>'
                  f'<dt>Message / action</dt><dd>{_e(what)}</dd>'
                  f'<dt>Answer</dt><dd>{_e(f["answer"]) or "–"}</dd><dt>Search state</dt><dd><code>{_e(f["state"]) or "–"}</code></dd>'
                  f'<dt>MLS</dt><dd>{_e(", ".join(f["mls"])) or "–"}</dd><dt>Reasons</dt><dd>{_e(", ".join(f["reasons"])) or "–"}</dd>'
                  f'<dt>Comment</dt><dd>{_e(f["comment"]) or "–"}</dd><dt>Cost / time</dt><dd>{_money(f["usd"])} · {_sec(f["seconds"])}</dd></dl>')
        return (f'<details><summary><span class="fd">{_e(f["day"])}</span><span class="fr">{_e(f["route"] or "–")}</span>'
                f'<span class="ff">{label} {err}</span><span class="fm">{_e(what[:90])}</span></summary>{detail}</details>')

    flagged = "".join(flagged_row(f) for f in s["flagged"]) or '<p class="empty">No 👎 or errored turns in this period.</p>'
    generated = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    return f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Chat dashboard</title>
<style>
:root {{ color-scheme: light; --bg:#f6f7f9; --surface:#ffffff; --ink:#191919; --muted:#666666; --line:#e3e6eb;
  --series-1:#257de0; --hit:rgba(37,125,224,.08); }}
@media (prefers-color-scheme: dark) {{ :root:not([data-theme="light"]) {{ color-scheme: dark; --bg:#111214; --surface:#191919;
  --ink:#efefef; --muted:#9c9c9c; --line:#2c2f34; --series-1:#338ced; --hit:rgba(51,140,237,.12); }} }}
:root[data-theme="dark"] {{ color-scheme: dark; --bg:#111214; --surface:#191919; --ink:#efefef; --muted:#9c9c9c; --line:#2c2f34;
  --series-1:#338ced; --hit:rgba(51,140,237,.12); }}
* {{ box-sizing: border-box; }}
body {{ margin:0; background:var(--bg); color:var(--ink); font:14px/1.45 system-ui,-apple-system,"Segoe UI",sans-serif; }}
main {{ max-width:1100px; margin:0 auto; padding:24px 16px 48px; }}
h1 {{ font-size:22px; margin:0 0 2px; }} h2 {{ font-size:15px; margin:28px 0 10px; }}
.sub {{ color:var(--muted); margin:0 0 18px; }}
.tiles {{ display:grid; grid-template-columns:repeat(auto-fill,minmax(150px,1fr)); gap:10px; }}
.tile {{ background:var(--surface); border:1px solid var(--line); border-radius:12px; padding:10px 12px; }}
.tl {{ color:var(--muted); font-size:12px; }} .tv {{ font-size:20px; font-weight:650; font-variant-numeric:tabular-nums; margin-top:2px; }}
.tv small {{ font-size:12px; color:var(--muted); font-weight:400; }}
.charts {{ display:grid; grid-template-columns:repeat(auto-fit,minmax(300px,1fr)); gap:10px; }}
figure {{ margin:0; background:var(--surface); border:1px solid var(--line); border-radius:12px; padding:10px 12px; }}
figcaption {{ font-weight:600; font-size:13px; margin-bottom:4px; }}
.chart {{ width:100%; height:auto; display:block; }}
.chart .bar {{ fill:var(--series-1); }} .chart .hit {{ fill:transparent; }} .chart .col:hover .hit {{ fill:var(--hit); }}
.chart .axis {{ stroke:var(--muted); stroke-width:1; }} .chart .grid {{ stroke:var(--line); stroke-dasharray:3 3; }}
.chart .tick {{ fill:var(--muted); font-size:11px; }}
.tbl {{ overflow-x:auto; background:var(--surface); border:1px solid var(--line); border-radius:12px; }}
table {{ border-collapse:collapse; width:100%; font-variant-numeric:tabular-nums; }}
th, td {{ text-align:left; padding:7px 10px; border-bottom:1px solid var(--line); white-space:nowrap; }}
th {{ font-size:12px; color:var(--muted); font-weight:600; }} tr:last-child td {{ border-bottom:0; }}
.num {{ text-align:right; }} .empty {{ color:var(--muted); }}
code {{ font:12px ui-monospace,Consolas,monospace; white-space:pre-wrap; word-break:break-all; }}
.reasons {{ background:var(--surface); border:1px solid var(--line); border-radius:12px; padding:10px 12px; max-width:560px; }}
.rrow {{ display:grid; grid-template-columns:120px 1fr 40px; gap:10px; align-items:center; padding:3px 0; }}
.rbar {{ height:10px; background:transparent; }} .rbar span {{ display:block; height:100%; background:var(--series-1); border-radius:0 4px 4px 0; min-width:0; }}
.rn {{ text-align:right; font-variant-numeric:tabular-nums; }}
details {{ background:var(--surface); border:1px solid var(--line); border-radius:10px; margin-bottom:6px; }}
summary {{ cursor:pointer; padding:8px 12px; display:grid; grid-template-columns:90px 110px 170px 1fr; gap:10px; }}
summary span {{ overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }} .fd, .fr {{ color:var(--muted); }}
details dl {{ margin:0; padding:4px 12px 12px; display:grid; grid-template-columns:130px 1fr; gap:4px 12px; }}
details dt {{ color:var(--muted); }} details dd {{ margin:0; overflow-wrap:anywhere; }}
.split {{ display:grid; grid-template-columns:repeat(auto-fit,minmax(320px,1fr)); gap:10px; }}
@media (max-width:640px) {{ summary {{ grid-template-columns:1fr 1fr; }} details dl {{ grid-template-columns:1fr; }} }}
</style></head>
<body><main>
<h1>Listing chat</h1>
<p class="sub">{_e(s["start"])} to {_e(s["end"])} (UTC), {s["days"]} days · source: {_e(source)} · built {generated}</p>
<section class="tiles">{tiles_html}</section>
<h2>Per day</h2><section class="charts">{charts}</section>
<details style="margin-top:8px"><summary style="display:block">Per-day table</summary>{day_table}</details>
<h2>Per map</h2>{maps}
<h2>Per route</h2>{routes}
<div class="split"><div><h2>Per step (latency)</h2>{steps}</div>
<div><h2>👎 reasons</h2><div class="reasons">{reasons}</div></div></div>
<h2>Per prompt version</h2>{prompts}
<h2>Recent 👎 and errored turns</h2>{flagged}
</main></body></html>
"""


# ---------------- main ----------------------------------------------------------------------------------------------
def load_azure(days, today):
    start = (today - timedelta(days=days - 1)).isoformat()
    return (telemetry.read_since(telemetry.TURNS_TABLE, start), telemetry.read_since(telemetry.FEEDBACK_TABLE, start),
            telemetry.read_since(telemetry.CONTENT_TABLE, start))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--days", type=int, default=30, help="how many days back, today included (default 30)")
    parser.add_argument("--sample", action="store_true", help="use generated fake rows instead of Azure")
    parser.add_argument("--out", default=str(OUTPUT), help=f"output file (default {OUTPUT.relative_to(ROOT)})")
    parser.add_argument("--no-open", action="store_true", help="do not open the file in a browser")
    args = parser.parse_args(argv)
    if args.days < 1:
        parser.error("--days must be at least 1")
    today = datetime.now(timezone.utc).date()
    if args.sample:
        turns, feedback, contents = sample_rows(args.days, today)
        source = "generated sample rows"
    else:
        try:
            from dotenv import load_dotenv
            load_dotenv(ROOT / ".env")
        except ImportError:
            pass
        if not telemetry._conn_str():
            sys.exit("AZURE_STORAGE_CONNECTION_STRING is not set (environment or .env). Try --sample.")
        turns, feedback, contents = load_azure(args.days, today)
        source = "Azure tables"
    summary = summarize(turns, feedback, contents, args.days, today)
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(render_html(summary, source), encoding="utf-8")
    t = summary["top"]
    print(f"{t['turns']} turns, {t['conversations']} conversations, ${t['usd_total']:.4f}, "
          f"{t['rated']} rated -> {out}")
    if not args.no_open:
        webbrowser.open(out.resolve().as_uri())


if __name__ == "__main__":
    main()
