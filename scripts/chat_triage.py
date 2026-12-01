"""Turns 👎 and errored chat turns into candidate eval cases (D45, docs/CHAT_TELEMETRY.md "Triage"), and promotes the ones
you have labelled into the eval's requests.json.

    python scripts/chat_triage.py                      # last 14 days -> redfin/output/eval_candidates.json (gitignored)
    python scripts/chat_triage.py --days 30
    python scripts/chat_triage.py --sample             # the dashboard's fake rows, no Azure -> eval_candidates.sample.json
    python scripts/chat_triage.py --promote cand-1a2b3c4d[,cand-...] [--yes]

Read-only on Azure: it reads chatturns, chatcontent and chatfeedback with the telemetry readers (which never create a
table) and writes only the local candidates file. Each candidate has the exact requests.json shape plus `provenance`
(turn_id, date, rating, reasons, comment, error, prompt versions). Its `expect` is prefilled from what the chat did and
carries a "TODO" key: correct the expect to the right answer, delete "TODO", then promote. A turn that followed other
turns of the same conversation (same session_id, within 30 minutes) becomes a chain of up to 3 turns.

Promote refuses a candidate whose expect still has "TODO" (or no route), gives it the next free id of its category, shows
every message and asks before writing, and copies only id, category, holdout and turns (message + expect) into
requests.json: never the provenance or the comment. The promoted candidate stays in the candidates file, marked
`promoted_as`, so the same turn is never proposed again. Pure functions (select, join, chain, dedupe, promote) are
tested in tests/test_chat_triage.py.
"""
import argparse
import json
import re
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))                    # app.chat_telemetry
sys.path.insert(0, str(ROOT / "scripts"))        # chat_dashboard (its sample rows)

from app import chat_telemetry as telemetry  # noqa: E402

REQUESTS = ROOT / "redfin" / "src" / "redfin" / "search" / "eval" / "requests.json"
OUTPUT = ROOT / "redfin" / "output" / "eval_candidates.json"
SAMPLE_OUTPUT = ROOT / "redfin" / "output" / "eval_candidates.sample.json"
TODO = "label: prefilled from what the chat did; correct it, then delete this key"
MAX_CHAIN = 3                     # turns per candidate, as in requests.json's chains
CHAIN_GAP = timedelta(minutes=30)
CATEGORY_ORDER = ("filters", "soft", "chain", "french", "no_match", "unanswerable", "fair_housing")


def _hard_keys():
    from redfin.search.eval.metrics import HARD_KEYS
    return HARD_KEYS


def _routes():
    from redfin.search.route import ROUTES
    return set(ROUTES)


def _loads(value, default):
    try:
        out = json.loads(value) if value else default
        return out if isinstance(out, type(default)) else default
    except (TypeError, ValueError):
        return default


def _empty(value):
    return value is None or value == [] or value == "" or value == {}


def turn_time(turn_id):
    """The UTC datetime in a turn id, or None."""
    if not telemetry.turn_day(turn_id):
        return None
    return datetime.strptime(turn_id[:21], "%Y%m%dT%H%M%S%f").replace(tzinfo=timezone.utc)


# ---------------- pure: selection, join, chain ----------------------------------------------------------------------

def select_flagged(turns, feedback):
    """Turn rows with a 👎 or an error_type, oldest first."""
    rating = {f["RowKey"]: f.get("rating") for f in feedback}
    return sorted((t for t in turns if rating.get(t["RowKey"]) == "down" or t.get("error_type")),
                  key=lambda t: t["RowKey"])


def prior_turns(turn, turns, max_prior=MAX_CHAIN - 1, gap=CHAIN_GAP):
    """The turns of the same conversation just before `turn` (same session_id, each within `gap` of the next), oldest
    first, at most `max_prior`."""
    session = turn.get("session_id")
    if not session:
        return []
    earlier = sorted((t for t in turns if t.get("session_id") == session and t["RowKey"] < turn["RowKey"]),
                     key=lambda t: t["RowKey"], reverse=True)
    out, after = [], turn_time(turn["RowKey"])
    for t in earlier:
        when = turn_time(t["RowKey"])
        if when is None or after is None or after - when > gap or len(out) >= max_prior:
            break
        out.append(t)
        after = when
    return list(reversed(out))


def expect_from(turn, content):
    """An expect prefilled from what the chat did on this turn (route, the search state after it), marked TODO."""
    state = _loads((content or {}).get("state"), {})
    expect = {"TODO": TODO, "route": turn.get("route") or "",
              "hard": {k: state[k] for k in _hard_keys() if not _empty(state.get(k))}}
    soft = [w.get("text") for w in state.get("soft") or [] if isinstance(w, dict) and w.get("text")]
    if soft:
        expect["soft"] = soft
    if state.get("language") == "fr":
        expect["language"] = "fr"
    if state.get("steering"):
        expect["steering"] = True
    return expect


def guess_category(turns_out):
    """A first guess at the requests.json category; the labeller may change it."""
    last = turns_out[-1]["expect"]
    if len(turns_out) > 1:
        return "chain"
    if last.get("language") == "fr":
        return "french"
    if last["route"] in ("no_match", "unanswerable"):
        return last["route"]
    if last["route"] == "fair_housing" or last.get("steering"):
        return "fair_housing"
    return "soft" if last["route"] == "rerank" else "filters"


def candidate_id(turn_id):
    return "cand-" + turn_id[-8:]


def build_candidates(turns, feedback, contents, known_turn_ids=(), known_chains=()):
    """(new candidates, {skip reason: count}). A candidate is skipped when its turn is already a candidate
    (`known_turn_ids`), its messages are already a request (`known_chains`: tuples of messages), it is a button action
    (the eval replays typed messages only), or its text is gone (purged after 30 days, or CHAT_STORE_TEXT=0)."""
    fb = {f["RowKey"]: f for f in feedback}
    text = {c["RowKey"]: c for c in contents}
    known_turn_ids, known_chains = set(known_turn_ids), set(map(tuple, known_chains))
    out, skipped = [], {}

    def skip(reason):
        skipped[reason] = skipped.get(reason, 0) + 1

    for t in select_flagged(turns, feedback):
        tid = t["RowKey"]
        if tid in known_turn_ids:
            skip("already a candidate")
            continue
        if t.get("kind") == "action":
            skip("button action (not replayable)")
            continue
        c = text.get(tid)
        if not c or not c.get("message"):
            skip("no stored text")
            continue
        chain, dropped = [], 0
        for p in prior_turns(t, turns):
            pc = text.get(p["RowKey"])
            if p.get("kind") == "action" or not pc or not pc.get("message"):
                chain, dropped = [], dropped + len(chain) + 1      # a gap breaks the chain: keep only what follows it
                continue
            chain.append((p, pc))
        chain.append((t, c))
        turns_out = [{"message": pc["message"], "expect": expect_from(p, pc)} for p, pc in chain]
        messages = tuple(x["message"] for x in turns_out)
        if messages in known_chains:
            skip("already in requests.json")
            continue
        f = fb.get(tid) or {}
        out.append({
            "id": candidate_id(tid), "category": guess_category(turns_out), "holdout": False, "turns": turns_out,
            "provenance": {"turn_id": tid, "date": t["PartitionKey"], "chain_turn_ids": [p["RowKey"] for p, _ in chain],
                           "turns_dropped_from_chain": dropped, "rating": f.get("rating") or "",
                           "reasons": [r for r in (f.get("reasons") or "").split(",") if r],
                           "comment": f.get("comment") or "", "error_type": t.get("error_type") or "",
                           "route": t.get("route") or "", "prompt_version": _loads(t.get("prompt_version"), {}),
                           "mls": _loads(t.get("mls"), [])}})
        known_turn_ids.add(tid)
    return out, skipped


# ---------------- pure: promote -------------------------------------------------------------------------------------

def label_problems(candidate, categories):
    """[why this candidate cannot be promoted]; [] = ready."""
    problems = []
    if candidate.get("promoted_as"):
        problems.append(f"already promoted as {candidate['promoted_as']}")
    if candidate.get("category") not in categories:
        problems.append(f"category {candidate.get('category')!r} is not one of {sorted(categories)}")
    if not candidate.get("turns"):
        problems.append("no turns")
    for i, t in enumerate(candidate.get("turns") or [], start=1):
        e = t.get("expect") or {}
        if not t.get("message"):
            problems.append(f"turn {i}: no message")
        if "TODO" in e:
            problems.append(f"turn {i}: expect not labelled (delete the TODO key once it is right)")
        if e.get("route") not in _routes():
            problems.append(f"turn {i}: route {e.get('route')!r} is not a route")
        if not isinstance(e.get("hard"), dict):
            problems.append(f"turn {i}: expect.hard must be an object")
        bad = [k for k in (*(e.get("hard") or {}), *e.get("any", {}), *e.get("range", {})) if k not in _hard_keys()]
        if bad:
            problems.append(f"turn {i}: unknown criteria keys {bad}")
    return problems


def next_ids(requests, categories_wanted):
    """{category: [next free ids in order]} for the categories wanted (in order, repeats allowed), from the prefix the
    category already uses in requests.json (F, S, C, FR, N, U, H)."""
    prefix, top = {}, {}
    for r in requests:
        m = re.fullmatch(r"([A-Z]+)(\d+)", r["id"])
        if m:
            prefix.setdefault(r["category"], m.group(1))
            top[r["category"]] = max(top.get(r["category"], 0), int(m.group(2)))
    out = {}
    for cat in categories_wanted:
        top[cat] = top.get(cat, 0) + 1
        out.setdefault(cat, []).append(f"{prefix[cat]}{top[cat]}")
    return out


def committed_form(candidate, new_id):
    """What goes into requests.json: id, category, holdout, turns (message + expect without TODO). No provenance."""
    return {"id": new_id, "category": candidate["category"], "holdout": bool(candidate.get("holdout")),
            "turns": [{"message": t["message"], "expect": {k: v for k, v in t["expect"].items() if k != "TODO"}}
                      for t in candidate["turns"]]}


def format_request(r):
    """One request in requests.json's hand-made layout (one line per message and per expect)."""
    head = (f'    {{"id": {json.dumps(r["id"])}, "category": {json.dumps(r["category"])}, '
            f'"holdout": {json.dumps(r["holdout"])}, "turns": [')
    turns = [f'      {{"message": {json.dumps(t["message"], ensure_ascii=False)},\n'
             f'       "expect": {json.dumps(t["expect"], ensure_ascii=False)}}}' for t in r["turns"]]
    return head + "\n" + ",\n".join(turns) + "]}"


def append_requests(text, new_requests):
    """requests.json text (\\n newlines) with `new_requests` appended to its list, layout of the rest unchanged."""
    tail = "\n  ]\n}"
    at = text.rstrip().rfind(tail)
    if at < 0 or not text.rstrip().endswith(tail):
        raise ValueError("requests.json does not end with its usual '\\n  ]\\n}': add the cases by hand")
    out = text[:at] + ",\n" + ",\n".join(format_request(r) for r in new_requests) + text[at:]
    before, after = json.loads(text)["requests"], json.loads(out)["requests"]
    assert after[:len(before)] == before and after[len(before):] == new_requests
    return out


def plan_promotion(candidates, requests, wanted):
    """(candidates to promote, their committed forms) or raises ValueError listing every problem. `wanted`: candidate
    ids or turn ids."""
    by_key = {}
    for c in candidates:
        by_key[c["id"]] = c
        by_key[c.get("provenance", {}).get("turn_id")] = c
    categories = {r["category"] for r in requests}
    picked, problems = [], []
    for key in wanted:
        c = by_key.get(key)
        if c is None:
            problems.append(f"{key}: no such candidate")
            continue
        problems += [f"{key}: {p}" for p in label_problems(c, categories)]
        picked.append(c)
    if problems:
        raise ValueError("\n".join(problems))
    ids = next_ids(requests, [c["category"] for c in picked])
    forms = [committed_form(c, ids[c["category"]].pop(0)) for c in picked]
    return picked, forms


# ---------------- files ---------------------------------------------------------------------------------------------

def read_text_keep_newlines(path):
    raw = Path(path).read_bytes()
    newline = "\r\n" if b"\r\n" in raw else "\n"
    return raw.decode("utf-8").replace("\r\n", "\n"), newline


def load_candidates(path):
    if path is None or not Path(path).exists():
        return {"about": "Candidate eval cases from 👎 / errored chat turns (scripts/chat_triage.py, D45). Gitignored: "
                         "holds visitor messages and comments. Label `expect`, delete TODO, then --promote.",
                "requests": []}
    return json.loads(Path(path).read_text(encoding="utf-8"))


def save_candidates(path, doc):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(doc, indent=1, ensure_ascii=False), encoding="utf-8")


def load_rows(days, sample):
    today = datetime.now(timezone.utc).date()
    if sample:
        import chat_dashboard
        return chat_dashboard.sample_rows(days, today)
    try:
        from dotenv import load_dotenv
        load_dotenv(ROOT / ".env")
    except ImportError:
        pass
    if not telemetry._conn_str():
        sys.exit("AZURE_STORAGE_CONNECTION_STRING is not set (environment or .env). Try --sample.")
    start = (today - timedelta(days=days - 1)).isoformat()
    return (telemetry.read_since(telemetry.TURNS_TABLE, start), telemetry.read_since(telemetry.FEEDBACK_TABLE, start),
            telemetry.read_since(telemetry.CONTENT_TABLE, start))


def cmd_collect(args):
    out_path = SAMPLE_OUTPUT if args.sample else OUTPUT
    turns, feedback, contents = load_rows(args.days, args.sample)
    # Sample rows get new random turn ids each run, so dedupe cannot apply: the sample file starts fresh every time.
    doc = load_candidates(None if args.sample else out_path)
    requests = json.loads(REQUESTS.read_text(encoding="utf-8"))["requests"]
    known_ids = {c.get("provenance", {}).get("turn_id") for c in doc["requests"]}
    known_chains = {tuple(t["message"] for t in r["turns"]) for r in requests}
    new, skipped = build_candidates(turns, feedback, contents, known_ids, known_chains)
    doc["requests"] += new
    save_candidates(out_path, doc)
    print(f"{len(select_flagged(turns, feedback))} 👎/errored turns in {args.days} days; {len(new)} new candidates "
          f"({sum(len(c['turns']) > 1 for c in new)} chains); skipped {skipped or 'none'}")
    for c in new:
        p = c["provenance"]
        why = p["error_type"] or ("👎 " + ",".join(p["reasons"])).strip()
        print(f"  {c['id']}  {p['date']}  {c['category']:13s} {len(c['turns'])} turn(s)  {why}")
    print(f"-> {out_path} ({len(doc['requests'])} candidates in all). Label `expect`, delete TODO, then --promote.")


def cmd_promote(args):
    if args.sample:
        sys.exit("--promote works on the real candidates file only (sample rows must never reach requests.json)")
    doc = load_candidates(OUTPUT)
    text, newline = read_text_keep_newlines(REQUESTS)
    requests = json.loads(text)["requests"]
    try:
        picked, forms = plan_promotion(doc["requests"], requests, [w.strip() for w in args.promote.split(",") if w.strip()])
    except ValueError as exc:
        sys.exit(f"nothing promoted:\n{exc}")
    print("These messages will be committed to requests.json (already scrubbed of emails and phone numbers; check for "
          "anything else personal):")
    for c, form in zip(picked, forms):
        print(f"\n{form['id']} ({form['category']}{', holdout' if form['holdout'] else ''}) from {c['id']}:")
        for t in form["turns"]:
            print(f"  > {t['message']}\n    expect {json.dumps(t['expect'], ensure_ascii=False)}")
    if not args.yes and input("\nWrite them? [y/N] ").strip().lower() != "y":
        sys.exit("nothing written")
    new_text = append_requests(text, forms)
    with open(REQUESTS, "w", encoding="utf-8", newline=newline) as handle:
        handle.write(new_text)
    for c, form in zip(picked, forms):
        c["promoted_as"] = form["id"]
    save_candidates(OUTPUT, doc)
    print(f"promoted {', '.join(f['id'] for f in forms)} -> {REQUESTS.relative_to(ROOT)}. Commit it; the CI subset "
          f"(redfin.search.eval.ci.CI_IDS) is unchanged unless you add the ids there and refresh the baseline.")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--days", type=int, default=14, help="how many days back, today included (default 14)")
    parser.add_argument("--sample", action="store_true", help="the dashboard's fake rows instead of Azure")
    parser.add_argument("--promote", help="comma-separated candidate ids (cand-xxxxxxxx) or turn ids to move into "
                                          "requests.json")
    parser.add_argument("--yes", action="store_true", help="with --promote: do not ask before writing")
    args = parser.parse_args(argv)
    if args.days < 1:
        parser.error("--days must be at least 1")
    (cmd_promote if args.promote else cmd_collect)(args)


if __name__ == "__main__":
    main()
