"""Listing search from the terminal, over a gitignored local copy of the silver tables.

    python -m redfin.search.cli pull                                  # copy the tables from redfin-data (no API)
    python -m redfin.search.cli filters '{"max_price": 650000, "beds_min": 3, "garage": true}'   # no API, $0
    python -m redfin.search.cli estimate "3 bed townhouse under 600k with a renovated kitchen"    # no API: token guess
    python -m redfin.search.cli ask "3 bed townhouse under 600k with a renovated kitchen" --allow-api
    python -m redfin.search.cli batch requests.txt --allow-api --max-usd 0.10     # one message per line
    python -m redfin.search.cli ledger                                # spend so far

Nothing calls the Anthropic API without --allow-api. The ledger (redfin/data/search_ledger.jsonl, gitignored) refuses
calls past SEARCH_BUDGET_USD ($5); --max-usd stops a run once it has spent that much.
"""
import argparse
import json
import sys
import uuid
from collections import defaultdict

from redfin.search import criteria, data, engine, llm
from redfin.search.rerank import SHORTLIST_SIZE

TOKENS_PER_CHAR = 0.25          # rough English average; the real figure comes from response.usage
CRITERIA_TOKENS = (1900, 350)   # (input, output incl. thinking) guess for one criteria call
RERANK_FIXED = (700, 900)


def estimate_turn(corpus, model=llm.HAIKU):
    """(criteria $, rerank $) for one turn, from the median card size. A guess, printed before any spend."""
    sample = corpus.cards[::20] if corpus.map == "sold" else corpus.cards        # sold cards render on demand
    card_tokens = sorted(len(c) * TOKENS_PER_CHAR for c in sample)[len(sample) // 2]
    rerank_in = RERANK_FIXED[0] + SHORTLIST_SIZE * card_tokens
    crit = llm.usage_cost(llm.HAIKU, {"input_tokens": CRITERIA_TOKENS[0], "output_tokens": CRITERIA_TOKENS[1]})
    rer = llm.usage_cost(model, {"input_tokens": rerank_in, "output_tokens": RERANK_FIXED[1]})
    return crit, rer, card_tokens


def print_result(out):
    print(f"\nroute: {out['route']}{' (cached)' if out.get('cached') else ''} | cost ${out.get('cost_usd', 0):.5f} | "
          f"{out.get('seconds', 0):.1f}s")
    if out.get("question"):
        print("question:", out["question"])
    if out.get("summary"):
        print(out["summary"])
    if out.get("stats"):
        print("stats:", out["stats"])
    for note in out.get("notes") or []:
        print("note:", note)
    for item in out["results"]:
        price = f"${item['list_price']:,.0f}" if item.get("list_price") else "?"
        print(f"  {item['rank']}. {item['address']} | {price} | MLS {item['mls']} | {item['url']}")
        if item.get("quote"):
            print(f"     \"{item['quote']}\"")
        print(f"     {item['reason']} [{item['reason_source']}]")
    if out.get("issues") and any(out["issues"].values()):
        print("verifier:", {k: v for k, v in out["issues"].items() if v})
    for rec in out.get("usage") or []:
        print(f"  call {rec['purpose']}: {rec['model']} in {rec['input_tokens']} (cache r/w "
              f"{rec['cache_read_input_tokens']}/{rec['cache_creation_input_tokens']}) out {rec['output_tokens']} "
              f"${rec['usd']:.5f} {rec['seconds']}s")


def cmd_pull(args):
    tables = data.azure_tables()
    data.LOCAL_DIR.mkdir(parents=True, exist_ok=True)
    for key, blob in data.BLOBS.items():
        path = data.LOCAL_DIR / data.local_name(blob)
        tables[key].to_parquet(path, index=False)
        print(f"{blob}: {len(tables[key])} rows -> {path}")
    if "sold" in tables:
        path = data.LOCAL_DIR / data.SOLD_LOCAL
        tables["sold"].to_parquet(path, index=False)
        print(f"silver/*listed_properties.parquet: {len(tables['sold'])} rows -> {path}")
    from redfin.storage import azure_store
    for key, blob in data.SOLD_BLOBS.items():                 # the sold chat's detail tables (D48)
        table = azure_store.read_parquet(blob)
        path = data.LOCAL_DIR / data.local_name(blob)
        table.to_parquet(path, index=False)
        print(f"{blob}: {len(table)} rows -> {path}")


def cmd_filters(args):
    corpus = data.CorpusLoader(data.local_tables).get()
    state = criteria.normalise(json.loads(args.state))
    print_result(engine.search(corpus, state))


def cmd_estimate(args):
    corpus = data.CorpusLoader(data.local_tables).get()
    crit, rer, card = estimate_turn(corpus, args.rerank_model)
    print(f"median card ~{card:.0f} tokens. Per turn: criteria ~${crit:.5f}; rerank ({SHORTLIST_SIZE} cards, "
          f"{args.rerank_model}) ~${rer:.5f}; rerank route total ~${crit + rer:.5f}; other routes ~${crit:.5f}.")


def _run(messages, args):
    if not args.allow_api:
        sys.exit("refusing to call the Anthropic API without --allow-api")
    corpus = data.CorpusLoader(data.local_tables).get()
    model_client = llm.LLM(llm.make_client(), run_id=args.run_id or uuid.uuid4().hex[:8])
    cache = engine.ResultCache()
    spent, by_route = 0.0, defaultdict(list)
    print(f"ledger before: ${model_client.ledger.total():.5f} of ${model_client.budget_usd:.2f}; run {model_client.run_id}")
    for message in messages:
        if spent >= args.max_usd:
            print(f"stopping: this run spent ${spent:.5f} >= --max-usd {args.max_usd}")
            break
        print(f"\n>>> {message}")
        out = engine.run_turn(corpus, model_client, message, cache=cache, rerank_model=args.rerank_model)
        print_result(out)
        spent += out["cost_usd"]
        by_route[out["route"]].append(out)
    print("\n=== cost per route ===")
    for name, outs in sorted(by_route.items()):
        costs = [o["cost_usd"] for o in outs]
        secs = [o["seconds"] for o in outs]
        print(f"{name:13s} n={len(outs):2d}  mean ${sum(costs) / len(costs):.5f}  max ${max(costs):.5f}  "
              f"mean {sum(secs) / len(secs):.1f}s")
    print(f"run total ${spent:.5f}; ledger total ${model_client.ledger.total():.5f}")


def cmd_ask(args):
    _run([args.message], args)


def cmd_batch(args):
    with open(args.file, encoding="utf-8") as handle:
        messages = [line.strip() for line in handle if line.strip() and not line.startswith("#")]
    _run(messages, args)


def cmd_ledger(args):
    ledger = llm.Ledger()
    entries = ledger.entries()
    calls = [e for e in entries if "usd" in e]
    by = defaultdict(lambda: [0, 0.0])
    for e in calls:
        by[(e["purpose"], e["model"])][0] += 1
        by[(e["purpose"], e["model"])][1] += e["usd"]
    for (purpose, model), (n, usd) in sorted(by.items()):
        print(f"{purpose:10s} {model:20s} {n:4d} calls  ${usd:.5f}")
    print(f"total ${ledger.total():.5f} of ${llm.BUDGET_USD:.2f}")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("pull").set_defaults(func=cmd_pull)
    p = sub.add_parser("filters")
    p.add_argument("state", help="a search state as JSON (missing keys = not set)")
    p.set_defaults(func=cmd_filters)
    p = sub.add_parser("estimate")
    p.add_argument("message", nargs="?")
    p.add_argument("--rerank-model", default=llm.HAIKU)
    p.set_defaults(func=cmd_estimate)
    for name, func in (("ask", cmd_ask), ("batch", cmd_batch)):
        p = sub.add_parser(name)
        p.add_argument("message" if name == "ask" else "file")
        p.add_argument("--allow-api", action="store_true", help="required: this spends API credit")
        p.add_argument("--max-usd", type=float, default=0.25, help="stop the run after this much spend")
        p.add_argument("--rerank-model", default=llm.HAIKU, choices=[llm.HAIKU, llm.SONNET])
        p.add_argument("--run-id")
        p.set_defaults(func=func)
    sub.add_parser("ledger").set_defaults(func=cmd_ledger)
    args = parser.parse_args(argv)
    args.func(args)


if __name__ == "__main__":
    main()
