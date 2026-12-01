"""The only module that calls the Anthropic API: one structured-output call, its cost, and the local spend ledger.

Every call goes through `LLM.call`, which
  - refuses to run once the ledger total reaches the budget (SEARCH_BUDGET_USD, default 5: the build-and-test budget),
  - asks for JSON with `output_config.format` (no forced tool_choice), parses it, and
  - records model, purpose, prompt_version, tokens and cost (from response.usage) in a gitignored JSONL ledger. Never
    the message text.

The client is injected (anything with `.messages.create(**kwargs)`), so tests pass a fake and make no network call.
`ANTHROPIC_API_KEY` is read by the SDK from the environment (.env at the repo root, loaded by redfin.config); this
module never reads, prints or logs it.
"""
import hashlib
import json
import os
import threading
import time
from pathlib import Path

from redfin import config

HAIKU = "claude-haiku-5-5"
SONNET = "claude-sonnet-5-5"
OPUS = "claude-opus-5-5"

# $ per million tokens (input, output), Claude API reference cached 2026-11-03. Cache writes 1.25x input, reads 0.1x;
# Batch API halves everything. Haiku's price is for prompts up to 100k tokens, far above what a search sends.
PRICES = {HAIKU: (0.10, 0.50), SONNET: (2.00, 10.00), OPUS: (4.00, 20.00)}

LEDGER_FILE = Path(os.getenv("SEARCH_LEDGER_FILE") or config.PROJECT_DIR / "data" / "search_ledger.jsonl")
BUDGET_USD = float(os.getenv("SEARCH_BUDGET_USD", "5"))


def prompt_version(system, schema):
    """12 hex characters naming one prompt: sha256 of the system prompt + the schema (keys sorted). Any edit to either
    gives a new version, so the chat telemetry can compare answers before and after a prompt change (D44)."""
    material = system + json.dumps(schema, sort_keys=True)
    return hashlib.sha256(material.encode("utf-8")).hexdigest()[:12]


_PROMPTS = {}          # purpose -> (version, the system string it was computed from)


def register_prompt(purpose, system, schema):
    """Called once at import by criteria / rerank / answer. Returns the version."""
    version = prompt_version(system, schema)
    _PROMPTS[purpose] = (version, system)
    return version


def prompt_versions():
    """{purpose: version} of every registered prompt."""
    return {purpose: version for purpose, (version, _) in _PROMPTS.items()}


def _version_for(purpose, system, schema):
    registered = _PROMPTS.get(purpose)
    if registered and registered[1] is system:
        return registered[0]
    return prompt_version(system, schema)      # a caller with its own prompt (tests, experiments)


class BudgetExceeded(RuntimeError):
    pass


class ModelOutputError(RuntimeError):
    """The model stopped without usable JSON (refusal, max_tokens, or text that does not parse)."""


def usage_cost(model, usage, batch=False):
    """Dollars for one response's usage (an object or dict with the four token fields)."""
    get = (lambda k: (usage.get(k) if isinstance(usage, dict) else getattr(usage, k, 0)) or 0)
    p_in, p_out = PRICES[model]
    dollars = (get("input_tokens") * p_in + get("cache_creation_input_tokens") * p_in * 1.25
               + get("cache_read_input_tokens") * p_in * 0.10 + get("output_tokens") * p_out) / 1e6
    return dollars * (0.5 if batch else 1.0)


def usage_dict(usage):
    get = (lambda k: (usage.get(k) if isinstance(usage, dict) else getattr(usage, k, 0)) or 0)
    return {k: int(get(k)) for k in ("input_tokens", "output_tokens", "cache_creation_input_tokens",
                                     "cache_read_input_tokens")}


class Ledger:
    """Append-only JSONL of what each call cost. Thread-safe within a process."""

    def __init__(self, path=LEDGER_FILE):
        self.path = Path(path) if path else None
        self._lock = threading.Lock()
        self._memory = []          # used when path is None (tests)

    def entries(self):
        if self.path is None:
            return list(self._memory)
        if not self.path.exists():
            return []
        with open(self.path, encoding="utf-8") as handle:
            return [json.loads(line) for line in handle if line.strip()]

    def total(self):
        return round(sum(e.get("usd", 0.0) for e in self.entries()), 6)

    def add(self, entry):
        with self._lock:
            if self.path is None:
                self._memory.append(entry)
                return
            self.path.parent.mkdir(parents=True, exist_ok=True)
            with open(self.path, "a", encoding="utf-8") as handle:
                handle.write(json.dumps(entry) + "\n")


class LLM:
    """`call(...)` -> (parsed JSON, record). `run_id` groups the calls of one CLI or eval run in the ledger."""

    def __init__(self, client, ledger=None, budget_usd=BUDGET_USD, run_id=None):
        self.client = client
        self.ledger = ledger if ledger is not None else Ledger()
        self.budget_usd = budget_usd
        self.run_id = run_id

    def call(self, *, model, purpose, system, user, schema, max_tokens=4000, effort="low", route=None):
        spent = self.ledger.total()
        if spent >= self.budget_usd:
            raise BudgetExceeded(f"ledger total ${spent:.4f} has reached the ${self.budget_usd:.2f} budget")
        started = time.perf_counter()
        response = self.client.messages.create(
            model=model,
            max_tokens=max_tokens,
            system=[{"type": "text", "text": system, "cache_control": {"type": "ephemeral"}}],
            messages=[{"role": "user", "content": user}],
            output_config={"effort": effort, "format": {"type": "json_schema", "schema": schema}},
        )
        seconds = time.perf_counter() - started
        usage = usage_dict(response.usage)
        record = {"run": self.run_id, "purpose": purpose, "route": route, "model": model,
                  "prompt_version": _version_for(purpose, system, schema), **usage,
                  "usd": round(usage_cost(model, usage), 6), "seconds": round(seconds, 2),
                  "stop_reason": getattr(response, "stop_reason", None)}
        self.ledger.add(record)
        if record["stop_reason"] in ("refusal", "max_tokens"):
            raise ModelOutputError(f"{purpose}: stopped with {record['stop_reason']}")
        text = next((b.text for b in response.content if getattr(b, "type", None) == "text"), None)
        try:
            return json.loads(text), record
        except (TypeError, json.JSONDecodeError) as exc:
            raise ModelOutputError(f"{purpose}: response was not JSON") from exc


    def log_turn(self, result):
        """One summary line per turn: route, cost, latency, returned MLS numbers (never the message). Its dollars are
        under `turn_usd`, so `total()` does not count them twice."""
        self.ledger.add({"run": self.run_id, "purpose": "turn", "route": result.get("route"),
                         "cached": result.get("cached"), "turn_usd": result.get("cost_usd", 0.0),
                         "seconds": result.get("seconds"), "calls": len(result.get("usage") or []),
                         "mls": [r["mls"] for r in result.get("results") or []]})


def make_client():
    """The real SDK client. Imported here so the package (and its tests) work without `anthropic` installed."""
    import anthropic
    return anthropic.Anthropic(max_retries=2, timeout=60.0)
