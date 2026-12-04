"""The saved searches' Azure tables (same storage account as the accounts).

    savedsearches   PK user id,   RK search id   name, kind, criteria (JSON), prompt, version, and the last run's counts
    searchmatches   PK search id, RK MLS         rank, quote, reason, first_seen, last_seen (the current set)
    searchranked    PK search id, RK MLS         the verdict cache: text_hash, match, quote, reason, since (a prompt
                                                 search with wishes only)
    searchspend     PK "spend",   RK Ottawa day  usd: what the daily job has spent today

`SavedStore(get_table)` takes a function name -> TableClient: the web app passes its accounts store's (in memory with
no connection string), the daily job `azure_get_table`. No module here needs Flask, pandas or the model.
"""
import json
import threading

from azure.core.exceptions import HttpResponseError, ResourceNotFoundError

SEARCHES, MATCHES, RANKED, SPEND = "savedsearches", "searchmatches", "searchranked", "searchspend"
TABLES = (SEARCHES, MATCHES, RANKED, SPEND)
SEARCH_PARTITIONS = (MATCHES, RANKED)       # tables whose PartitionKey is a search id: emptied with the search
SPEND_PK = "spend"
BATCH_MAX = 100                             # a table transaction takes 100 operations of one partition


def azure_get_table(conn_str):
    """name -> TableClient, creating the table on first use."""
    from azure.data.tables import TableServiceClient
    service = TableServiceClient.from_connection_string(conn_str)
    clients, lock = {}, threading.Lock()

    def get(name):
        with lock:
            if name not in clients:
                service.create_table_if_not_exists(name)
                clients[name] = service.get_table_client(name)
            return clients[name]
    return get


def _replace_mode():
    from azure.data.tables import UpdateMode
    return {"mode": UpdateMode.REPLACE}


def _search(row):
    """A table row -> the search dict the code uses (criteria parsed)."""
    if row is None:
        return None
    out = dict(row)
    out["id"], out["user_id"] = row["RowKey"], row["PartitionKey"]
    try:
        out["criteria"] = json.loads(row.get("criteria") or "{}")
    except (TypeError, ValueError):
        out["criteria"] = {}
    out["version"] = int(row.get("version") or 1)
    return out


class SavedStore:
    def __init__(self, get_table):
        self.table = get_table

    def _partition(self, name, pk):
        try:
            return [dict(r) for r in self.table(name).query_entities("PartitionKey eq @pk", parameters={"pk": pk})]
        except ResourceNotFoundError:
            return []

    def _get(self, name, pk, rk):
        try:
            return dict(self.table(name).get_entity(pk, rk))
        except ResourceNotFoundError:
            return None

    def _delete(self, name, pk, rk):
        try:
            self.table(name).delete_entity(pk, rk)
        except ResourceNotFoundError:
            pass

    def _write(self, name, upserts=(), deletes=()):
        """Upserts (whole rows) and deletes of ONE partition, 100 a transaction."""
        operations = [("upsert", entity, _replace_mode()) for entity in upserts]
        operations += [("delete", {"PartitionKey": pk, "RowKey": rk}) for pk, rk in deletes]
        for start in range(0, len(operations), BATCH_MAX):
            batch = operations[start:start + BATCH_MAX]
            try:
                self.table(name).submit_transaction(batch)
            except HttpResponseError:      # all or nothing: one row gone meanwhile (web app and job) fails the batch
                for operation in batch:
                    if operation[0] == "delete":
                        self._delete(name, operation[1]["PartitionKey"], operation[1]["RowKey"])
                    else:
                        self.table(name).upsert_entity(operation[1], **operation[2])

    # ---- searches --------------------------------------------------------------------------------------------------
    def searches(self, user_id):
        """The user's searches, oldest first."""
        rows = self._partition(SEARCHES, user_id)
        return [_search(r) for r in sorted(rows, key=lambda r: (str(r.get("created_at") or ""), r["RowKey"]))]

    def search(self, user_id, search_id):
        return _search(self._get(SEARCHES, user_id, search_id))

    def all_searches(self):
        try:
            rows = [dict(r) for r in self.table(SEARCHES).list_entities()]
        except ResourceNotFoundError:
            return []
        return [_search(r) for r in sorted(rows, key=lambda r: (str(r.get("created_at") or ""), r["RowKey"]))]

    def put_search(self, search):
        entity = {k: v for k, v in search.items() if k not in ("id", "user_id", "criteria") and v is not None}
        entity.update(PartitionKey=search["user_id"], RowKey=search["id"],
                      criteria=json.dumps(search["criteria"], separators=(",", ":")))
        self.table(SEARCHES).upsert_entity(entity, **_replace_mode())

    def delete_search(self, user_id, search_id):
        """The matches and the cache first, so a failure half way leaves a search row to delete again."""
        self.purge_results(search_id)
        self._delete(SEARCHES, user_id, search_id)

    def delete_user(self, user_id):
        for search in self.searches(user_id):
            self.delete_search(user_id, search["id"])

    def purge_results(self, search_id):
        for name in SEARCH_PARTITIONS:
            self._write(name, deletes=[(search_id, r["RowKey"]) for r in self._partition(name, search_id)])

    def user_ids(self):
        """The ids of every account (app/accounts.py: table users, PartitionKey user). Read only."""
        return {r["RowKey"] for r in self._partition("users", "user")}

    # ---- matches and the verdict cache -----------------------------------------------------------------------------
    def matches(self, search_id):
        """{mls: row}."""
        return {r["RowKey"]: r for r in self._partition(MATCHES, search_id)}

    def replace_matches(self, search_id, rows):
        """The current set is exactly `rows` afterwards ({mls: fields})."""
        old = [mls for mls in self.matches(search_id) if mls not in rows]
        self._write(MATCHES, upserts=[{**fields, "PartitionKey": search_id, "RowKey": mls}
                                      for mls, fields in rows.items()],
                    deletes=[(search_id, mls) for mls in old])

    def ranked(self, search_id):
        return {r["RowKey"]: r for r in self._partition(RANKED, search_id)}

    def put_ranked(self, search_id, rows):
        self._write(RANKED, upserts=[{**{k: v for k, v in fields.items() if v is not None},
                                      "PartitionKey": search_id, "RowKey": mls} for mls, fields in rows.items()])

    # ---- the daily job's spend -------------------------------------------------------------------------------------
    def spent(self, day):
        row = self._get(SPEND, SPEND_PK, day)
        return float(row.get("usd") or 0.0) if row else 0.0

    def set_spent(self, day, usd):
        self.table(SPEND).upsert_entity({"PartitionKey": SPEND_PK, "RowKey": day, "usd": float(usd)},
                                        **_replace_mode())
