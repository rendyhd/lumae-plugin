"""Exclude from Keep playing: one list per principal and catalogue (Lumae KX.10).

The list names the songs Lumae never picks on its own; they still play when a
person chooses them. The app owns what the list means: the plugin stores it as
sent (unknown keys kept), never evaluates a rule and never builds or edits a
list itself. There is one list per scope, so there is no id, no feed and no
delete: an empty list is a list.

Beside the list a scope holds one resolved set: the track ids one client
worked out from the list against its own library, for a client that cannot
evaluate every rule (Lumae Radio). It names the list revision it was worked
out from, and a write to the list leaves it alone, so a reader knows it is out
of date when the two revisions differ.

Like Vibes (``vibes.py``), the record carries a revision: a write names the
revision it was based on and a stale one is refused with the current record.
A scope row lock serializes writes and receipts in the same transaction.
Contract: ``docs/contracts/LUMAE_SYNC_CONTRACT.md``, "Exclude from Keep
playing".
"""
import hashlib
import json
import math
from flask import jsonify, request
from plugin.api import get_db, table
from . import migrations
from .collection_manager import current_principal, require_collections_enabled

PICK_EXCLUSIONS_SCHEMA_VERSION = 1
LIST_VERSION = 1
MATCH_MODES = ("any", "all")
MAX_LIST_BYTES = 262_144
MAX_REQUEST_BYTES = 2 * MAX_LIST_BYTES
MAX_RULES = 200
MAX_TRACK_IDS = 4_096
MAX_TRACK_ID_CHARS = 256
MAX_RESOLVED_IDS = 100_000
MAX_RESOLVED_REQUEST_BYTES = 4_194_304
RESOLVED_PAGE = 5_000
# Receipts are kept like Vibe receipts: a retry with the same mutation id
# after this age is no longer recognised and is checked by revision instead.
RECEIPT_RETENTION_DAYS = 30
RETENTION_BATCH_ROWS = 5_000
RETENTION_MAX_BATCHES = 20


def migrate_pick_exclusions(db):
    with db.cursor() as cur:
        cur.execute(f"""CREATE TABLE IF NOT EXISTS {table('pick_exclusion_scopes')} (
            principal TEXT NOT NULL, catalog_id TEXT NOT NULL,
            PRIMARY KEY (principal, catalog_id))""")
        cur.execute(f"""CREATE TABLE IF NOT EXISTS {table('pick_exclusion_records')} (
            principal TEXT NOT NULL, catalog_id TEXT NOT NULL,
            revision BIGINT NOT NULL, value JSONB NOT NULL,
            PRIMARY KEY (principal, catalog_id))""")
        # track_ids is sorted here, by code point, before it is stored: the
        # order never depends on the database's collation.
        cur.execute(f"""CREATE TABLE IF NOT EXISTS {table('pick_exclusion_resolved')} (
            principal TEXT NOT NULL, catalog_id TEXT NOT NULL,
            summary JSONB NOT NULL, track_ids TEXT[] NOT NULL,
            PRIMARY KEY (principal, catalog_id))""")
        cur.execute(f"""CREATE TABLE IF NOT EXISTS {table('pick_exclusion_mutations')} (
            principal TEXT NOT NULL, catalog_id TEXT NOT NULL, id TEXT NOT NULL,
            response JSONB NOT NULL, request_fingerprint TEXT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL,
            PRIMARY KEY (principal, catalog_id, id))""")
        migrations.ensure_index(cur, f"""CREATE INDEX IF NOT EXISTS lumae_pick_exclusion_mutations_created_idx
            ON {table('pick_exclusion_mutations')} (created_at)""")


def capability(enabled, scope):
    return {
        "schema_version": PICK_EXCLUSIONS_SCHEMA_VERSION,
        "enabled": enabled,
        "scope": scope,
        "max_list_bytes": MAX_LIST_BYTES,
        "max_track_ids": MAX_TRACK_IDS,
        "max_resolved_ids": MAX_RESOLVED_IDS,
        "resolved_page": RESOLVED_PAGE,
    }


def _text(value, name, maximum=512):
    if not isinstance(value, str) or not value or len(value) > maximum or "\x00" in value:
        raise ValueError(f"Invalid {name}")
    return value


def _timestamp(value, name):
    try:
        valid = (not isinstance(value, bool) and isinstance(value, (int, float))
                 and math.isfinite(value) and value >= 0)
    except OverflowError:  # an integer too large to be a time
        valid = False
    if not valid:
        raise ValueError(f"Invalid {name}")
    return value


def _revision(value, name):
    if type(value) is not int or value < 0:
        raise ValueError(f"Invalid {name}")
    return value


def _track_ids(value, name, maximum):
    """A list of distinct track ids, each 1 to 256 characters."""
    if not isinstance(value, list):
        raise ValueError(f"Invalid {name}")
    if len(value) > maximum:
        raise ValueError(f"Too many {name}")
    for item in value:
        if not isinstance(item, str) or not item or len(item) > MAX_TRACK_ID_CHARS or "\x00" in item:
            raise ValueError(f"Invalid track id in {name}")
    if len(set(value)) != len(value):
        raise ValueError(f"Duplicate track id in {name}")
    return value


def _has_nul(value):
    """PostgreSQL cannot store a NUL character in text or jsonb."""
    if isinstance(value, str):
        return "\x00" in value
    if isinstance(value, list):
        return any(_has_nul(item) for item in value)
    if isinstance(value, dict):
        return any("\x00" in key or _has_nul(item) for key, item in value.items())
    return False


def _canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def validate_list(value):
    if not isinstance(value, dict):
        raise ValueError("Invalid list")
    if type(value.get("version")) is not int or value["version"] != LIST_VERSION:
        raise ValueError("Invalid list version")
    if value.get("matchMode") not in MATCH_MODES:
        raise ValueError("Invalid match mode")
    rules = value.get("rules")
    if not isinstance(rules, list) or any(not isinstance(rule, dict) for rule in rules):
        raise ValueError("Invalid rules")
    if len(rules) > MAX_RULES:
        raise ValueError("Too many rules")
    _track_ids(value.get("addedTrackIds"), "added track ids", MAX_TRACK_IDS)
    _track_ids(value.get("allowedTrackIds"), "allowed track ids", MAX_TRACK_IDS)
    _timestamp(value.get("updatedAt"), "update time")
    if len(_canonical(value).encode("utf-8")) > MAX_LIST_BYTES:
        raise ValueError("List is too large")
    return value


def validate_mutation(body):
    if not isinstance(body, dict):
        raise ValueError("Expected a mutation object")
    _text(body.get("id"), "mutation id", 200)
    _revision(body.get("baseRevision"), "revision")
    validate_list(body.get("list"))
    try:  # NaN or Infinity anywhere would fail in jsonb: a 400, not a 500
        json.dumps(body, allow_nan=False)
    except ValueError:
        raise ValueError("Numbers must be finite") from None
    if _has_nul(body):
        raise ValueError("Text must not hold a NUL character")
    return body


def resolved_digest(track_ids):
    """Lowercase SHA-256 of the ids sorted by code point and joined with a newline."""
    return hashlib.sha256("\n".join(sorted(track_ids)).encode("utf-8")).hexdigest()


def _resolved(list_revision, resolved_at, track_ids):
    """``(summary, ids)`` with the ids sorted ascending by code point."""
    ids = sorted(track_ids)
    summary = {"listRevision": list_revision, "resolvedAt": resolved_at,
               "count": len(ids), "digest": resolved_digest(ids)}
    return summary, ids


def validate_resolved(body):
    """The checked upload as ``(summary, sorted ids)``."""
    if not isinstance(body, dict):
        raise ValueError("Expected a resolved set object")
    list_revision = _revision(body.get("listRevision"), "list revision")
    resolved_at = _timestamp(body.get("resolvedAt"), "resolved time")
    track_ids = _track_ids(body.get("trackIds"), "track ids", MAX_RESOLVED_IDS)
    return _resolved(list_revision, resolved_at, track_ids)


def request_fingerprint(body):
    """SHA-256 of the canonical mutation body; the receipt key is its ``id``."""
    return hashlib.sha256(_canonical(body).encode("utf-8")).hexdigest()


def _lock_scopes(cur, scopes):
    """Lock scopes in (principal, catalogue) order, creating missing rows, as Vibes do."""
    for scope in sorted(set(scopes)):
        cur.execute(f"INSERT INTO {table('pick_exclusion_scopes')} (principal,catalog_id) VALUES (%s,%s) ON CONFLICT DO NOTHING", scope)
        cur.execute(f"SELECT principal FROM {table('pick_exclusion_scopes')} WHERE principal=%s AND catalog_id=%s FOR UPDATE", scope)


def _record(revision, value):
    return {"revision": revision, "list": value}


def _current(cur, scope):
    cur.execute(f"SELECT revision,value FROM {table('pick_exclusion_records')} WHERE principal=%s AND catalog_id=%s", scope)
    return cur.fetchone()


def apply_mutation(cur, scope, body):
    """Called with the scope locked. No commit here: data and receipt are atomic.

    The resolved set is left as it is: its ``listRevision`` no longer equals
    the record's revision, which is how a reader knows it is out of date.
    """
    row = _current(cur, scope)
    current = row[0] if row else 0
    if current != body["baseRevision"]:
        return {"error": "pick_exclusions_conflict", "record": _record(*row) if row else None}, 409
    revision = current + 1
    cur.execute(f"""INSERT INTO {table('pick_exclusion_records')} (principal,catalog_id,revision,value)
        VALUES (%s,%s,%s,%s::jsonb)
        ON CONFLICT(principal,catalog_id) DO UPDATE
        SET revision=excluded.revision,value=excluded.value""",
        (*scope, revision, json.dumps(body["list"])))
    return {"record": _record(revision, body["list"])}, 200


def apply_resolved(cur, scope, summary, track_ids):
    """Called with the scope locked: replace the scope's resolved set as a whole."""
    row = _current(cur, scope)
    current = row[0] if row else 0
    if row is None or current != summary["listRevision"]:
        return {"error": "pick_exclusions_resolved_stale", "revision": current}, 409
    cur.execute(f"""INSERT INTO {table('pick_exclusion_resolved')} (principal,catalog_id,summary,track_ids)
        VALUES (%s,%s,%s::jsonb,%s::text[])
        ON CONFLICT(principal,catalog_id) DO UPDATE
        SET summary=excluded.summary,track_ids=excluded.track_ids""",
        (*scope, json.dumps(summary), track_ids))
    return {"resolved": summary}, 200


def _distinct(values):
    return list(dict.fromkeys(values))


def _rekey_list(value, mapping):
    """The list with exact old ids replaced. Two old ids may become one new
    id, so the two id lists are made distinct again (first place kept)."""
    from .provider_identity_rekey import _replace_exact
    rewritten = _replace_exact(value, mapping)
    if isinstance(rewritten, dict):
        for key in ("addedTrackIds", "allowedTrackIds"):
            if isinstance(rewritten.get(key), list):
                rewritten[key] = _distinct(rewritten[key])
    return rewritten


def _rekey_response(value, mapping):
    """A stored receipt (``{"record": {"revision", "list"}}``) with its list rekeyed."""
    record = value.get("record") if isinstance(value, dict) else None
    if not isinstance(record, dict):
        return value
    return {**value, "record": {**record, "list": _rekey_list(record.get("list"), mapping)}}


def rekey_pick_exclusions(cur, catalog_id, mapping):
    """Rewrite exact provider ids inside the stored lists, resolved sets and receipts.

    The record keeps its revision: the list did not change, only the ids
    naming its songs, so a client's next write based on that revision still
    applies and the resolved set still belongs to it. A rewritten resolved
    set is sorted again and gets a new count and digest. Locks only the
    scopes it rewrites, like ``rekey_vibes``.
    """
    old_ids = sorted(str(key) for key in mapping)
    if not old_ids:
        return
    payloads = (
        ("pick_exclusion_records", ("principal", "catalog_id"), "value", _rekey_list),
        ("pick_exclusion_mutations", ("principal", "catalog_id", "id"), "response", _rekey_response),
    )

    def mentions(column):
        # An exact, server-side test that some string value or object key
        # anywhere in ``column`` is an old id, as ``rekey_journeys`` does, so
        # only the bodies that need a rewrite are sent here.
        return (f"EXISTS (SELECT 1 FROM jsonb_path_query({column}, 'strict $.**') node "
                "WHERE node ?| %s::text[])")

    affected = set()
    for name, _, column, _ in payloads:
        cur.execute(f"SELECT DISTINCT principal FROM {table(name)} "
                    f"WHERE catalog_id=%s AND {mentions(column)}", (catalog_id, old_ids))
        affected.update(row[0] for row in cur.fetchall())
    cur.execute(f"SELECT principal FROM {table('pick_exclusion_resolved')} "
                "WHERE catalog_id=%s AND track_ids && %s::text[]", (catalog_id, old_ids))
    affected.update(row[0] for row in cur.fetchall())
    if not affected:
        return
    principals = sorted(affected)
    _lock_scopes(cur, [(principal, catalog_id) for principal in principals])
    for name, key_columns, column, rewrite in payloads:
        # Read again under the locks: a mutation may have committed meanwhile.
        cur.execute(f"SELECT {','.join(key_columns)},{column} FROM {table(name)} "
                    f"WHERE catalog_id=%s AND principal=ANY(%s) AND {mentions(column)}",
                    (catalog_id, principals, old_ids))
        for row in cur.fetchall():
            rewritten = rewrite(row[-1], mapping)
            if rewritten == row[-1]:
                continue
            cur.execute(f"UPDATE {table(name)} SET {column}=%s::jsonb WHERE " +
                        " AND ".join(f"{key}=%s" for key in key_columns),
                        (json.dumps(rewritten), *row[:-1]))
    cur.execute(f"SELECT principal,summary,track_ids FROM {table('pick_exclusion_resolved')} "
                "WHERE catalog_id=%s AND principal=ANY(%s) AND track_ids && %s::text[]",
                (catalog_id, principals, old_ids))
    for principal, summary, track_ids in cur.fetchall():
        rewritten, ids = _resolved(summary["listRevision"], summary["resolvedAt"],
                                   {mapping.get(item, item) for item in track_ids})
        cur.execute(f"UPDATE {table('pick_exclusion_resolved')} SET summary=%s::jsonb,track_ids=%s::text[] "
                    "WHERE principal=%s AND catalog_id=%s",
                    (json.dumps({**summary, **rewritten}), ids, principal, catalog_id))


def purge_expired_pick_exclusion_mutations(db, batch_rows=RETENTION_BATCH_ROWS, max_batches=RETENTION_MAX_BATCHES):
    """Delete receipts older than ``RECEIPT_RETENTION_DAYS``, oldest first, in
    bounded batches, each under its scopes' locks (the lock a mutation takes
    before it reads its receipt), as ``purge_expired_vibe_mutations`` does."""
    deleted = 0
    relation = table("pick_exclusion_mutations")
    for _ in range(max_batches):
        with db.cursor() as cur:
            cur.execute(
                f"SELECT principal, catalog_id, id, ctid::text FROM {relation} "
                "WHERE created_at < now() - %s::interval "
                "ORDER BY created_at LIMIT %s",
                (f"{RECEIPT_RETENTION_DAYS} days", batch_rows),
            )
            rows = cur.fetchall()
            if not rows:
                break
            _lock_scopes(cur, [(principal, catalog_id) for principal, catalog_id, _, _ in rows])
            cur.execute(
                f"DELETE FROM {relation} WHERE ctid = ANY(%s::text[]::tid[]) "
                "AND created_at < now() - %s::interval",
                ([row[3] for row in rows], f"{RECEIPT_RETENTION_DAYS} days"),
            )
            deleted += cur.rowcount
        db.commit()
        if len(rows) < batch_rows:
            break
    return deleted


def _no_store(response):
    response.headers["Cache-Control"] = "private, no-store"
    return response


def register_pick_exclusion_routes(bp):
    @bp.get("/api/pick_exclusions")
    @require_collections_enabled
    def pick_exclusions():
        try:
            catalog = _text(request.args.get("catalog_id"), "catalogue identity")
        except ValueError as error:
            return jsonify(error=str(error)), 400
        scope = (current_principal(), catalog)
        with get_db().cursor() as cur:
            # One statement, so the record and the summary are read together.
            cur.execute(f"""SELECT record.revision,record.value,resolved.summary
                FROM (SELECT %s::text AS principal,%s::text AS catalog_id) scope
                LEFT JOIN {table('pick_exclusion_records')} record
                  ON record.principal=scope.principal AND record.catalog_id=scope.catalog_id
                LEFT JOIN {table('pick_exclusion_resolved')} resolved
                  ON resolved.principal=scope.principal AND resolved.catalog_id=scope.catalog_id""", scope)
            revision, value, summary = cur.fetchone()
        return _no_store(jsonify(record=_record(revision, value) if revision is not None else None,
                                 resolved=summary))

    @bp.post("/api/pick_exclusions/mutations")
    @require_collections_enabled
    def pick_exclusion_mutation():
        try:
            if request.content_length is not None and request.content_length > MAX_REQUEST_BYTES:
                raise ValueError("Request too large")
            catalog = _text(request.args.get("catalog_id"), "catalogue identity")
            body = validate_mutation(request.get_json(silent=True))
            fingerprint = request_fingerprint(body)
        except (ValueError, TypeError) as error:
            return jsonify(error=str(error)), 400
        scope = (current_principal(), catalog)
        db = get_db()
        try:
            with db.cursor() as cur:
                _lock_scopes(cur, [scope])
                cur.execute(f"SELECT response,request_fingerprint FROM {table('pick_exclusion_mutations')} WHERE principal=%s AND catalog_id=%s AND id=%s", (*scope, body["id"]))
                receipt = cur.fetchone()
                if receipt and receipt[1] != fingerprint:
                    # This mutation id already acknowledged another body.
                    payload, status = {"error": "idempotency_key_conflict"}, 409
                elif receipt:
                    payload, status = receipt[0], 200
                else:
                    payload, status = apply_mutation(cur, scope, body)
                    if status == 200:
                        cur.execute(f"INSERT INTO {table('pick_exclusion_mutations')} (principal,catalog_id,id,response,request_fingerprint,created_at) VALUES (%s,%s,%s,%s::jsonb,%s,now())", (*scope, body["id"], json.dumps(payload), fingerprint))
            db.commit()
        except Exception:
            db.rollback()
            raise
        return jsonify(payload), status

    @bp.post("/api/pick_exclusions/resolved")
    @require_collections_enabled
    def pick_exclusion_resolved_upload():
        try:
            if request.content_length is not None and request.content_length > MAX_RESOLVED_REQUEST_BYTES:
                raise ValueError("Request too large")
            catalog = _text(request.args.get("catalog_id"), "catalogue identity")
            summary, track_ids = validate_resolved(request.get_json(silent=True))
        except (ValueError, TypeError) as error:
            return jsonify(error=str(error)), 400
        scope = (current_principal(), catalog)
        db = get_db()
        try:
            with db.cursor() as cur:
                _lock_scopes(cur, [scope])
                payload, status = apply_resolved(cur, scope, summary, track_ids)
            db.commit()
        except Exception:
            db.rollback()
            raise
        return jsonify(payload), status

    @bp.get("/api/pick_exclusions/resolved")
    @require_collections_enabled
    def pick_exclusion_resolved():
        try:
            catalog = _text(request.args.get("catalog_id"), "catalogue identity")
            offset = int(request.args.get("offset", 0))
            limit = max(1, min(RESOLVED_PAGE, int(request.args.get("limit", RESOLVED_PAGE))))
            if offset < 0:
                raise ValueError("Invalid offset")
        except (ValueError, TypeError) as error:
            return jsonify(error=str(error)), 400
        scope = (current_principal(), catalog)
        # A set holds at most MAX_RESOLVED_IDS ids, so a larger offset reads
        # the same empty page (and stays inside PostgreSQL's integer range).
        first = min(offset, MAX_RESOLVED_IDS) + 1
        with get_db().cursor() as cur:
            # One statement, so the page and its summary belong together.
            cur.execute(f"SELECT summary,track_ids[%s:%s] FROM {table('pick_exclusion_resolved')} "
                        "WHERE principal=%s AND catalog_id=%s", (first, first + limit - 1, *scope))
            row = cur.fetchone()
        summary, page = row if row else (None, [])
        has_more = bool(summary) and offset + len(page) < summary["count"]
        return _no_store(jsonify(resolved=summary, trackIds=page, offset=offset, hasMore=has_more))
