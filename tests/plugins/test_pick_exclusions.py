"""Exclude from Keep playing: contract and PostgreSQL transport tests in disposable schemas."""
import hashlib
import importlib
import json

import pytest
from flask import Flask, g
from test_lumae_analysis import load_plugin, lumae_postgres_db  # noqa: F401

URL = "/api/pick_exclusions"


def module():
    load_plugin()
    return importlib.import_module("plugins.LumaeAnalysis.pick_exclusions")


def exclusion_list(**overrides):
    value = {"version": 1, "matchMode": "any",
             "rules": [{"field": "genre", "operator": "is", "value": "Christmas"}],
             "addedTrackIds": ["t2", "t1"], "allowedTrackIds": ["t9"],
             "updatedAt": 1_763_800_000_000}
    value.update(overrides)
    return value


def mutation(mutation_id, base=0, value=None):
    return {"id": mutation_id, "baseRevision": base,
            "list": value if value is not None else exclusion_list()}


def resolved_body(revision=1, ids=("b", "a"), at=1_763_800_000_500):
    return {"listRevision": revision, "resolvedAt": at, "trackIds": list(ids)}


def digest(ids):
    return hashlib.sha256("\n".join(sorted(ids)).encode("utf-8")).hexdigest()


@pytest.fixture
def exclusions(lumae_postgres_db, monkeypatch):
    mod = module()
    mod.migrate_pick_exclusions(lumae_postgres_db)
    lumae_postgres_db.commit()
    monkeypatch.setattr(mod, "get_db", lambda: lumae_postgres_db)
    manager = importlib.import_module("plugins.LumaeAnalysis.collection_manager")
    monkeypatch.setattr(manager, "collections_enabled", lambda: True)
    app = Flask(__name__)
    app.register_blueprint(load_plugin().bp)

    @app.before_request
    def auth():
        from flask import request
        g.auth_method = request.headers.get("Test-Auth", "session")
        g.auth_user = request.headers.get("Test-User", "alice")

    return app.test_client()


def post(client, body, catalog="catalog-a", user="alice"):
    return client.post(f"{URL}/mutations?catalog_id={catalog}", json=body, headers={"Test-User": user})


def upload(client, body, catalog="catalog-a", user="alice"):
    return client.post(f"{URL}/resolved?catalog_id={catalog}", json=body, headers={"Test-User": user})


def read(client, catalog="catalog-a", user="alice"):
    return client.get(f"{URL}?catalog_id={catalog}", headers={"Test-User": user})


def page(client, catalog="catalog-a", user="alice", **params):
    query = "".join(f"&{key}={value}" for key, value in params.items())
    return client.get(f"{URL}/resolved?catalog_id={catalog}{query}", headers={"Test-User": user})


def test_capability_names_every_bound():
    assert module().capability(True, "personal") == {
        "schema_version": 1, "enabled": True, "scope": "personal", "max_list_bytes": 262144,
        "max_track_ids": 4096, "max_resolved_ids": 100000, "resolved_page": 5000}


def test_mutation_validation_checks_each_bound():
    mod = module()
    validate = mod.validate_mutation
    assert validate(mutation("m"))["baseRevision"] == 0
    assert validate(mutation("m" * 200, base=7, value=exclusion_list(matchMode="all", rules=[], addedTrackIds=[],
                                                                     allowedTrackIds=[], updatedAt=0.5)))
    ids = [f"t{index}" for index in range(mod.MAX_TRACK_IDS)]
    assert validate(mutation("m", value=exclusion_list(
        rules=[{"n": index} for index in range(mod.MAX_RULES)], addedTrackIds=ids, allowedTrackIds=ids)))
    assert validate(mutation("m", value=exclusion_list(addedTrackIds=["x" * 256])))
    too_large = exclusion_list(rules=[{"blob": "x" * mod.MAX_LIST_BYTES}])
    without_rules = {key: value for key, value in exclusion_list().items() if key != "rules"}
    bad_bodies = [
        None, [], {}, mutation(""), mutation("m" * 201),
        {**mutation("m"), "baseRevision": True}, {**mutation("m"), "baseRevision": -1},
        {**mutation("m"), "baseRevision": 1.0}, {**mutation("m"), "baseRevision": None},
        {**mutation("m"), "list": None}, {**mutation("m"), "list": []},
        mutation("m", value=exclusion_list(version=2)), mutation("m", value=exclusion_list(version=True)),
        mutation("m", value=exclusion_list(version="1")),
        mutation("m", value=exclusion_list(matchMode="none")), mutation("m", value=without_rules),
        mutation("m", value=exclusion_list(rules={})), mutation("m", value=exclusion_list(rules=["genre"])),
        mutation("m", value=exclusion_list(rules=[{} for _ in range(mod.MAX_RULES + 1)])),
        mutation("m", value=exclusion_list(addedTrackIds=None)),
        mutation("m", value=exclusion_list(addedTrackIds=ids + ["one-more"])),
        mutation("m", value=exclusion_list(allowedTrackIds=ids + ["one-more"])),
        mutation("m", value=exclusion_list(addedTrackIds=[""])),
        mutation("m", value=exclusion_list(addedTrackIds=["x" * 257])),
        mutation("m", value=exclusion_list(allowedTrackIds=[7])),
        mutation("m", value=exclusion_list(addedTrackIds=["t1", "t1"])),
        mutation("m", value=exclusion_list(allowedTrackIds=["t1", "t2", "t1"])),
        mutation("m", value=exclusion_list(addedTrackIds=["a\x00b"])),
        mutation("m", value=exclusion_list(rules=[{"value": "a\x00b"}])),
        mutation("m", value=exclusion_list(updatedAt=-1)), mutation("m", value=exclusion_list(updatedAt="now")),
        mutation("m", value=exclusion_list(updatedAt=True)), mutation("m", value=exclusion_list(updatedAt=10 ** 400)),
        mutation("m", value=exclusion_list(updatedAt=float("inf"))),
        mutation("m", value=exclusion_list(rules=[{"value": float("nan")}])),
        mutation("m", value=exclusion_list(rules=[{"value": "\ud800"}])),
        mutation("m", value=too_large),
    ]
    for body in bad_bodies:
        with pytest.raises(ValueError):
            validate(body)


def test_resolved_validation_sorts_by_code_point_and_checks_each_bound():
    mod = module()
    validate = mod.validate_resolved
    # Code point order: upper case before lower case, and a character beyond
    # the Basic Multilingual Plane after one inside it.
    ids = ["b", "a", "B", "10", "9", "\U0001f600", "￮", "é"]
    summary, stored = validate(resolved_body(revision=3, ids=ids))
    assert stored == ["10", "9", "B", "a", "b", "é", "￮", "\U0001f600"]
    assert summary == {"listRevision": 3, "resolvedAt": 1_763_800_000_500, "count": 8, "digest": digest(ids)}
    assert summary["digest"] == hashlib.sha256("\n".join(stored).encode("utf-8")).hexdigest()
    assert validate(resolved_body(ids=[]))[0]["digest"] == hashlib.sha256(b"").hexdigest()
    full = [f"t{index}" for index in range(mod.MAX_RESOLVED_IDS)]
    assert validate(resolved_body(ids=full))[0]["count"] == mod.MAX_RESOLVED_IDS
    bad_bodies = [
        None, [], {}, resolved_body(revision=-1), resolved_body(revision=True), resolved_body(revision=1.5),
        resolved_body(at=-1), resolved_body(at=None), resolved_body(at=float("nan")),
        {**resolved_body(), "trackIds": "a"}, {**resolved_body(), "trackIds": None},
        resolved_body(ids=full + ["one-more"]), resolved_body(ids=[""]), resolved_body(ids=["x" * 257]),
        resolved_body(ids=["a", 1]), resolved_body(ids=["a", "a"]), resolved_body(ids=["a\x00"]),
        resolved_body(ids=["\ud800"]),
    ]
    for body in bad_bodies:
        with pytest.raises(ValueError):
            validate(body)


def test_revision_check_answers_the_current_record(exclusions):
    empty = read(exclusions)
    assert empty.status_code == 200 and empty.get_json() == {"record": None, "resolved": None}
    assert empty.headers["Cache-Control"] == "private, no-store"

    phantom = post(exclusions, mutation("phantom", base=2))
    assert phantom.status_code == 409
    assert phantom.get_json() == {"error": "pick_exclusions_conflict", "record": None}

    created = post(exclusions, mutation("create"))
    assert created.status_code == 200
    record = created.get_json()["record"]
    assert record == {"revision": 1, "list": exclusion_list()}
    assert read(exclusions).get_json() == {"record": record, "resolved": None}

    edit = exclusion_list(addedTrackIds=["t1", "t2", "t3"], updatedAt=1_763_800_001_000)
    stale = post(exclusions, mutation("other-device", value=edit))
    assert stale.status_code == 409
    assert stale.get_json() == {"error": "pick_exclusions_conflict", "record": record}
    assert read(exclusions).get_json()["record"] == record

    edited = post(exclusions, mutation("edit", base=1, value=edit)).get_json()["record"]
    assert edited == {"revision": 2, "list": edit}

    # An empty list is a list: there is no delete.
    cleared = exclusion_list(rules=[], addedTrackIds=[], allowedTrackIds=[])
    assert post(exclusions, mutation("clear", base=2, value=cleared)).get_json()["record"] == {
        "revision": 3, "list": cleared}


def test_receipts_replay_and_bind_their_body(exclusions):
    first = post(exclusions, mutation("create"))
    replay = post(exclusions, mutation("create"))
    assert replay.status_code == 200 and replay.get_json() == first.get_json()
    assert read(exclusions).get_json()["record"]["revision"] == 1

    reused = post(exclusions, mutation("create", value=exclusion_list(matchMode="all")))
    assert reused.status_code == 409
    assert reused.get_json() == {"error": "idempotency_key_conflict"}
    assert read(exclusions).get_json()["record"]["list"]["matchMode"] == "any"

    # A refused write stores no receipt: the same id applies once it is valid.
    late = exclusion_list(matchMode="all")
    assert post(exclusions, mutation("late", base=0, value=late)).status_code == 409
    assert post(exclusions, mutation("late", base=1, value=late)).status_code == 200
    # A replay of the first write still answers its stored response.
    assert post(exclusions, mutation("create")).get_json() == first.get_json()


def test_list_is_stored_as_sent(exclusions):
    value = exclusion_list(rules=[{"field": "title", "operator": "contains", "value": "夜 ✨",
                                   "future": {"nested": [1, 2.5, None]}}],
                           addedTrackIds=["z", "a", "M"], futureField={"kept": True})
    post(exclusions, mutation("unicode", value=value))
    stored = read(exclusions).get_json()["record"]["list"]
    assert stored == value
    assert stored["addedTrackIds"] == ["z", "a", "M"]  # the list keeps the client's order


def test_resolved_upload_needs_the_current_revision(exclusions):
    no_record = upload(exclusions, resolved_body(revision=0, ids=[]))
    assert no_record.status_code == 409
    assert no_record.get_json() == {"error": "pick_exclusions_resolved_stale", "revision": 0}
    assert upload(exclusions, resolved_body(revision=1)).get_json()["revision"] == 0

    post(exclusions, mutation("create"))
    stored = upload(exclusions, resolved_body(revision=1, ids=["b", "a", "c"]))
    assert stored.status_code == 200
    summary = stored.get_json()["resolved"]
    assert summary == {"listRevision": 1, "resolvedAt": 1_763_800_000_500, "count": 3, "digest": digest("abc")}
    assert read(exclusions).get_json()["resolved"] == summary
    # A retry is idempotent, and a new upload replaces the set as a whole.
    assert upload(exclusions, resolved_body(revision=1, ids=["b", "a", "c"])).get_json()["resolved"] == summary
    replaced = upload(exclusions, resolved_body(revision=1, ids=["d"], at=1_763_800_000_900)).get_json()["resolved"]
    assert replaced == {"listRevision": 1, "resolvedAt": 1_763_800_000_900, "count": 1, "digest": digest("d")}
    assert page(exclusions).get_json()["trackIds"] == ["d"]

    for wrong in (0, 2):
        stale = upload(exclusions, resolved_body(revision=wrong, ids=["x"]))
        assert stale.status_code == 409
        assert stale.get_json() == {"error": "pick_exclusions_resolved_stale", "revision": 1}
    assert read(exclusions).get_json()["resolved"] == replaced

    # A write to the list leaves the set alone: its listRevision tells a reader it is out of date.
    post(exclusions, mutation("edit", base=1, value=exclusion_list(matchMode="all")))
    after = read(exclusions).get_json()
    assert after["record"]["revision"] == 2 and after["resolved"] == replaced
    assert upload(exclusions, resolved_body(revision=1, ids=["x"])).status_code == 409
    assert upload(exclusions, resolved_body(revision=2, ids=["x"])).get_json()["resolved"]["listRevision"] == 2


def test_resolved_pages_in_stored_order_with_one_digest(exclusions):
    none = page(exclusions)
    assert none.status_code == 200
    assert none.get_json() == {"resolved": None, "trackIds": [], "offset": 0, "hasMore": False}
    assert none.headers["Cache-Control"] == "private, no-store"

    post(exclusions, mutation("create"))
    ids = ["b", "a", "B", "10", "9", "é", "\U0001f600"]
    ordered = ["10", "9", "B", "a", "b", "é", "\U0001f600"]
    summary = upload(exclusions, resolved_body(ids=ids)).get_json()["resolved"]
    assert summary["count"] == 7 and summary["digest"] == digest(ids)

    whole = page(exclusions).get_json()
    assert whole == {"resolved": summary, "trackIds": ordered, "offset": 0, "hasMore": False}
    seen, offset = [], 0
    while True:
        part = page(exclusions, offset=offset, limit=3).get_json()
        assert part["resolved"] == summary and part["offset"] == offset
        seen += part["trackIds"]
        offset += len(part["trackIds"])
        if not part["hasMore"]:
            break
    assert seen == ordered and offset == 7
    assert hashlib.sha256("\n".join(seen).encode("utf-8")).hexdigest() == summary["digest"]
    assert page(exclusions, offset=4, limit=3).get_json()["hasMore"] is False
    assert page(exclusions, offset=3, limit=3).get_json()["hasMore"] is True
    for beyond in (7, 8, 10 ** 12):
        assert page(exclusions, offset=beyond).get_json() == {
            "resolved": summary, "trackIds": [], "offset": beyond, "hasMore": False}
    # The limit is held to 1..resolved_page.
    assert page(exclusions, limit=0).get_json()["trackIds"] == ordered[:1]
    assert page(exclusions, limit=10 ** 6).get_json()["trackIds"] == ordered
    assert page(exclusions, offset=-1).status_code == 400
    assert page(exclusions, offset="x").status_code == 400
    assert page(exclusions, limit="x").status_code == 400


def test_a_full_page_is_the_capability_page_size(exclusions):
    mod = module()
    post(exclusions, mutation("create"))
    ids = [f"t{index:06d}" for index in range(mod.RESOLVED_PAGE + 2)]
    assert upload(exclusions, resolved_body(ids=reversed(ids))).status_code == 200
    first = page(exclusions).get_json()
    assert first["trackIds"] == ids[:mod.RESOLVED_PAGE] and first["hasMore"] is True
    second = page(exclusions, offset=mod.RESOLVED_PAGE).get_json()
    assert second["trackIds"] == ids[mod.RESOLVED_PAGE:] and second["hasMore"] is False


def test_data_is_scoped_by_principal_and_catalogue(exclusions):
    post(exclusions, mutation("a"))
    upload(exclusions, resolved_body(ids=["a"]))
    assert read(exclusions).get_json()["record"]["revision"] == 1
    for other in ({"user": "bob"}, {"catalog": "catalog-b"}):
        assert read(exclusions, **other).get_json() == {"record": None, "resolved": None}
        assert page(exclusions, **other).get_json()["resolved"] is None
        assert upload(exclusions, resolved_body(ids=["x"]), **other).status_code == 409
        # The same receipt id is free in another scope, and the list starts at revision 1 there.
        theirs = post(exclusions, mutation("a", value=exclusion_list(matchMode="all")), **other)
        assert theirs.status_code == 200 and theirs.get_json()["record"]["revision"] == 1
    assert read(exclusions).get_json()["record"]["list"]["matchMode"] == "any"
    assert page(exclusions).get_json()["trackIds"] == ["a"]
    shared = exclusions.post(f"{URL}/mutations?catalog_id=catalog-a", json=mutation("a"),
                             headers={"Test-Auth": "bearer"})
    assert shared.status_code == 200 and shared.get_json()["record"]["revision"] == 1
    shared_read = exclusions.get(f"{URL}?catalog_id=catalog-a", headers={"Test-Auth": "bearer"}).get_json()
    assert shared_read == {"record": {"revision": 1, "list": exclusion_list()}, "resolved": None}


def test_disabled_unknown_principal_and_malformed_requests(exclusions, monkeypatch):
    mod = module()
    routes = (("get", URL), ("post", f"{URL}/mutations"), ("post", f"{URL}/resolved"), ("get", f"{URL}/resolved"))
    for method, url in routes:
        # No catalogue, and one that is too long.
        assert getattr(exclusions, method)(url, json={}).status_code == 400
        assert getattr(exclusions, method)(f"{url}?catalog_id={'c' * 513}", json={}).status_code == 400
    # A caller whose auth method names no principal is denied on every route.
    unknown = {"Test-Auth": "plugin_bearer"}
    assert exclusions.get(f"{URL}?catalog_id=catalog-a", headers=unknown).status_code == 401
    assert exclusions.get(f"{URL}/resolved?catalog_id=catalog-a", headers=unknown).status_code == 401
    assert exclusions.post(f"{URL}/mutations?catalog_id=catalog-a", json=mutation("m"),
                           headers=unknown).status_code == 401
    assert exclusions.post(f"{URL}/resolved?catalog_id=catalog-a", json=resolved_body(),
                           headers=unknown).status_code == 401
    assert exclusions.get(f"{URL}?catalog_id=catalog-a", headers={"Test-User": ""}).status_code == 401

    assert post(exclusions, {"id": "m"}).status_code == 400
    assert upload(exclusions, {"listRevision": 1}).status_code == 400
    assert exclusions.post(f"{URL}/mutations?catalog_id=catalog-a", data="not json",
                           content_type="application/json").status_code == 400
    non_finite = '{"id":"m","baseRevision":0,"list":{"version":1,"matchMode":"any","rules":[{"v":NaN}],' \
                 '"addedTrackIds":[],"allowedTrackIds":[],"updatedAt":1}}'
    assert exclusions.post(f"{URL}/mutations?catalog_id=catalog-a", data=non_finite,
                           content_type="application/json").status_code == 400
    oversized = json.dumps({**mutation("big"), "padding": "y" * (mod.MAX_REQUEST_BYTES + 1)})
    assert exclusions.post(f"{URL}/mutations?catalog_id=catalog-a", data=oversized,
                           content_type="application/json").status_code == 400
    oversized = json.dumps({**resolved_body(), "padding": "y" * (mod.MAX_RESOLVED_REQUEST_BYTES + 1)})
    assert exclusions.post(f"{URL}/resolved?catalog_id=catalog-a", data=oversized,
                           content_type="application/json").status_code == 400
    assert read(exclusions).get_json() == {"record": None, "resolved": None}

    manager = importlib.import_module("plugins.LumaeAnalysis.collection_manager")
    monkeypatch.setattr(manager, "collections_enabled", lambda: False)
    for response in (read(exclusions), page(exclusions), post(exclusions, mutation("off")),
                     upload(exclusions, resolved_body())):
        assert response.status_code == 404
        assert response.get_json() == {"error": "collection_manager_disabled"}


def test_rekey_rewrites_list_resolved_set_and_receipts_and_keeps_the_revision(exclusions, lumae_postgres_db):
    mod = module()
    value = exclusion_list(rules=[{"field": "track", "operator": "is", "value": "old-id"},
                                  {"field": "album", "operator": "in", "value": ["old-album", "kept"]}],
                           addedTrackIds=["old-id", "t1", "new-id"], allowedTrackIds=["t9", "old-2"])
    for catalog in ("catalog-a", "catalog-b"):
        post(exclusions, mutation("a", value=value), catalog=catalog)
        upload(exclusions, resolved_body(ids=["zz", "old-id", "m", "new-id", "old-2"]), catalog=catalog)
    untouched = exclusion_list(addedTrackIds=["other"])
    post(exclusions, mutation("b", value=untouched), user="bob")
    upload(exclusions, resolved_body(ids=["other"]), user="bob")
    before_b = (read(exclusions, catalog="catalog-b").get_json(), page(exclusions, catalog="catalog-b").get_json())
    before_bob = (read(exclusions, user="bob").get_json(), page(exclusions, user="bob").get_json())

    mapping = {"old-id": "new-id", "old-2": "aa-2", "old-album": "new-album"}
    with lumae_postgres_db.cursor() as cur:
        mod.rekey_pick_exclusions(cur, "catalog-a", mapping)
        mod.rekey_pick_exclusions(cur, "catalog-a", {})
    lumae_postgres_db.commit()

    after = read(exclusions).get_json()
    assert after["record"]["revision"] == 1
    rewritten = after["record"]["list"]
    assert rewritten["rules"] == [{"field": "track", "operator": "is", "value": "new-id"},
                                  {"field": "album", "operator": "in", "value": ["new-album", "kept"]}]
    # Two ids that became one are listed once.
    assert rewritten["addedTrackIds"] == ["new-id", "t1"] and rewritten["allowedTrackIds"] == ["t9", "aa-2"]
    # The resolved set is sorted again, with a new count and digest, for the same revision.
    ids = ["aa-2", "m", "new-id", "zz"]
    assert after["resolved"] == {"listRevision": 1, "resolvedAt": 1_763_800_000_500, "count": 4, "digest": digest(ids)}
    assert page(exclusions).get_json() == {"resolved": after["resolved"], "trackIds": ids, "offset": 0, "hasMore": False}
    # The receipt replays the rewritten record, and an edit based on revision 1 applies.
    assert post(exclusions, mutation("a", value=value)).get_json() == {"record": after["record"]}
    assert post(exclusions, mutation("edit", base=1, value=exclusion_list())).status_code == 200
    # Another catalogue and another principal are left alone.
    assert (read(exclusions, catalog="catalog-b").get_json(), page(exclusions, catalog="catalog-b").get_json()) == before_b
    assert (read(exclusions, user="bob").get_json(), page(exclusions, user="bob").get_json()) == before_bob


def test_the_identity_rekey_reaches_pick_exclusions(migrated_db):
    """On the migrated schema: the install migration made the tables, and the
    provider-identity rekey of plugin-owned state rewrites them."""
    mod = module()
    rekey = importlib.import_module("plugins.LumaeAnalysis.provider_identity_rekey")
    scope = ("user:alice", "catalog-a")
    value = exclusion_list(addedTrackIds=["old-1", "t1"], allowedTrackIds=[])
    with migrated_db.cursor() as cur:
        cur.execute(
            f"INSERT INTO {mod.table('catalog_sources')} (catalog_instance_id, current_core_server_id, "
            "provider_type, server_name, is_default, rebind_status) "
            "VALUES ('catalog-a', 'server-a', 'navidrome', 'A', TRUE, 'active')")
        mod._lock_scopes(cur, [scope])
        assert mod.apply_mutation(cur, scope, mutation("m", value=value))[1] == 200
        assert mod.apply_resolved(cur, scope, *mod.validate_resolved(resolved_body(ids=["t1", "old-1"])))[1] == 200
    migrated_db.commit()
    with migrated_db.cursor() as cur:
        rekey._rekey_plugin_owned_state(
            cur, "catalog-a", [{"entity_type": "track", "old_id": "old-1", "new_id": "new-1"}])
    migrated_db.commit()
    with migrated_db.cursor() as cur:
        cur.execute(f"SELECT revision,value FROM {mod.table('pick_exclusion_records')}")
        assert cur.fetchall() == [(1, {**value, "addedTrackIds": ["new-1", "t1"]})]
        cur.execute(f"SELECT summary,track_ids FROM {mod.table('pick_exclusion_resolved')}")
        assert cur.fetchall() == [({"listRevision": 1, "resolvedAt": 1_763_800_000_500, "count": 2,
                                    "digest": digest(["new-1", "t1"])}, ["new-1", "t1"])]


def test_expired_receipts_are_purged_and_recent_ones_kept(exclusions, lumae_postgres_db):
    mod = module()
    post(exclusions, mutation("old"))
    post(exclusions, mutation("recent", base=1))
    with lumae_postgres_db.cursor() as cur:
        cur.execute(f"UPDATE {mod.table('pick_exclusion_mutations')} SET created_at = now() - interval '31 days' WHERE id='old'")
    lumae_postgres_db.commit()
    assert mod.purge_expired_pick_exclusion_mutations(lumae_postgres_db) == 1
    assert mod.purge_expired_pick_exclusion_mutations(lumae_postgres_db) == 0
    with lumae_postgres_db.cursor() as cur:
        cur.execute(f"SELECT id FROM {mod.table('pick_exclusion_mutations')} ORDER BY id")
        assert [row[0] for row in cur.fetchall()] == ["recent"]
    # The record stays; without its receipt the old id is checked by revision instead of replayed.
    assert read(exclusions).get_json()["record"]["revision"] == 2
    assert post(exclusions, mutation("old")).status_code == 409
    assert post(exclusions, mutation("recent", base=1)).status_code == 200


def test_migration_is_idempotent(lumae_postgres_db):
    mod = module()
    mod.migrate_pick_exclusions(lumae_postgres_db)
    mod.migrate_pick_exclusions(lumae_postgres_db)
    lumae_postgres_db.commit()
    with lumae_postgres_db.cursor() as cur:
        cur.execute("SELECT count(*) FROM pg_indexes WHERE schemaname=current_schema() "
                    "AND indexname='lumae_pick_exclusion_mutations_created_idx'")
        assert cur.fetchone()[0] == 1
        cur.execute("SELECT count(*) FROM information_schema.tables WHERE table_schema=current_schema() "
                    "AND table_name LIKE %s", ("%pick_exclusion_%",))
        assert cur.fetchone()[0] == 4
