"""Opt-in waveform-only profile transfers (``include_edges=0`` / ``include_edges: false``).

Advertised by ``capabilities.profile_stream.omit_edges: true``. Clients that do
not mirror edge profiles locally can opt out of edge payloads and edge
references on:

* ``GET /api/profiles?include_edges=0`` (or ``false``)
* ``GET /api/profiles/bootstrap?include_edges=0`` (or ``false``)
* ``GET /api/profiles/changes?include_edges=0`` (or ``false``)
* ``POST /api/profiles/bootstrap/sessions`` with ``include_edges: false``
  (for snapshot capture, snapshot pages and catch-up pages)

Default responses without the parameter remain unchanged; invalid values return
400 (``invalid_include_edges`` on GET routes, ``invalid_profile_bootstrap`` on
v2 create). Runs on the real migrated schema through production publication
paths and the HTTP routes.
"""

import uuid

import pytest

psycopg2 = pytest.importorskip("psycopg2")

from test_lumae_analysis import load_plugin
from test_profile_stream_edge_refs_postgres import (  # noqa: F401  (source_db is a fixture)
    P,
    PROFILE_EPOCH,
    REAL_EDGE,
    SOURCE,
    TRACKS,
    _app,
    _catchup_events,
    _changes,
    _complete,
    _execute,
    _head,
    _post,
    _pre_k6_event,
    _publish_edge,
    _seed_library,
    _stored_edge,
    _v2_body,
    _v2_create,
    _v2_pages,
    _wire,
    _withdraw,
    _without_edge,
    source_db,
)
from plugins.LumaeAnalysis import profile_bootstrap
from plugins.LumaeAnalysis.catalog import opaque_cursor


def _get(client, path, **query):
    return client.get(path, query_string={"catalog_instance_id": SOURCE, **query})


def test_health_advertises_profile_stream_omit_edges(source_db, monkeypatch):
    mod = load_plugin()
    monkeypatch.setattr(mod, "integrity_status", lambda *_args, **_kwargs: None)
    body = _app().get("/api/health").get_json()
    assert body["capabilities"]["profile_stream"]["omit_edges"] is True


def test_get_routes_omit_edges_on_request_and_keep_defaults_identical(source_db):
    db, client = source_db, _app()
    ids = TRACKS[:4]
    for index, track in enumerate(ids):
        _complete(db, track, -14.0 - index)
    for track in ids[:3]:
        _publish_edge(db, track)
    # Keep track[0]'s edge on a waveform republish, and withdraw track[3].
    _complete(db, ids[0], -12.5, start=b"wave-2")
    # Pre-K6 legacy journal row with an embedded edge payload and NULL edge_ref.
    pre_k6_seq, _ = _pre_k6_event(db, ids[1], -11.5, b"wave-2")
    _withdraw(db, ids[3])

    # Default / 1 / true / empty are byte-identical on all three GET routes.
    cursor0 = opaque_cursor(SOURCE, PROFILE_EPOCH, 0)
    for path, base_query in (
        ("/api/profiles", {"ids": ",".join(ids)}),
        ("/api/profiles/bootstrap", {"limit": 500}),
        ("/api/profiles/changes", {"cursor": cursor0, "limit": 500}),
    ):
        plain = _get(client, path, **base_query)
        assert plain.status_code == 200
        for value in ("", "1", "true", "TRUE"):
            other = _get(client, path, **base_query, include_edges=value)
            assert other.status_code == 200, (path, value)
            assert other.data == plain.data, (path, value)
        for bad in ("2", "yes", "no", "off", "00"):
            resp = _get(client, path, **base_query, include_edges=bad)
            assert resp.status_code == 400, (path, bad)
            assert resp.get_json()["error"] == "invalid_include_edges"

    # GET /api/profiles?include_edges=0
    full_profiles = {p["track_id"]: p for p in _get(client, "/api/profiles", ids=",".join(ids)).get_json()["profiles"]}
    assert "edge_profile" in full_profiles[ids[0]]
    for flag in ("0", "false", "FALSE"):
        omitted = _get(client, "/api/profiles", ids=",".join(ids), include_edges=flag).get_json()["profiles"]
        by_id = {p["track_id"]: p for p in omitted}
        assert by_id.keys() == full_profiles.keys()
        for track_id, row in by_id.items():
            assert "edge_profile" not in row
            assert row == _without_edge(full_profiles[track_id])

    # GET /api/profiles/bootstrap?include_edges=0
    full_boot = _get(client, "/api/profiles/bootstrap", limit=500).get_json()
    omit_boot = _get(client, "/api/profiles/bootstrap", limit=500, include_edges="0").get_json()
    assert omit_boot["cursor"] == full_boot["cursor"]
    assert omit_boot["has_more"] == full_boot["has_more"]
    assert [_without_edge(p) for p in full_boot["profiles"]] == omit_boot["profiles"]
    assert all("edge_profile" not in p for p in omit_boot["profiles"])

    # GET /api/profiles/changes?include_edges=0 (also when combined with edge_refs=1 and edge_schema=3)
    full_changes = _get(client, "/api/profiles/changes", cursor=cursor0, limit=500).get_json()
    for extra in (
        {"include_edges": "0"},
        {"include_edges": "false"},
        {"include_edges": "0", "edge_refs": "1", "edge_schema": "3"},
    ):
        omit_changes = _get(client, "/api/profiles/changes", cursor=cursor0, limit=500, **extra).get_json()
        assert omit_changes["cursor"] == full_changes["cursor"]
        assert omit_changes["head_cursor"] == full_changes["head_cursor"]
        assert omit_changes["has_more"] == full_changes["has_more"]
        assert [c["seq"] for c in omit_changes["changes"]] == [c["seq"] for c in full_changes["changes"]]
        for expected, actual in zip(full_changes["changes"], omit_changes["changes"]):
            assert actual["seq"] == expected["seq"]
            assert actual["track_id"] == expected["track_id"]
            assert actual["operation"] == expected["operation"]
            if expected["payload"] is None:
                assert actual["payload"] is None
            else:
                assert "edge_profile" not in actual["payload"]
                assert "edge_profile_ref" not in actual["payload"]
                assert actual["payload"] == _without_edge(expected["payload"])
        # Specifically verify the pre-K6 embedded row had its edge stripped too.
        pre_k6_actual = next(c for c in omit_changes["changes"] if c["seq"] == pre_k6_seq)
        assert "edge_profile" not in pre_k6_actual["payload"]


def test_v2_session_with_include_edges_false_skips_edges_on_capture_pages_and_catchup(source_db):
    db, client = source_db, _app()
    for index, track in enumerate(TRACKS[:4]):
        # Include a non-plain ref_lufs (very small non-zero float) on TRACKS[3] to cover _snapshot_fallback.
        level = 1e-5 if index == 3 else (-14.0 - index)
        _complete(db, track, level)
        _publish_edge(db, track)

    # Default / true / null do not echo include_edges and store TRUE.
    for value in (None, True):
        created = _v2_create(client, 2, include_edges=value)[0][2]
        assert "include_edges" not in created
        assert _execute(
            db,
            f"SELECT include_edges FROM {P}profile_bootstrap_sessions "
            "WHERE token_hash=encode(sha256(convert_to(%s, 'UTF8')), 'hex')",
            (created["session_token"],),
        ) == [(True,)]

    # Reject non-boolean values.
    response = _post(client, "", _v2_body(page_size=2, include_edges="false"))
    assert response.status_code == 400
    assert response.get_json()["error"] == "invalid_profile_bootstrap"

    # Create a full session and an include_edges=False session (even with edge_refs=True).
    full_session = _v2_create(client, 2)[0][2]
    omit_session = _v2_create(client, 2, include_edges=False, edge_refs=True)[0][2]
    assert omit_session["include_edges"] is False
    assert omit_session["snapshot_count"] == full_session["snapshot_count"] == 4

    # Snapshot rows for the omitted session stored NULL edge_ref (skipped edge_profiles join).
    omit_refs = _execute(
        db,
        f"""SELECT s.edge_ref
              FROM {P}profile_bootstrap_snapshot s
              JOIN {P}profile_bootstrap_sessions sess USING (session_id)
             WHERE sess.token_hash=encode(sha256(convert_to(%s, 'UTF8')), 'hex')
             ORDER BY s.ordinal""",
        (omit_session["session_token"],),
    )
    assert omit_refs == [(None,)] * 4

    # Snapshot pages match waveform fields without edge_profile.
    full_profiles = [p for _s, _r, b in _v2_pages(client, full_session["session_token"], "/page") for p in b["profiles"]]
    omit_profiles = [p for _s, _r, b in _v2_pages(client, omit_session["session_token"], "/page") for p in b["profiles"]]
    assert all("edge_profile" in p for p in full_profiles)
    assert all("edge_profile" not in p for p in omit_profiles)
    assert omit_profiles == [_without_edge(p) for p in full_profiles]

    # Publish mixed catch-up events: kept waveform, new edge, pre-K6 embedded row, and delete.
    _complete(db, TRACKS[0], -13.0, start=b"wave-2")
    _publish_edge(db, TRACKS[1], variant="b")
    _pre_k6_event(db, TRACKS[2], -12.0, b"wave-2")
    _withdraw(db, TRACKS[3])

    full_catchup = _catchup_events(client, full_session["session_token"])
    omit_catchup = _catchup_events(client, omit_session["session_token"])
    assert omit_catchup.keys() == full_catchup.keys()
    for seq, expected in full_catchup.items():
        actual = omit_catchup[seq]
        assert actual["operation"] == expected["operation"]
        assert actual["track_id"] == expected["track_id"]
        if expected["payload"] is None:
            assert actual["payload"] is None
        else:
            assert "edge_profile" not in actual["payload"]
            assert "edge_profile_ref" not in actual["payload"]
            assert actual["payload"] == _without_edge(expected["payload"])


def test_v2_create_adoption_matches_and_distinguishes_include_edges(source_db, monkeypatch):
    db, client = source_db, _app()
    _complete(db, TRACKS[0], -14.0)
    _publish_edge(db, TRACKS[0])

    captures = []
    original_capture = profile_bootstrap._capture

    def spy_capture(*args):
        captures.append(args[1])
        return original_capture(*args)

    monkeypatch.setattr(profile_bootstrap, "_capture", spy_capture)
    req_id = str(uuid.uuid4())
    first = _v2_create(client, 10, client_request_id=req_id, include_edges=False)[0][2]
    assert first["include_edges"] is False
    # Retry with matching include_edges=False adopts without re-capturing.
    adopted = _v2_create(client, 10, client_request_id=req_id, include_edges=False)[0][2]
    assert adopted["include_edges"] is False
    assert adopted["session_token"] != first["session_token"]
    assert captures == [SOURCE]
    # Retry with default include_edges=True does NOT adopt; captures fresh session.
    replaced = _v2_create(client, 10, client_request_id=req_id)[0][2]
    assert "include_edges" not in replaced
    assert captures == [SOURCE, SOURCE]


def test_omit_edges_keeps_changes_under_1_kb_per_event_even_for_edge_publications(source_db):
    """Edge publications carry ~19.5 KB edges by default, but under 1 KB with include_edges=0."""
    from plugins.LumaeAnalysis import edge_profile_store as store
    from plugins.LumaeAnalysis.edge_profiles import opaque_revision, profile_digest

    db, client = source_db, _app()
    tracks = _seed_library(db, 25, REAL_EDGE)
    # Remove seeded edge rows so claim_edge_jobs + publish_edge_profile journals fresh edge events.
    _execute(db, f"DELETE FROM {P}edge_profiles WHERE catalog_instance_id=%s", (SOURCE,))
    after = _head(db)
    jobs, ready = store.claim_edge_jobs(db, SOURCE, tracks)
    assert len(jobs) == len(tracks) and ready == []
    for index, job in enumerate(jobs):
        assert store.update_edge_job(db, SOURCE, job, "running")
        sig = f"catalog-media:m1-{job['track_id']}"
        edge = dict(
            REAL_EDGE,
            catalog_instance_id=SOURCE,
            track_id=job["track_id"],
            media_revision=opaque_revision(sig),
            noise_floor_cdb=-9000 - index,
        )
        edge["profile_digest"] = profile_digest(edge)
        assert store.publish_edge_profile(db, SOURCE, job, edge, sig)

    cursor = opaque_cursor(SOURCE, PROFILE_EPOCH, after)
    full_wire, full_decoded, full_body = _wire(
        client,
        "get",
        "/api/profiles/changes",
        query_string={"catalog_instance_id": SOURCE, "cursor": cursor, "limit": 500},
    )
    omit_wire, omit_decoded, omit_body = _wire(
        client,
        "get",
        "/api/profiles/changes",
        query_string={
            "catalog_instance_id": SOURCE,
            "cursor": cursor,
            "limit": 500,
            "include_edges": "0",
        },
    )
    count = len(omit_body["changes"])
    assert count == len(full_body["changes"]) == 25
    assert omit_decoded / count <= 1024
    assert omit_wire / count <= 1024
    assert full_decoded > 19_000 * count > 18 * omit_decoded


def test_upgrade_adds_include_edges_column_and_gates_availability(source_db, run_plugin_migration, monkeypatch):
    db = source_db
    monkeypatch.setattr(profile_bootstrap, "_availability_cache", None)
    assert profile_bootstrap.availability() is True
    _execute(db, f"ALTER TABLE {P}profile_bootstrap_sessions DROP COLUMN include_edges")
    monkeypatch.setattr(profile_bootstrap, "_availability_cache", None)
    assert profile_bootstrap.availability() is False
    run_plugin_migration(db)
    monkeypatch.setattr(profile_bootstrap, "_availability_cache", None)
    assert profile_bootstrap.availability() is True
    columns = _execute(
        db,
        """SELECT is_nullable, column_default
             FROM information_schema.columns
            WHERE table_schema=current_schema()
              AND table_name=%s AND column_name='include_edges'""",
        (f"{P}profile_bootstrap_sessions",),
    )
    assert columns == [("NO", "true")]
