"""Artist items in a collection (1.12.0, contract 5.10; Lumae CA.1).

An artist item lives in a table of its own and has no feed event of its own:
each change bumps the collection's ``revision`` and ``artist_revision`` and
appends one collection upsert. Nothing a client without the capability reads
(``items``, an ``item`` event) ever holds an artist.
"""

import json

import pytest

from test_collection_feed_epoch_postgres import collections_api  # noqa: F401 (fixture)
from test_lumae_analysis import load_plugin


ARTIST = {"artist_id": "ar-1", "artist_key": "nina simone", "name": "Nina Simone",
          "cover_item_id": "ar-1", "position": 0}


def _create(api, collection_id="c1", **options):
    response = api.call("POST", "/api/collections",
                        {"id": collection_id, "name": collection_id.upper()}, **options)
    assert response.status_code == 201
    return response.get_json()["collection"]


def _feed(api, **options):
    return api.call("GET", "/api/collections/changes?cursor=0&limit=500",
                    **options).get_json()["changes"]


def _detail(api, collection_id="c1", **options):
    return api.call("GET", f"/api/collections/{collection_id}", **options).get_json()


def test_a_collection_without_artists_is_what_it_was_before(collections_api):
    collection = _create(collections_api)
    assert "artist_count" not in collection and "artist_revision" not in collection
    assert set(_detail(collections_api)) == {"collection", "items"}


def test_a_collection_that_lost_its_last_artist_still_reports_them(collections_api):
    api = collections_api
    _create(api)
    assert api.call("PUT", "/api/collections/c1/artists/a1", ARTIST).status_code == 200
    emptied = api.call("DELETE", "/api/collections/c1/artists/a1", {}).get_json()["collection"]
    # A client that holds the artist must still be told it is gone.
    assert (emptied["artist_count"], emptied["artist_revision"]) == (0, 2)


def test_an_artist_is_stored_apart_from_items_and_announced_by_the_collection(collections_api):
    api = collections_api
    _create(api)
    assert api.call("PUT", "/api/collections/c1/items/i1",
                    {"kind": "track", "track_id": "t1"}).status_code == 200

    response = api.call("PUT", "/api/collections/c1/artists/a1", ARTIST, key="put-a1")
    assert response.status_code == 200
    body = response.get_json()
    assert body["artist_items"] == [{**ARTIST, "id": "a1", "catalog_instance_id": None}]
    assert (body["collection"]["revision"], body["collection"]["artist_revision"]) == (3, 1)
    assert (body["collection"]["artist_count"], body["collection"]["track_count"]) == (1, 1)

    detail = _detail(api)
    assert [item["id"] for item in detail["items"]] == ["i1"]
    assert [(a["id"], a["artist_id"], a["artist_key"], a["name"], a["cover_item_id"], a["position"])
            for a in detail["artist_items"]] == [
        ("a1", "ar-1", "nina simone", "Nina Simone", "ar-1", 0)]
    assert detail["collection"] == body["collection"]

    # The feed names the artist change only as a collection upsert.
    feed = _feed(api)
    assert [(c["entity_kind"], c["entity_id"], c["operation"]) for c in feed] == [
        ("collection", "c1", "upsert"), ("item", "i1", "upsert"), ("collection", "c1", "upsert")]
    assert feed[-1]["payload"] == body["collection"]
    assert all("artist_id" not in c["payload"] for c in feed)

    # A replay of the same key answers from the receipt and writes nothing.
    replay = api.call("PUT", "/api/collections/c1/artists/a1", ARTIST, key="put-a1")
    assert replay.get_json() == body and len(_feed(api)) == 3


def test_the_snapshot_keeps_artists_out_of_items(collections_api):
    api = collections_api
    _create(api)
    _create(api, "bobs", user="bob")
    assert api.call("PUT", "/api/collections/c1/artists/a1", ARTIST).status_code == 200
    assert api.call("PUT", "/api/collections/bobs/artists/b1",
                    {"artist_key": "bob", "name": "Bob"}, user="bob").status_code == 200

    snapshot = api.call("GET", "/api/collections/snapshot").get_json()
    assert (snapshot["items"], snapshot["item_count"]) == ([], 0)
    assert snapshot["artist_item_count"] == 1
    assert snapshot["artist_items"] == _detail(api)["artist_items"]
    assert snapshot["artist_items"][0]["collection_id"] == "c1"


def test_membership_is_once_per_collection_by_id_or_by_key(collections_api):
    api = collections_api
    _create(api)
    assert api.call("PUT", "/api/collections/c1/artists/a1", ARTIST).status_code == 200
    v2 = {"X-Lumae-Collections-Contract": "2"}

    # Contract 2: the artist is already a member under another id.
    conflict = api.call("PUT", "/api/collections/c1/artists/a2",
                        {**ARTIST, "name": "Nina"}, headers=v2)
    assert conflict.status_code == 409
    assert conflict.get_json()["error"] == "membership_conflict"
    assert conflict.get_json()["existing_item_id"] == "a1"
    assert [a["id"] for a in _detail(api)["artist_items"]] == ["a1"]

    # Without a provider id the key is the membership.
    keyed = {"artist_key": "low", "name": "Low"}
    assert api.call("PUT", "/api/collections/c1/artists/k1", keyed, headers=v2).status_code == 200
    again = api.call("PUT", "/api/collections/c1/artists/k2", keyed, headers=v2)
    assert again.status_code == 409 and again.get_json()["existing_item_id"] == "k1"

    # The same artist may sit in another collection.
    _create(api, "c2")
    assert api.call("PUT", "/api/collections/c2/artists/a9", ARTIST, headers=v2).status_code == 200


def test_reorder_delete_and_revision_checks(collections_api):
    api = collections_api
    _create(api)
    batch = api.call("POST", "/api/collections/c1/artists/batch", {"items": [
        {"id": "a1", "artist_key": "a", "name": "A", "position": 0},
        {"id": "a2", "artist_key": "b", "name": "B", "position": 1},
    ]})
    assert batch.status_code == 200
    assert batch.get_json()["collection"]["artist_revision"] == 1

    stale = api.call("POST", "/api/collections/c1/artists/batch", {"items": [
        {"id": "a1", "artist_key": "a", "name": "A", "position": 1}], "base_revision": 1})
    assert stale.status_code == 409 and stale.get_json()["error"] == "revision_conflict"

    swapped = api.call("POST", "/api/collections/c1/artists/batch", {"items": [
        {"id": "a1", "artist_key": "a", "name": "A", "position": 1},
        {"id": "a2", "artist_key": "b", "name": "B", "position": 0},
    ], "base_revision": 2})
    assert swapped.status_code == 200
    assert [a["id"] for a in _detail(api)["artist_items"]] == ["a2", "a1"]

    before = len(_feed(api))
    gone = api.call("DELETE", "/api/collections/c1/artists/a1", {})
    assert gone.get_json()["deleted"] is True
    assert gone.get_json()["collection"]["artist_revision"] == 3
    assert gone.get_json()["collection"]["artist_count"] == 1
    assert len(_feed(api)) == before + 1

    # Deleting what is not there changes nothing and appends nothing.
    absent = api.call("DELETE", "/api/collections/c1/artists/a1", {})
    assert absent.get_json()["deleted"] is False
    assert absent.get_json()["collection"]["artist_revision"] == 3
    assert len(_feed(api)) == before + 1
    assert api.call("DELETE", "/api/collections/nope/artists/a1", {}).status_code == 404


@pytest.mark.parametrize("body, message", [
    ({"name": "No key"}, "Artist items require artist_key."),
    ({"artist_key": "k"}, "Artist items require name."),
    ({"artist_key": "k", "name": "x" * 513}, "name is too long."),
    ({"artist_key": "k", "name": "N", "artist_id": 7}, "artist_id must be a string."),
])
def test_a_malformed_artist_is_refused(collections_api, body, message):
    _create(collections_api)
    response = collections_api.call("PUT", "/api/collections/c1/artists/a1", body)
    assert response.status_code == 400 and response.get_json()["error"] == message


def test_an_item_route_still_refuses_the_artist_kind(collections_api):
    _create(collections_api)
    response = collections_api.call("PUT", "/api/collections/c1/items/a1",
                                    {"kind": "artist", **ARTIST})
    assert response.status_code == 400
    assert _detail(collections_api)["items"] == []


def test_backup_carries_artists_as_version_2_and_restores_them(collections_api):
    api = collections_api
    _create(api)
    _create(api, "plain")
    assert api.call("PUT", "/api/collections/c1/items/i1",
                    {"kind": "track", "track_id": "t1"}).status_code == 200
    assert api.call("PUT", "/api/collections/c1/artists/a1", ARTIST).status_code == 200

    # One collection without artists is still a version 1 document.
    plain = json.loads(api.call("GET", "/api/collections/plain/export").get_data())
    assert plain["version"] == 1 and "artists" not in plain["collections"][0]

    backup = json.loads(api.call("GET", "/api/collections/backup").get_data())
    assert backup["version"] == 2
    by_name = {c["name"]: c for c in backup["collections"]}
    assert "artists" not in by_name["PLAIN"]
    assert [a["name"] for a in by_name["C1"]["artists"]] == ["Nina Simone"]

    restored = api.call("POST", "/api/collections/restore", backup, user="carol")
    assert restored.status_code == 201
    copies = {c["name"]: c for c in restored.get_json()["collections"]}
    assert (copies["C1"]["artist_count"], copies["C1"]["artist_revision"]) == (1, 1)
    assert (copies["C1"]["track_count"], copies["C1"]["revision"]) == (1, 2)
    assert "artist_revision" not in copies["PLAIN"]
    detail = _detail(api, copies["C1"]["id"], user="carol")
    assert [(a["artist_id"], a["artist_key"], a["name"], a["position"])
            for a in detail["artist_items"]] == [("ar-1", "nina simone", "Nina Simone", 0)]
    # The copy's artists reach carol's other devices through its collection event.
    carol_feed = _feed(api, user="carol")
    created = [c for c in carol_feed if c["entity_kind"] == "collection"
               and c["collection_id"] == copies["C1"]["id"]]
    assert created and created[0]["payload"]["artist_revision"] == 1


def test_a_backup_naming_one_artist_twice_is_refused(collections_api):
    manager = collections_api.manager
    collections = [{"name": "Twice", "items": [], "artists": [
        {"artist_key": "a", "name": "A"}, {"artist_key": "a", "name": "A again"}]}]
    document = manager._backup_envelope(collections, "personal")
    with pytest.raises(ValueError, match="same artist more than once"):
        manager._normalize_backup_document(document)


def test_a_restore_plan_writes_artists_with_the_creation():
    manager = load_plugin().collection_manager
    source = [{
        "name": "One", "description": None,
        "items": [{"id": f"i{n}", "kind": "track", "track_id": f"t{n}"} for n in range(5)],
        "artists": [{"id": "x", "artist_key": "a", "name": "A"},
                    {"id": "y", "artist_key": "b", "name": "B"}],
    }]
    restore_id = "00000000-0000-4000-8000-000000000001"
    chunks = manager._plan_restore(source, restore_id, 4)
    segments = [segment for chunk in chunks for segment in chunk]
    assert [(s["create"], len(s["artists"]), len(s["items"])) for s in segments] == [
        (True, 2, 1), (False, 0, 4)]
    assert manager._plan_restore(source, restore_id, 4) == chunks
    # More artists than one chunk holds still stay with the creation.
    assert [(s["create"], len(s["artists"]), len(s["items"]))
            for chunk in manager._plan_restore(source, restore_id, 2) for s in chunk] == [
        (True, 2, 0), (False, 0, 2), (False, 0, 2), (False, 0, 1)]


def test_plan_artist_rekey_rewrites_merges_and_reports_collisions():
    manager = load_plugin().collection_manager

    def row(item_id, artist_id, cover=None, collection="c", catalog="cat"):
        return {"principal": "p", "collection_id": collection, "id": item_id,
                "artist_id": artist_id, "cover_item_id": cover, "catalog_instance_id": catalog}

    rewrites, duplicates, collisions = manager._plan_artist_rekey(
        [row("moved", "old", cover="old"), row("keyed", None, cover="pic"),
         row("dupe", "old2", collection="d"), row("holder", "new2", collection="d")],
        {"old": "new", "old2": "new2"}, {"old": "new", "pic": "pic2"})
    assert [(r["id"], r["artist_id"], r["cover_item_id"]) for r in rewrites] == [
        ("moved", "new", "new"), ("keyed", None, "pic2")]
    assert [d["id"] for d in duplicates] == ["dupe"]
    assert collisions == []

    _, _, collisions = manager._plan_artist_rekey(
        [row("m1", "old"), row("m2", "older")], {"old": "new", "older": "new"}, {})
    assert collisions == [{"collection_id": "c", "kind": "artist", "provider_id": "new",
                           "item_ids": ["m1", "m2"]}]


def test_a_rekey_rewrites_artist_ids_and_announces_the_collection(collections_api):
    api = collections_api
    manager = api.manager
    _create(api)
    _create(api, "merge")
    assert api.call("PUT", "/api/collections/c1/artists/a1",
                    {**ARTIST, "artist_id": "old", "cover_item_id": "old"}).status_code == 200
    for item_id, artist_id in (("m-old", "old"), ("m-new", "new")):
        assert api.call("PUT", f"/api/collections/merge/artists/{item_id}",
                        {"artist_id": artist_id, "artist_key": item_id, "name": item_id},
                        ).status_code == 200
    before = len(_feed(api))

    db = api.connect()
    with db.cursor() as cur:
        changes, deferred = manager.rekey_collection_items(
            cur, "catalog-a", {}, {}, {"old": "new"}, artists={"old": "new"})
        manager._record_changes(cur, changes)
    db.commit()
    assert deferred == []
    assert [(c[2], c[3], c[4]) for c in changes] == [
        ("collection", "c1", "upsert"), ("collection", "merge", "upsert")]

    c1 = _detail(api)
    assert [(a["id"], a["artist_id"], a["cover_item_id"]) for a in c1["artist_items"]] == [
        ("a1", "new", "new")]
    assert (c1["collection"]["revision"], c1["collection"]["artist_revision"]) == (3, 2)
    # The rekeyed artist was already a member: it is the duplicate and goes.
    merged = _detail(api, "merge")
    assert [a["id"] for a in merged["artist_items"]] == ["m-new"]
    assert merged["collection"]["artist_count"] == 1
    feed = _feed(api)
    assert len(feed) == before + 2
    assert feed[-2]["payload"] == c1["collection"]
