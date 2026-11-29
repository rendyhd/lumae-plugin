"""Actual PostgreSQL regressions for generation-safe, resumable relationships."""

import json
import logging
import os
from pathlib import Path

import numpy as np
import psycopg2
import pytest

from test_lumae_analysis import lumae_postgres_db, load_plugin, readiness_source
from plugins.LumaeAnalysis import catalog, catalog_enrichment as e, relationship_build as rb


@pytest.fixture
def relationship_db(lumae_postgres_db, monkeypatch):
    db = lumae_postgres_db
    catalog.migrate_catalog(db)
    with db.cursor() as cur:
        cur.execute("""
            INSERT INTO plugin_lumae_analysis__catalog_sources
                (catalog_instance_id, current_core_server_id, provider_type, server_name)
            VALUES ('catalog-a', 'server-a', 'navidrome', 'Test source');
            INSERT INTO plugin_lumae_analysis__catalog_state
                (catalog_instance_id, provider_type, current_core_server_id, published_generation, catalog_epoch, status)
            VALUES ('catalog-a', 'navidrome', 'server-a', 1, 'catalog-epoch', 'complete');
            INSERT INTO plugin_lumae_analysis__analysis_state
                (catalog_instance_id, projection_generation, analysis_epoch, status)
            VALUES ('catalog-a', 1, 'analysis-epoch', 'complete');
        """)
    e.migrate_enrichment(db)
    db.commit()
    seed_library(db, tracks=8, artists=2)
    monkeypatch.setattr(e, 'get_db', lambda: db)
    return db


def seed_library(db, tracks, artists):
    with db.cursor() as cur:
        cur.execute("""
            INSERT INTO plugin_lumae_analysis__catalog_artists
                (catalog_instance_id, published_generation, artist_id, name,
                 cover_art_id, metadata_fp, payload, first_seen_at, last_seen_at)
            SELECT 'catalog-a', 1, 'ar-'||i, 'Artist '||i, 'cover-'||i, '', '{}', now(), now()
              FROM generate_series(0, %s-1) i ON CONFLICT DO NOTHING;
            INSERT INTO plugin_lumae_analysis__catalog_albums
                (catalog_instance_id, published_generation, album_id, name, album_artist_display,
                 metadata_fp, payload, first_seen_at, last_seen_at)
            SELECT 'catalog-a', 1, 'al-'||i, 'Album '||i, 'Artist '||(i %% %s), '', '{}', now(), now()
              FROM generate_series(0, %s-1) i ON CONFLICT DO NOTHING;
            INSERT INTO plugin_lumae_analysis__catalog_tracks
                (catalog_instance_id, published_generation, track_id, album_id, title,
                 artist_display, disc_number, track_number, analysis_eligible, metadata_fp,
                 payload, first_seen_at, last_seen_at)
            SELECT 'catalog-a', 1, 'tr-'||i, 'al-'||(i/4), 'Track '||i,
                   'Artist '||((i/4) %% %s), 1, i%%4, TRUE, '', '{"_lumae":{"year":2000}}', now(), now()
              FROM generate_series(0, %s-1) i ON CONFLICT DO NOTHING;
            INSERT INTO plugin_lumae_analysis__analysis_items
                (catalog_instance_id, projection_generation, analysis_id,
                 scalar_payload, musicnn_vector, musicnn_dimensions)
            SELECT 'catalog-a', 1, 'ai-'||i, '{"energy":0.07}', %s, 200
              FROM generate_series(0, %s-1) i ON CONFLICT DO NOTHING;
            INSERT INTO plugin_lumae_analysis__track_analysis_links
                (catalog_instance_id, projection_generation, provider_track_id, analysis_id, status)
            SELECT 'catalog-a', 1, 'tr-'||i, 'ai-'||i, 'ready'
              FROM generate_series(0, %s-1) i ON CONFLICT DO NOTHING;
        """, (artists, artists, (tracks + 3)//4, artists, tracks,
              np.linspace(.01, 1, 200, dtype='<f4').tobytes(), tracks, tracks))
    db.commit()


def connection_like(db):
    with db.cursor() as cur:
        cur.execute('SHOW search_path')
        search_path = cur.fetchone()[0]
    other = psycopg2.connect(os.environ['LUMAE_POSTGRES_TEST_DSN'])
    with other.cursor() as cur:
        cur.execute("SELECT set_config('search_path', %s, false)", (search_path,))
    other.commit()
    return other


def advance(db, **kwargs):
    return e.prepare_relationships('catalog-a', db=db,
                                  candidate_lookup=kwargs.pop('candidate_lookup', lambda *_: ['ai-0', 'ai-4']),
                                  time_budget_seconds=kwargs.pop('time_budget_seconds', 60), **kwargs)


def finish(db, **kwargs):
    for _ in range(100):
        result = advance(db, **kwargs)
        if result['status'] == 'complete':
            return result
        assert result['status'] == 'queued', result
    pytest.fail('build did not finish')


def scalar(db, sql, params=()):
    with db.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchone()[0]


def published(db):
    with db.cursor() as cur:
        cur.execute('SELECT entity_type, entity_id, payload FROM plugin_lumae_analysis__relationship_results '
                    'ORDER BY entity_type, entity_id')
        return cur.fetchall()


def captured_input_query():
    class Capture:
        def execute(self, sql, args):
            self.sql, self.args = sql, args
        def fetchall(self):
            return []
    cur = Capture()
    e._load_relationship_inputs(cur, {'catalog_instance_id': 'catalog-a',
                                     'catalog': {'generation': 1}, 'analysis': {'generation': 1}})
    return cur.sql, cur.args


def test_input_query_preserves_rows_order_and_duplicate_cover_semantics(relationship_db):
    db = relationship_db
    with db.cursor() as cur:
        # Case-insensitive duplicate names must not multiply tracks. A different
        # generation's smaller cover must not leak into the selected generation.
        cur.execute("""
            INSERT INTO plugin_lumae_analysis__catalog_artists
                (catalog_instance_id, published_generation, artist_id, name, cover_art_id,
                 metadata_fp, payload, first_seen_at, last_seen_at)
            VALUES ('catalog-a', 1, 'duplicate', 'ARTIST 0', 'aaa', '', '{}', now(), now()),
                   ('catalog-a', 2, 'duplicate', 'ARTIST 0', '000', '', '{}', now(), now()),
                   ('other-source', 1, 'duplicate', 'ARTIST 0', '000', '', '{}', now(), now());
            UPDATE plugin_lumae_analysis__catalog_tracks SET available=FALSE WHERE track_id='tr-6';
            UPDATE plugin_lumae_analysis__catalog_tracks SET analysis_eligible=FALSE WHERE track_id='tr-7';
            UPDATE plugin_lumae_analysis__catalog_tracks SET album_id=NULL, artist_display='Unmatched'
                WHERE track_id='tr-5';
        """)
        sql, args = captured_input_query()
        cur.execute(sql, args)
        actual = cur.fetchall()
        cur.execute(Path(__file__).with_name('relationship_inputs_legacy.sql').read_text(), (1, 'catalog-a', 1))
        expected = cur.fetchall()
    # The analysis id (last column) is newer than the frozen legacy baseline.
    assert [row[:-1] for row in actual] == expected
    assert [row[-1] for row in actual] == [row[0].replace('tr-', 'ai-') for row in actual]
    assert len(actual) == 6
    assert [r[9] for r in actual if r[0] == 'tr-0'] == ['aaa']
    assert [r[9] for r in actual if r[0] == 'tr-5'] == [None]


def test_large_input_query_scans_artist_catalogue_once(relationship_db):
    db = relationship_db
    seed_library(db, tracks=8000, artists=2000)
    with db.cursor() as cur:
        cur.execute('ANALYZE')
        cur.execute("SET LOCAL statement_timeout = '30s'")
        sql, args = captured_input_query()
        cur.execute('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ' + sql, args)
        actual = cur.fetchone()[0][0]
        cur.execute('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ' +
                    Path(__file__).with_name('relationship_inputs_legacy.sql').read_text(), (1, 'catalog-a', 1))
        legacy = cur.fetchone()[0][0]

    def nodes(plan):
        yield plan
        for child in plan.get('Plans', []):
            yield from nodes(child)
    scans = [n for n in nodes(actual['Plan']) if n.get('Relation Name') == 'plugin_lumae_analysis__catalog_artists']
    old_scans = [n for n in nodes(legacy['Plan']) if n.get('Relation Name') == 'plugin_lumae_analysis__catalog_artists']
    assert actual['Plan']['Actual Rows'] == legacy['Plan']['Actual Rows'] == 8000
    assert sum(n['Actual Loops'] for n in scans) == 1
    assert sum(n['Actual Loops'] for n in old_scans) == 8000
    # Assert the work reduction, not a flaky wall-clock speed ratio across CI hosts.
    print(json.dumps({'tracks': 8000, 'artists': 2000, 'new_ms': actual['Execution Time'],
                      'legacy_ms': legacy['Execution Time'], 'new_artist_scans': 1,
                      'legacy_artist_scans': 8000}))


def test_binary_checkpoint_preserves_vectors_and_ranker_output(relationship_db):
    with relationship_db.cursor() as cur:
        tracks = e._load_relationship_inputs(cur, {'catalog_instance_id': 'catalog-a',
                                                  'catalog': {'generation': 1}, 'analysis': {'generation': 1}})
    albums, artists = e._build_entities(tracks)
    for entities, ranker in ((albums, e._rank_albums), (artists, e._rank_artists)):
        restored = [rb.unpack_entity(rb.pack_entity(entity)) for entity in entities]
        assert ranker(entities[0], entities[1:]) == ranker(restored[0], restored[1:])
    blob = rb.pack_entity({'vectors': [np.array([1.123456789], dtype=np.float64)]})
    assert rb.unpack_entity(blob)['vectors'][0].dtype == np.float64
    assert rb.unpack_entity(blob)['vectors'][0][0] == 1.123456789


def candidates_by_entity(db):
    return {(kind, key): [c.get('albumKey') or c.get('artistKey') for c in payload['candidates']]
            for kind, key, payload in published(db)}


def test_the_index_answers_with_analysis_ids_not_provider_track_ids(relationship_db):
    """AudioMuse's IVF ids are its own item ids (fp_...), which differ from the
    music server's track ids. Reading them as track ids found no neighbours, so
    every album and artist published an empty list."""
    finish(relationship_db, candidate_lookup=lambda *_: ['ai-0', 'ai-4'])
    candidates = candidates_by_entity(relationship_db)
    assert candidates[('album', 'artist 0::album 0')] == ['artist 1::album 1']
    assert candidates[('album', 'artist 1::album 1')] == ['artist 0::album 0']
    assert candidates[('artist', 'artist 0')] == ['artist 1']
    assert candidates[('artist', 'artist 1')] == ['artist 0']


def test_provider_track_ids_are_not_index_ids(relationship_db):
    finish(relationship_db, candidate_lookup=lambda *_: ['tr-0', 'tr-4'])
    assert not any(candidates_by_entity(relationship_db).values())


def test_one_analysis_reaches_every_track_that_shares_it(relationship_db):
    """The same audio in two albums is one analysis, so one index id (37,939
    links over 36,752 embeddings on the owner's library)."""
    with relationship_db.cursor() as cur:
        cur.execute("UPDATE plugin_lumae_analysis__track_analysis_links SET analysis_id='ai-0' "
                    "WHERE provider_track_id='tr-4'")
        # A third album whose only neighbours come through that shared analysis.
        cur.execute("""
            INSERT INTO plugin_lumae_analysis__catalog_albums
                (catalog_instance_id, published_generation, album_id, name, album_artist_display,
                 metadata_fp, payload, first_seen_at, last_seen_at)
            VALUES ('catalog-a', 1, 'al-x', 'Album X', 'Artist X', '', '{}', now(), now());
            INSERT INTO plugin_lumae_analysis__catalog_tracks
                (catalog_instance_id, published_generation, track_id, album_id, title,
                 artist_display, disc_number, track_number, analysis_eligible, metadata_fp,
                 payload, first_seen_at, last_seen_at)
            VALUES ('catalog-a', 1, 'tr-x', 'al-x', 'Track X', 'Artist X', 1, 0, TRUE, '',
                    '{"_lumae":{"year":2000}}', now(), now());
            INSERT INTO plugin_lumae_analysis__analysis_items
                (catalog_instance_id, projection_generation, analysis_id,
                 scalar_payload, musicnn_vector, musicnn_dimensions)
            SELECT 'catalog-a', 1, 'ai-x', scalar_payload, musicnn_vector, musicnn_dimensions
              FROM plugin_lumae_analysis__analysis_items WHERE analysis_id='ai-0';
            INSERT INTO plugin_lumae_analysis__track_analysis_links
                (catalog_instance_id, projection_generation, provider_track_id, analysis_id, status)
            VALUES ('catalog-a', 1, 'tr-x', 'ai-x', 'ready');
        """)
    relationship_db.commit()
    finish(relationship_db, candidate_lookup=lambda *_: ['ai-0'])
    candidates = candidates_by_entity(relationship_db)
    assert candidates[('album', 'artist x::album x')] == ['artist 0::album 0', 'artist 1::album 1']
    assert candidates[('artist', 'artist x')] == ['artist 0', 'artist 1']


def test_a_changed_analysis_id_is_a_changed_input(relationship_db):
    with relationship_db.cursor() as cur:
        before = rb.analysis_inputs_digest(cur, 'catalog-a', 1)
        cur.execute("UPDATE plugin_lumae_analysis__track_analysis_links SET status='missing' "
                    "WHERE provider_track_id='tr-0'")
        cur.execute("""
            INSERT INTO plugin_lumae_analysis__analysis_items
                (catalog_instance_id, projection_generation, analysis_id,
                 scalar_payload, musicnn_vector, musicnn_dimensions)
            SELECT catalog_instance_id, projection_generation, 'ai-new',
                   scalar_payload, musicnn_vector, musicnn_dimensions
              FROM plugin_lumae_analysis__analysis_items WHERE analysis_id='ai-0';
            UPDATE plugin_lumae_analysis__track_analysis_links
               SET analysis_id='ai-new', status='ready' WHERE provider_track_id='tr-0';
        """)
        assert rb.analysis_inputs_digest(cur, 'catalog-a', 1) != before


def test_a_build_with_no_neighbour_anywhere_warns(relationship_db, caplog):
    with caplog.at_level(logging.WARNING, logger='lumae.relationships'):
        finish(relationship_db, candidate_lookup=lambda *_: [])
    assert any('no similar album or artist' in record.getMessage() for record in caplog.records)


def test_a_build_with_neighbours_does_not_warn(relationship_db, caplog):
    with caplog.at_level(logging.WARNING, logger='lumae.relationships'):
        finish(relationship_db)
    assert not any('no similar album or artist' in record.getMessage() for record in caplog.records)


def test_relationship_builder_publishes_only_bounded_shortlist_candidates(relationship_db):
    calls = []
    def lookup(_vectors, limit):
        calls.append(limit)
        return ['ai-0', 'ai-4', 'not-in-this-source']
    result = finish(relationship_db, batch_size=2, candidate_lookup=lookup)
    assert result['album_count'] == result['artist_count'] == 2
    assert result['track_count'] == 8
    assert result['changes'] == 4
    assert calls == [e.RELATIONSHIP_CANDIDATE_TRACKS_PER_VECTOR] * 4
    rows = published(relationship_db)
    assert len(rows) == 4
    assert all(len(row[2]['candidates']) == 1 for row in rows)
    assert scalar(relationship_db, 'SELECT count(*) FROM plugin_lumae_analysis__relationship_build_entities') == 0
    assert scalar(relationship_db, 'SELECT count(*) FROM plugin_lumae_analysis__relationship_build_tracks') == 0


def test_a_build_logs_its_start_and_each_phase_once_at_info(relationship_db, caplog):
    # The owner's server logged a checkpoint line at INFO 3,115 times in one
    # build, 41 a second at its peak, 13% of the web log.
    caplog.set_level(logging.DEBUG, logger="lumae.relationships")
    finish(relationship_db, batch_size=1)  # a step per entity, as many builds' steps
    checkpoints = [r for r in caplog.records if r.getMessage().startswith("relationship checkpoint")]
    info = [r.getMessage().split(" phase=")[1].split()[0]
            for r in checkpoints if r.levelno == logging.INFO]
    assert info == ["fingerprints", "scoring", "publishing", "complete"]
    assert len(checkpoints) > len(info)  # the rest are DEBUG


def test_scoring_resumes_after_worker_interruption_without_repeating_completed_work(relationship_db, monkeypatch):
    db = relationship_db
    calls = []
    def lookup(*_):
        calls.append(1)
        if len(calls) == 2:
            raise KeyboardInterrupt('worker stopped')
        return ['ai-0', 'ai-4']
    with pytest.raises(KeyboardInterrupt):
        advance(db, candidate_lookup=lookup)
    assert scalar(db, 'SELECT count(*) FROM plugin_lumae_analysis__relationship_build_entities WHERE result_fp IS NOT NULL') == 1
    assert published(db) == []
    # Resume through a new DB connection, as on a restarted worker.
    other = connection_like(db)
    try:
        monkeypatch.setattr(e, '_load_relationship_inputs', lambda *_: pytest.fail('reloaded completed inputs'))
        result = finish(other, candidate_lookup=lambda *_: calls.append(1) or ['ai-0', 'ai-4'])
        assert result['generation'] == 1
        assert len(calls) == 5  # Four entities, plus the interrupted attempt only.
    finally:
        other.close()


def test_fingerprints_resume_from_saved_inputs_without_repeating_completed_entities(relationship_db, monkeypatch):
    db = relationship_db
    result = advance(db, batch_size=1)
    assert result['status'] == 'queued'
    done_key = scalar(db, 'SELECT entity_id FROM plugin_lumae_analysis__relationship_build_entities')
    monkeypatch.setattr(e, '_load_relationship_inputs', lambda *_: pytest.fail('reloaded provider query'))
    original = e._album_fingerprint
    def fingerprint(key, tracks):
        assert key != done_key
        return original(key, tracks)
    monkeypatch.setattr(e, '_album_fingerprint', fingerprint)
    assert finish(db, batch_size=1)['generation'] == 1


def test_input_change_at_publication_is_rechecked_before_publishing(relationship_db):
    db = relationship_db
    first = finish(db)
    original = published(db)
    bump_analysis_epoch(db)
    other = connection_like(db)
    try:
        def progress(phase, **_):
            if phase == 'Publishing relationship generation':
                bump_analysis_epoch(other)
        result = advance(db, progress=progress, candidate_lookup=lambda *_: [])
        assert result['status'] == 'queued'
        assert published(db) == original
        assert e.relationship_status(db, 'catalog-a')['cursor'] == first['cursor']
        assert finish(db)['generation'] == 2
    finally:
        other.close()


def test_missing_index_retains_fingerprints_and_retries(relationship_db, monkeypatch):
    def missing(*_):
        raise e.RelationshipIndexUnavailable('not ready')
    result = advance(relationship_db, candidate_lookup=missing)
    assert result['status'] == 'waiting_for_index'
    monkeypatch.setattr(e, '_load_relationship_inputs', lambda *_: pytest.fail('reloaded prepared inputs'))
    assert finish(relationship_db)['generation'] == 1


def test_expired_time_budget_still_makes_progress_after_loading_checkpoints(relationship_db, monkeypatch):
    monkeypatch.setattr(rb.Build, 'exhausted', lambda _: True)
    assert finish(relationship_db)['generation'] == 1


def test_cleanup_failure_does_not_relabel_published_generation_as_failed(relationship_db):
    db = relationship_db
    with db.cursor() as cur:
        cur.execute("""
            CREATE FUNCTION deny_relationship_cleanup() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'injected cleanup failure'; END $$;
            CREATE TRIGGER deny_cleanup BEFORE DELETE ON plugin_lumae_analysis__relationship_build_tracks
                FOR EACH ROW EXECUTE FUNCTION deny_relationship_cleanup();
        """)
    db.commit()
    first = finish(db)
    assert first['generation'] == 1
    assert e.relationship_status(db, 'catalog-a')['status'] == 'complete'
    with db.cursor() as cur:
        cur.execute('DROP TRIGGER deny_cleanup ON plugin_lumae_analysis__relationship_build_tracks')
    db.commit()
    assert finish(db, candidate_lookup=lambda *_: pytest.fail('rescored completed build')) == first
    assert scalar(db, 'SELECT count(*) FROM plugin_lumae_analysis__relationship_build_tracks') == 0


def test_temporarily_unavailable_inputs_do_not_corrupt_completed_checkpoint(relationship_db):
    db = relationship_db
    first = finish(db)
    with db.cursor() as cur:
        cur.execute("UPDATE plugin_lumae_analysis__analysis_state SET status='running'")
    db.commit()
    assert advance(db)['status'] == 'waiting_for_inputs'
    with db.cursor() as cur:
        cur.execute("UPDATE plugin_lumae_analysis__analysis_state SET status='complete'")
    db.commit()
    assert finish(db) == first


INPUT_COLUMNS = {
    'catalog_generation': ('catalog_state', 'published_generation'),
    'analysis_generation': ('analysis_state', 'projection_generation'),
    'catalog_epoch': ('catalog_state', 'catalog_epoch'),
    'analysis_epoch': ('analysis_state', 'analysis_epoch'),
}


def change_input(db, changed):
    table, column = INPUT_COLUMNS[changed]
    with db.cursor() as cur:
        value = '2' if 'generation' in changed else "'changed-epoch'"
        cur.execute(f'UPDATE plugin_lumae_analysis__{table} SET {column}={value}')
    db.commit()


@pytest.mark.parametrize('changed', ['catalog_epoch', 'analysis_epoch'])
def test_epoch_changes_discard_stale_checkpoints(relationship_db, changed):
    db = relationship_db
    advance(db, batch_size=1)
    old_id = scalar(db, 'SELECT build_id FROM plugin_lumae_analysis__relationship_builds')
    change_input(db, changed)
    result = advance(db, batch_size=1)
    assert result['status'] in ('queued', 'complete')
    assert scalar(db, 'SELECT build_id FROM plugin_lumae_analysis__relationship_builds') != old_id
    assert scalar(db, 'SELECT count(*) FROM plugin_lumae_analysis__relationship_builds') == 1


# SQ.2 (Auralscape RCA 2026-10-24): a catalogue refresh or a projection used to
# restart a build from zero, so a library that changed more often than a build
# took never got a generation.
@pytest.mark.parametrize('changed', ['catalog_generation', 'analysis_generation'])
def test_a_staged_build_finishes_its_inputs_and_queues_the_next(relationship_db, changed):
    db = relationship_db
    advance(db, batch_size=1)
    old_id = scalar(db, 'SELECT build_id FROM plugin_lumae_analysis__relationship_builds')
    change_input(db, changed)

    first = finish(db, batch_size=1)

    assert first['generation'] == 1 and first['album_count'] == 2
    assert scalar(db, 'SELECT build_id FROM plugin_lumae_analysis__relationship_builds') == old_id
    status = e.relationship_status(db, 'catalog-a')
    # Published from the inputs it read; the newer inputs wait for the next build.
    assert (status['status'], status['generation']) == ('queued', 1)
    assert (status['source_catalog_generation'], status['source_analysis_generation']) == (1, 1)
    assert len(published(db)) == 4

    # W2: the next build waits the minimum gap after this generation.
    wait = scalar(db, "SELECT EXTRACT(EPOCH FROM next_retry_at - now()) "
                      "FROM plugin_lumae_analysis__relationship_state")
    assert e.RELATIONSHIP_MIN_GAP_SECONDS - 60 < wait <= e.RELATIONSHIP_MIN_GAP_SECONDS

    second = finish(db)

    assert second['generation'] == 2
    assert scalar(db, 'SELECT build_id FROM plugin_lumae_analysis__relationship_builds') != old_id
    assert e.relationship_status(db, 'catalog-a')['status'] == 'complete'
    assert scalar(db, "SELECT next_retry_at FROM plugin_lumae_analysis__relationship_state") is None


def _wait_seconds(db):
    return scalar(db, "SELECT EXTRACT(EPOCH FROM next_retry_at - now()) "
                      "FROM plugin_lumae_analysis__relationship_state")


def test_rebuild_requests_are_spaced_after_the_last_generation(relationship_db, monkeypatch):
    """W2: the first generation starts at once; later requests wait 15 minutes
    after the request and 6 hours after the last published generation, and the
    watchdog's pick honours it."""
    db = relationship_db
    mod = load_plugin()
    monkeypatch.setattr(e, 'wake_runners', lambda *_args, **_kwargs: None)
    assert e.claim_relationship_preparation(db, 'catalog-a') is True
    assert scalar(db, "SELECT next_retry_at FROM plugin_lumae_analysis__relationship_state") is None
    assert mod.next_relationship_run(db=db) is not None
    finish(db)

    # Published an hour ago: the gap leaves five more hours.
    with db.cursor() as cur:
        cur.execute("UPDATE plugin_lumae_analysis__relationship_state "
                    "SET completed_at=now() - interval '1 hour'")
    db.commit()
    assert e.claim_relationship_preparation(db, 'catalog-a') is True
    assert 5 * 3600 - 60 < _wait_seconds(db) <= 5 * 3600
    assert mod.next_relationship_run(db=db) is None
    # A second request while queued neither claims again nor moves the wait.
    assert e.claim_relationship_preparation(db, 'catalog-a') is False
    assert 5 * 3600 - 60 < _wait_seconds(db) <= 5 * 3600

    # Published a day ago: only the quiet period applies.
    finish(db)
    with db.cursor() as cur:
        cur.execute("UPDATE plugin_lumae_analysis__relationship_state "
                    "SET completed_at=now() - interval '1 day'")
    db.commit()
    assert e.claim_relationship_preparation(db, 'catalog-a') is True
    assert e.RELATIONSHIP_QUIET_SECONDS - 60 < _wait_seconds(db) <= e.RELATIONSHIP_QUIET_SECONDS
    assert mod.next_relationship_run(db=db) is None


def test_a_forced_rebuild_starts_now_and_pulls_a_waiting_one_in(relationship_db, monkeypatch):
    db = relationship_db
    mod = load_plugin()
    woken = []
    monkeypatch.setattr(e, 'wake_runners', lambda _db, reason, **_kwargs: woken.append(reason))
    finish(db)
    assert e.claim_relationship_preparation(db, 'catalog-a') is True
    assert _wait_seconds(db) > 0

    assert e.claim_relationship_preparation(db, 'catalog-a', force=True) is True

    assert scalar(db, "SELECT next_retry_at FROM plugin_lumae_analysis__relationship_state") is None
    assert mod.next_relationship_run(db=db) is not None
    assert woken == ["relationship_preparation_admitted"] * 2


def test_a_request_late_in_the_wait_keeps_it(relationship_db, monkeypatch):
    """W2: a queued build is not claimed again however long it has waited. The
    claim clears completed_at, so a claim more than ENRICHMENT_STALE_HOURS into
    the wait spaced the build by the quiet period alone: a library that kept
    changing was rebuilt every 2¼ hours instead of every 6."""
    db = relationship_db
    mod = load_plugin()
    monkeypatch.setattr(e, 'wake_runners', lambda *_args, **_kwargs: None)
    finish(db)
    with db.cursor() as cur:
        cur.execute("UPDATE plugin_lumae_analysis__relationship_state "
                    "SET completed_at=now() - interval '1 hour'")
    db.commit()
    assert e.claim_relationship_preparation(db, 'catalog-a') is True

    # Three hours into the five-hour wait.
    with db.cursor() as cur:
        cur.execute("UPDATE plugin_lumae_analysis__relationship_state "
                    "SET started_at=started_at - interval '3 hours', "
                    "    updated_at=updated_at - interval '3 hours', "
                    "    next_retry_at=next_retry_at - interval '3 hours'")
    db.commit()
    assert e.claim_relationship_preparation(db, 'catalog-a') is False
    assert 2 * 3600 - 60 < _wait_seconds(db) <= 2 * 3600
    assert mod.next_relationship_run(db=db) is None

    # A build whose runner went away is still claimed again.
    with db.cursor() as cur:
        cur.execute("UPDATE plugin_lumae_analysis__relationship_state "
                    "SET status='running', next_retry_at=NULL")
    db.commit()
    assert e.claim_relationship_preparation(db, 'catalog-a') is True


def test_inputs_changing_before_they_are_staged_still_restart(relationship_db, monkeypatch):
    db = relationship_db
    original = e._load_relationship_inputs

    def load_then_change(cur, source):
        rows = original(cur, source)
        other = connection_like(db)
        try:
            change_input(other, 'catalog_generation')
        finally:
            other.close()
        return rows

    monkeypatch.setattr(e, '_load_relationship_inputs', load_then_change)
    result = advance(db, batch_size=1)
    assert result['status'] == 'queued'
    assert 'changed' in result['reason']
    assert scalar(db, 'SELECT inputs_ready FROM plugin_lumae_analysis__relationship_builds') is False


def republish_analysis(db, change_sql=None):
    """Publish analysis generation N+1 as a copy of N, optionally edited."""
    with db.cursor() as cur:
        cur.execute("SELECT projection_generation FROM plugin_lumae_analysis__analysis_state")
        generation = cur.fetchone()[0]
        for table in ('analysis_items', 'track_analysis_links'):
            cur.execute(f"""
                CREATE TEMP TABLE copied ON COMMIT DROP AS
                SELECT * FROM plugin_lumae_analysis__{table} WHERE projection_generation=%s;
                UPDATE copied SET projection_generation=projection_generation+1;
                INSERT INTO plugin_lumae_analysis__{table} SELECT * FROM copied;
                DROP TABLE copied;
            """, (generation,))
        if change_sql:
            cur.execute(change_sql, (generation + 1,))
        cur.execute("UPDATE plugin_lumae_analysis__analysis_state SET projection_generation=%s",
                    (generation + 1,))
    db.commit()
    return generation + 1


def test_relationship_identity_digests_the_analysis_inputs_not_the_generation(relationship_db):
    db = relationship_db
    with db.cursor() as cur:
        before = rb.input_identity(cur, 'catalog-a')
    db.rollback()
    assert 'analysis_generation' not in before
    republish_analysis(db)
    with db.cursor() as cur:
        assert rb.input_identity(cur, 'catalog-a') == before
    db.rollback()
    # UMAP coordinates share the payload but are not a relationship input.
    republish_analysis(db, "UPDATE plugin_lumae_analysis__analysis_items "
                           "SET scalar_payload=scalar_payload||'{\"umap\":{\"x\":1,\"y\":2}}' "
                           "WHERE projection_generation=%s")
    with db.cursor() as cur:
        assert rb.input_identity(cur, 'catalog-a') == before
    db.rollback()
    for change in (
        "UPDATE plugin_lumae_analysis__analysis_items SET scalar_payload='{\"energy\":0.5}' "
        "WHERE projection_generation=%s AND analysis_id='ai-1'",
        "UPDATE plugin_lumae_analysis__analysis_items SET musicnn_fp='changed' "
        "WHERE projection_generation=%s AND analysis_id='ai-2'",
        "UPDATE plugin_lumae_analysis__track_analysis_links SET status='pending' "
        "WHERE projection_generation=%s AND provider_track_id='tr-3'",
    ):
        republish_analysis(db, change)
        with db.cursor() as cur:
            changed = rb.input_identity(cur, 'catalog-a')
        db.rollback()
        assert changed['analysis_inputs'] != before['analysis_inputs'], change
        before = changed


def test_same_inputs_in_a_new_analysis_generation_keep_the_checkpoint(relationship_db):
    db = relationship_db
    advance(db, batch_size=1)
    build_id = scalar(db, 'SELECT build_id FROM plugin_lumae_analysis__relationship_builds')
    generation = republish_analysis(db)
    finish(db)
    assert scalar(db, 'SELECT build_id FROM plugin_lumae_analysis__relationship_builds') == build_id
    assert e.relationship_status(db, 'catalog-a')['source_analysis_generation'] == generation


def test_completed_relationships_are_current_for_a_generation_with_the_same_inputs(relationship_db):
    db = relationship_db
    first = finish(db)
    before = published(db)
    generation = republish_analysis(db)
    # No rescoring and no new relationship generation: the completed build is
    # recorded as current for the new analysis generation.
    assert finish(db, candidate_lookup=lambda *_: pytest.fail('rescored unchanged inputs')) == first
    assert published(db) == before
    status = e.relationship_status(db, 'catalog-a')
    assert status['generation'] == first['generation']
    assert status['source_analysis_generation'] == generation


def test_generation_republished_and_pruned_while_loading_inputs_reloads_them(relationship_db, monkeypatch):
    """A projection may publish identical inputs as N+1 and prune N between
    the build's initialize() and its input load. The digest still matches, so
    only the generation check stops an empty load from publishing deletions."""
    db = relationship_db
    other = connection_like(db)
    load = e._load_relationship_inputs
    raced = []

    def racing_load(cur, source):
        if not raced:
            loaded = source['analysis']['generation']
            raced.append(republish_analysis(other))
            with other.cursor() as ocur:
                for table in ('analysis_items', 'track_analysis_links'):
                    ocur.execute(f'DELETE FROM plugin_lumae_analysis__{table} '
                                 'WHERE projection_generation=%s', (loaded,))
            other.commit()
        return load(cur, source)

    monkeypatch.setattr(e, '_load_relationship_inputs', racing_load)
    try:
        result = finish(db)
    finally:
        other.close()
    assert raced == [2]
    assert (result['album_count'], result['artist_count'], result['track_count']) == (2, 2, 8)
    assert len(published(db)) == 4
    assert scalar(db, "SELECT count(*) FROM plugin_lumae_analysis__relationship_changes "
                      "WHERE operation='delete'") == 0
    assert e.relationship_status(db, 'catalog-a')['source_analysis_generation'] == 2

def bump_analysis_epoch(db):
    with db.cursor() as cur:
        cur.execute("UPDATE plugin_lumae_analysis__analysis_state SET analysis_epoch=analysis_epoch||'-next'")
    db.commit()


def republish_catalog(db, change_sql=None):
    """Publish catalogue generation N+1 as a copy of N, optionally edited, and
    drop N as a scan does. ``change_sql`` takes the new generation once."""
    with db.cursor() as cur:
        cur.execute("SELECT published_generation FROM plugin_lumae_analysis__catalog_state")
        generation = cur.fetchone()[0]
        for table in ('catalog_artists', 'catalog_albums', 'catalog_tracks'):
            cur.execute(f"""
                CREATE TEMP TABLE copied ON COMMIT DROP AS
                SELECT * FROM plugin_lumae_analysis__{table} WHERE published_generation=%s;
                UPDATE copied SET published_generation=published_generation+1;
                DELETE FROM plugin_lumae_analysis__{table} WHERE published_generation=%s;
                INSERT INTO plugin_lumae_analysis__{table} SELECT * FROM copied;
                DROP TABLE copied;
            """, (generation, generation))
        if change_sql:
            cur.execute(change_sql, (generation + 1,))
        cur.execute("UPDATE plugin_lumae_analysis__catalog_state SET published_generation=%s",
                    (generation + 1,))
    db.commit()
    return generation + 1


def build_id(db):
    return scalar(db, 'SELECT build_id FROM plugin_lumae_analysis__relationship_builds')


def rows_by_entity(db):
    return {(kind, key): payload for kind, key, payload in published(db)}


NO_RESCORING = {'candidate_lookup': lambda *_: pytest.fail('scored unchanged inputs again')}
RENAME_FIRST_COVER = ("UPDATE plugin_lumae_analysis__catalog_tracks SET cover_art_id='mf-renamed' "
                      "WHERE published_generation=%s AND track_id='tr-0'")


# RCA 2026-11-27: the music server renamed the cover ids of a few songs a day,
# every scan published a catalogue generation, and each generation scored the
# whole library again.
def test_relationship_identity_digests_the_catalogue_inputs_not_the_generation(relationship_db):
    db = relationship_db

    def identity():
        with db.cursor() as cur:
            found = rb.input_identity(cur, 'catalog-a')
        db.rollback()
        return found

    before = identity()
    assert 'catalog_generation' not in before
    republish_catalog(db)
    assert identity() == before
    # Neither a cover id nor a field the build does not read is an input.
    for unread in (
        RENAME_FIRST_COVER,
        "UPDATE plugin_lumae_analysis__catalog_artists SET cover_art_id='ar-renamed' "
        "WHERE published_generation=%s",
        "UPDATE plugin_lumae_analysis__catalog_tracks SET title='Renamed', metadata_fp='changed', "
        "payload=payload||'{\"played\":\"2026-11-27T10:00:00Z\"}' WHERE published_generation=%s",
    ):
        republish_catalog(db, unread)
        assert identity() == before, unread
    for change in (
        "UPDATE plugin_lumae_analysis__catalog_albums SET name='Renamed album' "
        "WHERE published_generation=%s AND album_id='al-0'",
        "UPDATE plugin_lumae_analysis__catalog_tracks SET artist_display='Another artist' "
        "WHERE published_generation=%s AND track_id='tr-1'",
        "UPDATE plugin_lumae_analysis__catalog_tracks SET track_number=9 "
        "WHERE published_generation=%s AND track_id='tr-2'",
        "UPDATE plugin_lumae_analysis__catalog_tracks SET payload='{\"_lumae\":{\"year\":1999}}' "
        "WHERE published_generation=%s AND track_id='tr-3'",
        "UPDATE plugin_lumae_analysis__catalog_tracks SET available=FALSE "
        "WHERE published_generation=%s AND track_id='tr-4'",
    ):
        republish_catalog(db, change)
        changed = identity()
        assert changed['catalog_inputs'] != before['catalog_inputs'], change
        assert changed['analysis_inputs'] == before['analysis_inputs']
        before = changed


def test_a_catalogue_generation_that_only_renames_a_cover_refreshes_it_without_scoring(
        relationship_db, caplog):
    db = relationship_db
    first = finish(db)
    before, build = rows_by_entity(db), build_id(db)
    album, other = ('album', 'artist 0::album 0'), ('album', 'artist 1::album 1')
    assert before[album]['coverItemId'] == 'tr-0'
    assert [row['coverItemId'] for row in before[other]['candidates']] == ['tr-0']

    generation = republish_catalog(db, RENAME_FIRST_COVER)
    with caplog.at_level(logging.INFO, logger='lumae.relationships'):
        second = finish(db, **NO_RESCORING)

    assert build_id(db) == build
    after = rows_by_entity(db)
    # The album's own row and the row that names it as a candidate.
    assert after[album] == {**before[album], 'coverItemId': 'mf-renamed'}
    assert [row['coverItemId'] for row in after[other]['candidates']] == ['mf-renamed']
    assert {key: row for key, row in after.items() if key[0] == 'artist'} == \
           {key: row for key, row in before.items() if key[0] == 'artist'}
    assert (second['generation'], second['changes']) == (first['generation'] + 1, 2)
    status = e.relationship_status(db, 'catalog-a')
    assert (status['status'], status['generation']) == ('complete', second['generation'])
    assert status['source_catalog_generation'] == generation
    assert status['cursor'] == second['cursor']
    assert scalar(db, 'SELECT count(DISTINCT result_generation) '
                      'FROM plugin_lumae_analysis__relationship_results') == 1
    delta = e.read_relationship_changes(db, first['cursor'])
    assert [(row['entity_type'], row['entity_id'], row['operation'], row['generation'])
            for row in delta['changes']] == [
        (*album, 'upsert', second['generation']), (*other, 'upsert', second['generation'])]
    assert delta['changes'][0]['payload'] == after[album]
    assert delta['head_cursor'] == second['cursor']
    assert any('covers refreshed' in record.getMessage() for record in caplog.records)

    # The refreshed rows are the ones a build from nothing publishes.
    bump_analysis_epoch(db)
    rebuilt = finish(db)
    assert build_id(db) != build
    assert rebuilt['changes'] == 0 and rows_by_entity(db) == after


def test_a_catalogue_generation_that_changes_no_input_and_no_cover_is_only_recorded(relationship_db):
    db = relationship_db
    first = finish(db)
    before, build = published(db), build_id(db)
    generation = republish_catalog(
        db, "UPDATE plugin_lumae_analysis__catalog_tracks SET title='Renamed' "
            "WHERE published_generation=%s")

    assert finish(db, **NO_RESCORING) == first

    assert build_id(db) == build and published(db) == before
    status = e.relationship_status(db, 'catalog-a')
    assert (status['status'], status['generation'], status['cursor']) == (
        'complete', first['generation'], first['cursor'])
    assert status['source_catalog_generation'] == generation
    assert scalar(db, 'SELECT count(*) FROM plugin_lumae_analysis__relationship_changes') == \
           first['changes']
    # Current now: a further step reads the catalogue's covers no more.
    assert finish(db, **NO_RESCORING) == first


def test_a_catalogue_generation_that_changes_an_input_is_scored_again(relationship_db):
    db = relationship_db
    first = finish(db)
    build = build_id(db)
    generation = republish_catalog(
        db, "UPDATE plugin_lumae_analysis__catalog_albums SET name='Renamed album' "
            "WHERE published_generation=%s AND album_id='al-0'")

    second = finish(db)

    assert build_id(db) != build
    assert second['generation'] == first['generation'] + 1
    assert ('album', 'artist 0::renamed album') in rows_by_entity(db)
    assert e.relationship_status(db, 'catalog-a')['source_catalog_generation'] == generation


def test_a_build_staged_before_a_cover_was_renamed_publishes_then_refreshes(relationship_db):
    db = relationship_db
    advance(db, batch_size=1)
    build = build_id(db)
    assert scalar(db, 'SELECT inputs_ready FROM plugin_lumae_analysis__relationship_builds')
    generation = republish_catalog(db, RENAME_FIRST_COVER)

    result = finish(db, batch_size=1)

    # It kept its staged inputs, published them, and took the new cover id.
    assert build_id(db) == build
    assert rows_by_entity(db)[('album', 'artist 0::album 0')]['coverItemId'] == 'mf-renamed'
    assert (result['generation'], result['changes']) == (2, 2)
    status = e.relationship_status(db, 'catalog-a')
    assert (status['status'], status['source_catalog_generation']) == ('complete', generation)
    assert status['cursor'] == result['cursor']


def test_a_cover_refresh_that_loses_the_catalogue_under_it_is_tried_again(
        relationship_db, monkeypatch):
    db = relationship_db
    first = finish(db)
    republish_catalog(db, RENAME_FIRST_COVER)
    original = e._load_relationship_inputs

    def load_then_republish(cur, source):
        rows = original(cur, source)
        other = connection_like(db)
        try:
            republish_catalog(other)
        finally:
            other.close()
        return rows

    monkeypatch.setattr(e, '_load_relationship_inputs', load_then_republish)
    result = advance(db, **NO_RESCORING)
    assert result['status'] == 'queued' and 'changed while refreshing' in result['reason']
    assert e.relationship_status(db, 'catalog-a')['generation'] == first['generation']

    monkeypatch.setattr(e, '_load_relationship_inputs', original)
    second = finish(db, **NO_RESCORING)
    assert second['generation'] == first['generation'] + 1
    status = e.relationship_status(db, 'catalog-a')
    assert (status['status'], status['source_catalog_generation']) == ('complete', 3)
    assert rows_by_entity(db)[('album', 'artist 0::album 0')]['coverItemId'] == 'mf-renamed'


def test_failed_publication_keeps_previous_rows_and_cursor_and_resumes(relationship_db, monkeypatch):
    db = relationship_db
    finish(db)
    before = published(db)
    before_cursor = e.relationship_status(db, 'catalog-a')['cursor']
    db.commit()
    bump_analysis_epoch(db)
    compact = e.compact_change_journal
    def fail_after_publication_writes(*args, **kwargs):
        raise RuntimeError('injected publication failure')
    monkeypatch.setattr(e, 'compact_change_journal', fail_after_publication_writes)
    with pytest.raises(RuntimeError, match='injected publication failure'):
        advance(db, candidate_lookup=lambda *_: [])
    assert published(db) == before
    assert e.relationship_status(db, 'catalog-a')['cursor'] == before_cursor
    assert scalar(db, 'SELECT count(*) FROM plugin_lumae_analysis__relationship_changes') == 4
    assert e.relationship_bootstrap_page(db, 'catalog-a')['relationships']
    db.commit()
    monkeypatch.setattr(e, 'compact_change_journal', compact)
    result = finish(db, candidate_lookup=lambda *_: pytest.fail('rescored staged results'))
    assert result['generation'] == 2
    assert result['changes'] == 4
    assert all(row[2]['candidates'] == [] for row in published(db))


def test_progress_callback_cannot_commit_partial_publication_and_no_lock_during_scoring(relationship_db):
    db = relationship_db
    other = connection_like(db)
    notifications = []
    def progress(phase, current=None, total=None):
        db.commit()  # Exactly what the production progress callback does.
        notifications.append((phase, current, total))
        assert scalar(other, 'SELECT result_generation FROM plugin_lumae_analysis__relationship_state') == 0
        other.commit()
    def lookup(*_):
        with other.cursor() as cur:
            cur.execute('SELECT * FROM plugin_lumae_analysis__relationship_state FOR UPDATE NOWAIT')
        other.rollback()
        return ['ai-0', 'ai-4']
    try:
        result = finish(db, candidate_lookup=lookup, progress=progress)
        assert result['generation'] == 1
        assert any('Albums' in p[0] and p[2] == 2 for p in notifications)
    finally:
        other.close()


def test_concurrent_worker_coalesces_and_publication_lock_wait_retries_staging(relationship_db):
    db = relationship_db
    other = connection_like(db)
    try:
        with other.cursor() as cur:
            cur.execute("SELECT pg_advisory_lock(hashtext('lumae.relationships'), hashtext('catalog-a'))")
        other.commit()
        assert advance(db)['status'] == 'coalesced'
        with other.cursor() as cur:
            cur.execute("SELECT pg_advisory_unlock(hashtext('lumae.relationships'), hashtext('catalog-a'))")
        other.commit()
        def progress(phase, **_):
            if phase == 'Publishing relationship generation':
                with other.cursor() as cur:
                    cur.execute('SELECT * FROM plugin_lumae_analysis__analysis_state FOR UPDATE')
        result = advance(db, progress=progress)
        assert result['status'] == 'queued'
        assert scalar(db, "SELECT progress->'error'->>'sqlstate' FROM plugin_lumae_analysis__relationship_builds") == '55P03'
        assert published(db) == []
        other.rollback()
        assert finish(db, candidate_lookup=lambda *_: pytest.fail('rescored after lock wait'))['generation'] == 1
    finally:
        other.close()


def test_real_statement_timeout_records_phase_and_sqlstate_then_recovers(relationship_db, monkeypatch, caplog):
    db = relationship_db
    original = e._load_relationship_inputs
    def slow_query(cur, source):
        cur.execute("SET LOCAL statement_timeout='20ms'")
        cur.execute('SELECT pg_sleep(1)')
    monkeypatch.setattr(e, '_load_relationship_inputs', slow_query)
    with pytest.raises(psycopg2.errors.QueryCanceled):
        advance(db)
    diagnostic = scalar(db, 'SELECT progress FROM plugin_lumae_analysis__relationship_builds')
    assert diagnostic['error']['phase'] == 'input_loading'
    assert diagnostic['error']['sqlstate'] == '57014'
    assert diagnostic['timings_ms']['input_loading'] > 0
    assert 'sqlstate=57014' in caplog.text
    assert published(db) == []
    monkeypatch.setattr(e, '_load_relationship_inputs', original)
    assert finish(db)['generation'] == 1


def test_completed_build_does_not_republish_and_unchanged_rebuild_has_no_delta(relationship_db):
    db = relationship_db
    first = finish(db)
    assert finish(db, candidate_lookup=lambda *_: pytest.fail('rebuilt current generation')) == first
    bump_analysis_epoch(db)
    second = finish(db)
    assert second['generation'] == 2
    assert second['changes'] == 0
    assert second['cursor'] == first['cursor']


def test_removed_entity_produces_delete_delta_and_atomic_empty_generation(relationship_db):
    db = relationship_db
    first = finish(db)
    with db.cursor() as cur:
        cur.execute("UPDATE plugin_lumae_analysis__catalog_tracks SET available=FALSE")
    db.commit()
    bump_analysis_epoch(db)
    second = finish(db)
    assert second['album_count'] == second['artist_count'] == second['track_count'] == 0
    assert second['changes'] == 4
    assert published(db) == []
    delta = e.read_relationship_changes(db, first['cursor'])
    assert len(delta['changes']) == 4
    assert all(row['operation'] == 'delete' for row in delta['changes'])


def test_reconcile_checkpoint_is_deferred_without_failure_backoff(monkeypatch):
    mod = load_plugin()
    events, retries = [], []
    monkeypatch.setattr(mod, 'begin_event', lambda *_args, **_kwargs: 1)
    monkeypatch.setattr(mod, '_safe_progress', lambda *_args, **_kwargs: None)
    monkeypatch.setattr(mod, 'finish_event', lambda *args, **kwargs: events.append((args, kwargs)))
    monkeypatch.setattr(mod, 'update_work_retry', lambda *args, **kwargs: retries.append(kwargs))
    result = mod._run_reconcile_action(object(), 'relationships', 'server-a', 'catalog-a',
                                       'catalog-a', 0, lambda: {'status': 'queued'})
    assert result == {'status': 'queued'}
    assert retries == [{'failed': False}]
    assert events[0][0][2] == 'deferred'


def test_reconcile_keeps_the_wait_a_published_generation_stored(monkeypatch):
    """W2: a generation published from older inputs leaves the next build's
    wait in place; the watchdog's success bookkeeping must not clear it."""
    mod = load_plugin()
    retries = []
    monkeypatch.setattr(mod, 'begin_event', lambda *_args, **_kwargs: 1)
    monkeypatch.setattr(mod, '_safe_progress', lambda *_args, **_kwargs: None)
    monkeypatch.setattr(mod, 'finish_event', lambda *_args, **_kwargs: None)
    monkeypatch.setattr(mod, 'update_work_retry', lambda *args, **kwargs: retries.append(kwargs))
    mod._run_reconcile_action(object(), 'relationships', 'server-a', 'catalog-a',
                              'catalog-a', 0, lambda: {'status': 'complete', 'generation': 2})
    assert retries == [{'work_key': 'catalog-a', 'failed': False, 'keep_next_retry': True}]


def test_settings_shows_saved_progress(monkeypatch):
    mod = load_plugin()
    monkeypatch.setattr(mod, 'get_db', lambda: object())
    monkeypatch.setattr(mod, 'resolve_catalog_source', lambda _: [readiness_source()])
    monkeypatch.setattr(mod, 'relationship_status', lambda *_: {
        'status': 'queued', 'build_progress': {'counts': {
            'fingerprints_done': 2970, 'albums': 2100, 'artists': 870,
            'albums_done': 420, 'artists_done': 0,
        }},
    })
    page = mod.render_relationship_status_panel()
    assert 'Album similarities: 420 / 2,100.' in page
    assert 'Artist similarities: 0 / 870.' in page
