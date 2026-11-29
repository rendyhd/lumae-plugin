"""Checkpointed relationship preparation with a short atomic publication.

The session advisory lock owns computation, including across checkpoint commits.
Published rows are never used as scratch space. A digest of the catalogue
rows the build reads, a digest of the analysis rows it reads, AND both epochs
pin all checkpoints; the final transaction locks and revalidates their source
rows.

Neither digest holds a generation number, and the catalogue digest leaves out
the cover ids: a cover is copied into the published rows, it is not scored. A
catalogue generation that changes nothing the build reads therefore keeps a
completed build current, and one that only changes cover ids is published by
``Build.refresh_covers``, which rewrites the cover ids of the published rows
without scoring anything (RCA 2026-11-27: a music server that renamed the
cover ids of a few songs a day had every album and artist scored again, 16
to 38 minutes, for each catalogue generation).

Once a build has staged its inputs it no longer reads the live catalogue or
analysis: a newer catalogue or analysis digest no longer restarts
it (SQ.2). It finishes and publishes the generation it started, recording the
generations it read, and leaves the state queued, so the next build starts
from the newer inputs. Before, every catalogue change restarted the build from
zero, and on a library that changes more often than a build takes, no
generation was ever published. A different epoch, server or algorithm still
restarts it: those can change what the staged rows mean.
"""

from contextlib import contextmanager
import io
import json
import logging
import time
import uuid

import numpy as np
from psycopg2.extras import execute_values

from . import migrations
from .catalog import CatalogScanError, canonical_json, opaque_cursor

log = logging.getLogger("lumae.relationships")
# 2: staged inputs carry each track's analysis id, which scoring reads. A build
# staged by an older version can't finish here, so it starts again.
# 3: the identity digests the catalogue inputs instead of naming the catalogue
# generation, and a build records the generation it staged.
BUILD_FORMAT_VERSION = 3
CHECKPOINT_SIZE = 16


def t(name):
    from plugin.api import table
    return table(name)


class InputsChanged(CatalogScanError):
    pass


class InputsNotPublished(InputsChanged):
    """No published catalogue and sonic analysis to start (or resume) from.

    Unlike inputs that move under a running build, nothing is gained by trying
    again at once: the build waits for a publication to queue it, or for its
    retry time."""


# How long a build that found no published inputs waits before it looks again
# (a publication queues it sooner through claim_relationship_preparation).
WAITING_FOR_INPUTS_RETRY_SECONDS = 300


# The identity fields a staged build must share with the live inputs to be
# finished (SQ.2); the generations and the analysis digest may move on.
SNAPSHOT_SOURCE_FIELDS = (
    "server_id", "catalog_epoch", "analysis_epoch", "algorithm_version", "scoring_revision",
    "build_format_version",
)


def same_snapshot_source(staged, live):
    """Whether staged inputs still describe the live source (SQ.2)."""
    return all((staged or {}).get(key) == (live or {}).get(key) for key in SNAPSHOT_SOURCE_FIELDS)


def migrate_relationship_builds(cur):
    cur.execute(f"""
        CREATE TABLE IF NOT EXISTS {t('relationship_builds')} (
            catalog_instance_id TEXT PRIMARY KEY
                REFERENCES {t('relationship_state')}(catalog_instance_id) ON DELETE CASCADE,
            build_id TEXT NOT NULL,
            input_identity JSONB NOT NULL,
            inputs_ready BOOLEAN NOT NULL DEFAULT FALSE,
            phase TEXT NOT NULL DEFAULT 'fingerprints',
            track_count BIGINT NOT NULL DEFAULT 0,
            album_count BIGINT NOT NULL DEFAULT 0,
            artist_count BIGINT NOT NULL DEFAULT 0,
            progress JSONB NOT NULL DEFAULT '{{}}',
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
    """)
    cur.execute(f"""
        CREATE TABLE IF NOT EXISTS {t('relationship_build_entities')} (
            catalog_instance_id TEXT NOT NULL
                REFERENCES {t('relationship_builds')}(catalog_instance_id) ON DELETE CASCADE,
            entity_type TEXT NOT NULL,
            entity_id TEXT NOT NULL,
            fingerprint BYTEA NOT NULL,
            payload JSONB,
            result_fp TEXT,
            PRIMARY KEY (catalog_instance_id, entity_type, entity_id)
        )
    """)
    cur.execute(f"""
        CREATE TABLE IF NOT EXISTS {t('relationship_build_tracks')} (
            catalog_instance_id TEXT NOT NULL
                REFERENCES {t('relationship_builds')}(catalog_instance_id) ON DELETE CASCADE,
            track_id TEXT NOT NULL,
            album_key TEXT,
            artist_key TEXT NOT NULL,
            input_order BIGINT NOT NULL,
            input_payload JSONB NOT NULL,
            embedding BYTEA NOT NULL,
            PRIMARY KEY (catalog_instance_id, track_id)
        )
    """)
    # Every step reads the staged tracks in input order.
    migrations.ensure_index(cur, f"""
        CREATE INDEX IF NOT EXISTS {t('relationship_build_tracks_order_idx')}
        ON {t('relationship_build_tracks')} (catalog_instance_id, input_order)
    """)


def pack_entity(entity):
    """Store ndarray values as binary arrays, without pickle or precision loss."""
    arrays = {}

    def encode(value):
        if isinstance(value, np.ndarray):
            key = f"v{len(arrays)}"
            arrays[key] = value
            return {"__ndarray__": key}
        if isinstance(value, np.generic):
            return value.item()
        if isinstance(value, dict):
            return {key: encode(item) for key, item in value.items()}
        if isinstance(value, (list, tuple)):
            return [encode(item) for item in value]
        return value

    # Catalogue canonical_json strips provider paths/URLs. Here 'path' is the
    # album's sonic trajectory, so use lossless JSON for our own typed metadata.
    metadata = json.dumps(encode(entity), sort_keys=True, separators=(',', ':'),
                          ensure_ascii=False, allow_nan=False).encode("utf-8")
    stream = io.BytesIO()
    np.savez(stream, metadata=np.frombuffer(metadata, dtype=np.uint8), **arrays)
    return stream.getvalue()


def unpack_entity(blob):
    with np.load(io.BytesIO(bytes(blob)), allow_pickle=False) as archive:
        def decode(value):
            if isinstance(value, dict):
                if set(value) == {"__ndarray__"}:
                    return archive[value["__ndarray__"]].copy()
                return {key: decode(item) for key, item in value.items()}
            if isinstance(value, list):
                return [decode(item) for item in value]
            return value
        return decode(json.loads(archive["metadata"].tobytes().decode("utf-8")))


class PackedEntities(dict):
    """Entity blobs by key, unpacked on first read (``[key]``) and kept.

    A scoring step reads only the entities it scores and their candidates, not
    the whole checkpoint. Read entities by ``[key]``; other accessors see the
    blobs of entities not read yet."""

    def __getitem__(self, key):
        value = dict.__getitem__(self, key)
        if not isinstance(value, dict):
            value = unpack_entity(value)
            dict.__setitem__(self, key, value)
        return value


def analysis_inputs_digest(cur, source_id, generation):
    """Digest of the sonic analysis inputs a relationship build reads.

    ``_load_relationship_inputs`` uses only ready links with their analysis id
    (how the index names the track), and from their items the MusicNN vector
    and the scalar payload (energy and mood). The UMAP
    coordinates stored in the same payload are not used. A new projection
    generation that carries these rows unchanged keeps the same digest, so it
    neither restarts a running build nor requires a rebuild.
    """
    # One MD5 per input row, then one SHA-256 over them in track order. OFFSET 0
    # keeps the sort on (track, digest) pairs instead of whole item rows.
    cur.execute(f"""
        SELECT encode(sha256(convert_to(COALESCE(
                   string_agg(row_digest, '' ORDER BY provider_track_id), ''), 'UTF8')), 'hex'),
               count(*)
          FROM (
            SELECT ln.provider_track_id,
                   md5(ROW(ln.provider_track_id, ln.analysis_id, ai.musicnn_dimensions,
                           COALESCE(ai.musicnn_fp, encode(sha256(ai.musicnn_vector), 'hex')),
                           ai.scalar_payload - 'umap')::text) AS row_digest
              FROM {t('track_analysis_links')} ln
              JOIN {t('analysis_items')} ai
                ON ai.catalog_instance_id=ln.catalog_instance_id
               AND ai.projection_generation=ln.projection_generation
               AND ai.analysis_id=ln.analysis_id
             WHERE ln.catalog_instance_id=%s AND ln.projection_generation=%s
               AND ln.status='ready'
            OFFSET 0
          ) inputs
    """, (source_id, generation))
    digest, count = cur.fetchone()
    return f"{int(count)}:{digest}"


def catalog_inputs_digest(cur, source_id, catalog_generation, analysis_generation):
    """Digest of the catalogue inputs a relationship build scores.

    The rows and columns ``_load_relationship_inputs`` reads from the
    catalogue, without the cover ids: which tracks, their album and artist
    names, and their order in the album. A catalogue generation that carries
    these unchanged keeps the same digest, so it neither restarts a running
    build nor requires a rebuild. Cover ids are copied into the published rows
    and never scored; ``Build.refresh_covers`` follows them.
    """
    cur.execute(f"""
        SELECT encode(sha256(convert_to(COALESCE(
                   string_agg(row_digest, '' ORDER BY track_id, row_digest), ''), 'UTF8')), 'hex'),
               count(*)
          FROM (
            SELECT tr.track_id,
                   md5(ROW(tr.track_id, tr.album_id, al.name, al.album_artist_display,
                           tr.artist_display, tr.disc_number, tr.track_number,
                           tr.payload->'_lumae'->'album',
                           tr.payload->'_lumae'->'year')::text) AS row_digest
              FROM {t('catalog_tracks')} tr
              JOIN {t('track_analysis_links')} ln
                ON ln.catalog_instance_id=tr.catalog_instance_id
               AND ln.projection_generation=%s
               AND ln.provider_track_id=tr.track_id
               AND ln.status='ready'
              JOIN {t('analysis_items')} ai
                ON ai.catalog_instance_id=ln.catalog_instance_id
               AND ai.projection_generation=ln.projection_generation
               AND ai.analysis_id=ln.analysis_id
              LEFT JOIN {t('catalog_albums')} al
                ON al.catalog_instance_id=tr.catalog_instance_id
               AND al.published_generation=tr.published_generation
               AND al.album_id=tr.album_id
             WHERE tr.catalog_instance_id=%s AND tr.published_generation=%s
               AND tr.available=TRUE AND tr.analysis_eligible=TRUE
            OFFSET 0
          ) inputs
    """, (analysis_generation, source_id, catalog_generation))
    digest, count = cur.fetchone()
    return f"{int(count)}:{digest}"


def input_identity(cur, source_id, lock=False):
    return input_state(cur, source_id, lock=lock)[0]


def input_state(cur, source_id, lock=False):
    """Return ``(identity, analysis_generation, catalog_generation)``.

    The identity pins the catalogue and the analysis each by a digest of the
    rows the build reads, not by their generation numbers.
    """
    from .catalog_enrichment import RELATIONSHIP_ALGORITHM_VERSION, RELATIONSHIP_SCORING_REVISION
    cur.execute(f"""
        SELECT s.current_core_server_id, s.rebind_status,
               c.published_generation, c.catalog_epoch, c.status,
               a.projection_generation, a.analysis_epoch, a.status
          FROM {t('catalog_sources')} s
          JOIN {t('catalog_state')} c USING (catalog_instance_id)
          JOIN {t('analysis_state')} a USING (catalog_instance_id)
         WHERE s.catalog_instance_id=%s
         {'FOR SHARE OF s, c, a' if lock else ''}
    """, (source_id,))
    row = cur.fetchone()
    if (not row or row[1] != 'active' or row[4] != 'complete'
            or row[7] != 'complete' or int(row[2]) <= 0 or int(row[5]) <= 0):
        raise InputsNotPublished("Waiting for published catalogue and sonic analysis inputs")
    catalog_generation, analysis_generation = int(row[2]), int(row[5])
    return {
        "server_id": row[0], "catalog_epoch": row[3],
        "catalog_inputs": catalog_inputs_digest(
            cur, source_id, catalog_generation, analysis_generation),
        "analysis_inputs": analysis_inputs_digest(cur, source_id, analysis_generation),
        "analysis_epoch": row[6],
        "algorithm_version": RELATIONSHIP_ALGORITHM_VERSION,
        "scoring_revision": RELATIONSHIP_SCORING_REVISION,
        "build_format_version": BUILD_FORMAT_VERSION,
    }, analysis_generation, catalog_generation


class Build:
    def __init__(self, db, source_id, progress, batch_size, time_budget_seconds):
        self.db, self.source_id, self.callback = db, source_id, progress
        self.batch_size = max(1, min(int(batch_size), 1024))
        # The budget is for work: its clock starts once the step has loaded
        # its checkpoint (start_clock), so a reload never eats it.
        self.time_budget = max(0.01, float(time_budget_seconds))
        self.deadline = None
        self.work = 0
        self.diagnostics = {"timings_ms": {}, "counts": {}}
        self.active_phase = "claiming"
        # SQ.2: inputs staged in relationship_build_tracks, and the live
        # identity last read; a staged build finishes on its own inputs.
        self.inputs_staged = False
        self.live_identity = None
        # The live catalogue generation: the one this step read at its start
        # (inputs not staged yet are loaded from it), and the one last read.
        self.catalog_generation = None
        self.live_catalog_generation = None
        # The phase a checkpoint last logged at INFO: a build's start and each
        # new phase; the checkpoints between are DEBUG (thousands a build).
        self.logged_phase = None

    @contextmanager
    def timed(self, phase):
        self.active_phase = phase
        started = time.monotonic()
        log.debug("relationship phase started source=%s phase=%s", self.source_id, phase)
        try:
            yield
        finally:
            elapsed = round((time.monotonic() - started) * 1000, 3)
            timings = self.diagnostics["timings_ms"]
            timings[phase] = round(timings.get(phase, 0) + elapsed, 3)
            log.debug("relationship phase finished source=%s phase=%s duration_ms=%s counts=%s",
                     self.source_id, phase, elapsed, self.diagnostics["counts"])

    def start_clock(self):
        """Start the step's time budget, once, after its checkpoint is loaded."""
        if self.deadline is None:
            self.deadline = time.monotonic() + self.time_budget

    def exhausted(self):
        return self.work >= self.batch_size or (
            self.deadline is not None and time.monotonic() >= self.deadline)

    def report(self, phase, current=None, total=None):
        # Only call at committed boundaries: the existing callback commits get_db().
        if callable(self.callback):
            self.callback(phase, current=current, total=total)

    def checkpoint(self, cur, phase=None):
        if phase:
            self.phase = phase
        self.diagnostics["phase"] = self.active_phase
        self.diagnostics["build_id"] = self.build_id
        cur.execute(f"""
            UPDATE {t('relationship_builds')}
               SET phase=%s, progress=%s::jsonb, updated_at=now()
             WHERE catalog_instance_id=%s AND build_id=%s
        """, (self.phase, canonical_json(self.diagnostics), self.source_id, self.build_id))
        cur.execute(f"UPDATE {t('relationship_state')} SET updated_at=now() "
                    "WHERE catalog_instance_id=%s", (self.source_id,))
        self.db.commit()
        level = logging.DEBUG if self.phase == self.logged_phase else logging.INFO
        self.logged_phase = self.phase
        log.log(level, "relationship checkpoint source=%s build=%s phase=%s timings_ms=%s counts=%s",
                self.source_id, self.build_id, self.phase,
                self.diagnostics['timings_ms'], self.diagnostics['counts'])

    def verify_inputs(self, cur, lock=False):
        try:
            identity, analysis_generation, catalog_generation = input_state(
                cur, self.source_id, lock=lock)
        except InputsNotPublished as exc:
            # The inputs moved under this build: that restarts it (queued),
            # it is not a build that cannot start.
            raise InputsChanged(str(exc)) from exc
        self.live_identity = identity
        self.live_catalog_generation = catalog_generation
        if identity == self.identity:
            # An equal digest means the current generation holds the same inputs.
            self.analysis_generation = analysis_generation
            return
        if self.inputs_staged and same_snapshot_source(self.identity, identity):
            # SQ.2: the staged inputs are the build's; newer ones wait for the next.
            return
        raise InputsChanged("Catalogue or sonic analysis changed; restarting relationship build")

    @property
    def inputs_current(self):
        """Whether the live inputs last read are the ones this build used."""
        return self.live_identity is None or self.live_identity == self.identity

    @property
    def staged_catalog_generation(self):
        """The catalogue generation whose rows, cover ids among them, this
        build staged."""
        return int(self.diagnostics.get("catalog_generation") or self.catalog_generation)

    def initialize(self, cur):
        self.identity, self.analysis_generation, self.catalog_generation = input_state(
            cur, self.source_id)
        self.live_identity, self.live_catalog_generation = self.identity, self.catalog_generation
        cur.execute(f"SELECT build_id, input_identity, phase, progress, inputs_ready "
                    f"FROM {t('relationship_builds')} WHERE catalog_instance_id=%s",
                    (self.source_id,))
        old = cur.fetchone()
        finish_staged = bool(
            old and old[1] != self.identity and old[4]
            and old[2] in ("fingerprints", "scoring", "publishing")
            and same_snapshot_source(old[1], self.identity)
        )
        if old and (old[1] == self.identity or finish_staged):
            self.build_id, self.phase = old[0], old[2]
            self.logged_phase = self.phase  # a later step goes on in it
            self.diagnostics = old[3]
            self.diagnostics.pop("error", None)
            self.inputs_staged = bool(old[4])
            if finish_staged:
                # SQ.2: finish the generation this build started.
                self.identity = old[1]
                self.analysis_generation = int(
                    self.diagnostics.get("analysis_generation") or self.analysis_generation
                )
                log.info("relationship build source=%s build=%s finishes its staged inputs; "
                         "newer inputs wait for the next build", self.source_id, self.build_id)
        else:
            cur.execute(f"DELETE FROM {t('relationship_builds')} WHERE catalog_instance_id=%s",
                        (self.source_id,))
            self.build_id, self.phase = str(uuid.uuid4()), "fingerprints"
            cur.execute(f"""
                INSERT INTO {t('relationship_builds')} (catalog_instance_id, build_id, input_identity)
                VALUES (%s, %s, %s::jsonb)
            """, (self.source_id, self.build_id, canonical_json(self.identity)))
            # Recorded at publication if the build outlives these inputs (SQ.2).
            self.diagnostics["analysis_generation"] = self.analysis_generation
            cur.execute(f"UPDATE {t('relationship_state')} SET started_at=now(), completed_at=NULL "
                        "WHERE catalog_instance_id=%s", (self.source_id,))
        cur.execute(f"UPDATE {t('relationship_state')} SET status='running', last_error=NULL, "
                    "started_at=COALESCE(started_at, now()), updated_at=now() "
                    "WHERE catalog_instance_id=%s", (self.source_id,))
        self.checkpoint(cur)

    def fingerprints(self, cur):
        from . import catalog_enrichment as e
        self.report("Loading relationship inputs")
        cur.execute(f"SELECT inputs_ready, track_count, album_count, artist_count "
                    f"FROM {t('relationship_builds')} WHERE catalog_instance_id=%s",
                    (self.source_id,))
        inputs_ready, *staged_counts = cur.fetchone()
        if inputs_ready:
            with self.timed('input_checkpoint_loading'):
                # Only the tracks of entities still to fingerprint: a fingerprint
                # reads all of its entity's tracks, in input order, and no other.
                cur.execute(f"""
                    SELECT input_payload, embedding FROM {t('relationship_build_tracks')} bt
                     WHERE catalog_instance_id=%s
                       AND ((album_key IS NOT NULL AND NOT EXISTS (
                                SELECT 1 FROM {t('relationship_build_entities')} d
                                 WHERE d.catalog_instance_id=bt.catalog_instance_id
                                   AND d.entity_type='album' AND d.entity_id=bt.album_key))
                            OR NOT EXISTS (
                                SELECT 1 FROM {t('relationship_build_entities')} d
                                 WHERE d.catalog_instance_id=bt.catalog_instance_id
                                   AND d.entity_type='artist' AND d.entity_id=bt.artist_key))
                     ORDER BY input_order
                """, (self.source_id,))
                tracks = [{**payload, 'embedding': np.frombuffer(bytes(blob), dtype='<f4')}
                          for payload, blob in cur.fetchall()]
        else:
            with self.timed("input_loading"):
                loaded_generation = self.analysis_generation
                loaded_catalog_generation = self.catalog_generation
                tracks = e._load_relationship_inputs(cur, {
                    "catalog_instance_id": self.source_id,
                    "catalog": {"generation": loaded_catalog_generation},
                    "analysis": {"generation": loaded_generation},
                })
                self.verify_inputs(cur)
                # The digests describe the current generations. If a projection
                # or a catalogue scan published an identical one and pruned the
                # loaded generation meanwhile, the load may have read nothing;
                # load again.
                if self.analysis_generation != loaded_generation:
                    raise InputsChanged("Sonic analysis generation advanced while loading inputs")
                if self.live_catalog_generation != loaded_catalog_generation:
                    raise InputsChanged("Catalogue generation advanced while loading inputs")
        self.db.commit()
        if inputs_ready:
            # Counted over all staged tracks when they were staged.
            track_count, album_count, artist_count = (int(n) for n in staged_counts)
        else:
            album_keys = {f"{r['artist'].lower()}::{r['album'].lower()}" for r in tracks if r['album']}
            artist_keys = {r['artist'].lower() for r in tracks}
            track_count, album_count, artist_count = len(tracks), len(album_keys), len(artist_keys)
        self.diagnostics['counts'].update(tracks=track_count, albums=album_count, artists=artist_count)
        # The mapping is generation-pinned and idempotent across a partial insert.
        # Each statement is bounded; no published rows are touched here.
        if not inputs_ready:
            with self.timed("input_staging"):
                self.stage_inputs(cur, tracks, album_keys, artist_keys)
            # Recorded at publication: the generation of the staged cover ids.
            self.diagnostics["catalog_generation"] = loaded_catalog_generation
        self.inputs_staged = True
        self.checkpoint(cur)
        cur.execute(f"SELECT entity_type, entity_id FROM {t('relationship_build_entities')} "
                    "WHERE catalog_instance_id=%s", (self.source_id,))
        completed = set(cur.fetchall())
        self.db.commit()
        self.start_clock()
        total = album_count + artist_count
        done = len(completed)
        self.report("Calculating relationship fingerprints", done, total)
        iterator = e._iter_relationship_entities(tracks, completed)
        while True:
            with self.timed("fingerprints"):
                item = next(iterator, None)
            if item is None:
                self.verify_inputs(cur)
                self.checkpoint(cur, "scoring")
                return
            entity_type, entity = item
            cur.execute(f"""
                INSERT INTO {t('relationship_build_entities')}
                    (catalog_instance_id, entity_type, entity_id, fingerprint)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (catalog_instance_id, entity_type, entity_id) DO NOTHING
            """, (self.source_id, entity_type, entity['key'], pack_entity(entity)))
            self.work += 1
            done += 1
            self.diagnostics['counts']['fingerprints_done'] = done
            if done % CHECKPOINT_SIZE == 0 or self.exhausted():
                self.checkpoint(cur)
                self.report("Calculating relationship fingerprints", done, total)
            if self.exhausted():
                return

    def stage_inputs(self, cur, tracks, album_keys, artist_keys):
        """Snapshot normalized inputs once, keeping MusicNN vectors in binary."""
        with self.timed("input_staging_sql"):
            for offset in range(0, len(tracks), 500):
                execute_values(cur, f"""
                    INSERT INTO {t('relationship_build_tracks')}
                        (catalog_instance_id, track_id, album_key, artist_key,
                         input_order, input_payload, embedding) VALUES %s
                    ON CONFLICT (catalog_instance_id, track_id) DO NOTHING
                """, [(self.source_id, r['id'],
                       f"{r['artist'].lower()}::{r['album'].lower()}" if r['album'] else None,
                       r['artist'].lower(), r['order'],
                       json.dumps({key: value for key, value in r.items() if key != 'embedding'},
                                  ensure_ascii=False, allow_nan=False),
                       r['embedding'].tobytes()) for r in tracks[offset:offset+500]], page_size=500)
            cur.execute(f"UPDATE {t('relationship_builds')} SET track_count=%s, album_count=%s, "
                        "artist_count=%s, inputs_ready=TRUE WHERE catalog_instance_id=%s",
                        (len(tracks), len(album_keys), len(artist_keys), self.source_id))

    def score(self, cur, candidate_lookup):
        from . import catalog_enrichment as e
        with self.timed("checkpoint_loading"):
            cur.execute(f"SELECT entity_type, entity_id, fingerprint, result_fp "
                        f"FROM {t('relationship_build_entities')} WHERE catalog_instance_id=%s "
                        "ORDER BY entity_type, entity_id", (self.source_id,))
            rows = cur.fetchall()
            entities = {kind: PackedEntities() for kind in ('album', 'artist')}
            pending = []
            for kind, key, blob, result_fp in rows:
                entities[kind][key] = blob
                if result_fp is None:
                    pending.append((kind, key))
            # In input order, so a candidate cap keeps the same entities each time.
            cur.execute(f"SELECT input_payload->>'analysis_id', album_key, artist_key "
                        f"FROM {t('relationship_build_tracks')} "
                        "WHERE catalog_instance_id=%s ORDER BY input_order", (self.source_id,))
            analysis_maps = {"album": {}, "artist": {}}
            for analysis_id, album_key, artist_key in cur.fetchall():
                if album_key:
                    analysis_maps["album"].setdefault(analysis_id, []).append(album_key)
                analysis_maps["artist"].setdefault(analysis_id, []).append(artist_key)
        self.db.commit()
        completed = {kind: sum(r[0] == kind and r[3] is not None for r in rows)
                     for kind in entities}
        # Load the candidate index (AudioMuse's IVF) before the clock starts:
        # its first load is setup, like the checkpoint, not scoring work.
        prepare = getattr(candidate_lookup, 'prepare', None)
        if pending and callable(prepare):
            with self.timed("candidate_lookup"):
                prepare()
        self.start_clock()
        for kind, key in pending:
            # The budget starts after loading, but a step that fingerprinted
            # first may have spent it. Still complete one bounded entity so
            # repeated resumes cannot livelock.
            if self.work > 0 and self.exhausted():
                break
            entity = entities[kind][key]
            self.report(f"{'Albums' if kind == 'album' else 'Artists'}: finding similarities",
                        completed[kind], len(entities[kind]))
            with self.timed("candidate_lookup"):
                candidates = e._relationship_candidates(
                    entity, kind, entities[kind], analysis_maps[kind], candidate_lookup)
            with self.timed("scoring"):
                ranked = (e._rank_albums if kind == 'album' else e._rank_artists)(entity, candidates)
                payload = {"entity_type": kind, "entity_id": key,
                           "artist": entity['artist'], "coverItemId": entity['cover'],
                           "candidates": ranked, "algorithm_version": e.RELATIONSHIP_ALGORITHM_VERSION}
                if kind == 'album':
                    payload['album'] = entity['album']
            with self.timed("result_staging"):
                cur.execute(f"UPDATE {t('relationship_build_entities')} SET payload=%s::jsonb, result_fp=%s "
                            "WHERE catalog_instance_id=%s AND entity_type=%s AND entity_id=%s",
                            (canonical_json(payload), e._fingerprint(payload), self.source_id, kind, key))
            self.work += 1
            completed[kind] += 1
            self.diagnostics['counts'][f'{kind}s_done'] = completed[kind]
            # One completed entity is a useful restart boundary. It also keeps
            # the existing progress callback away from uncommitted writes.
            self.checkpoint(cur)
        if all(completed[kind] == len(entities[kind]) for kind in entities):
            self.checkpoint(cur, "publishing")

    def publish(self, cur):
        from . import catalog_enrichment as e
        self.report("Publishing relationship generation")
        with self.timed("publication"):
            # Input writers lock these rows too. Fail quickly on contention and
            # retry the completed staging data without rerunning the rankers.
            cur.execute("SET LOCAL lock_timeout = '2s'")
            self.verify_inputs(cur, lock=True)
            cur.execute(f"SELECT result_generation, epoch, head_seq FROM {t('relationship_state')} "
                        "WHERE catalog_instance_id=%s FOR UPDATE", (self.source_id,))
            previous_generation, epoch, head_seq = cur.fetchone()
            generation = int(previous_generation) + 1
            cur.execute(f"SELECT count(*), count(*) FILTER (WHERE result_fp IS NULL), "
                        "count(*) FILTER (WHERE jsonb_array_length(payload->'candidates') > 0) "
                        f"FROM {t('relationship_build_entities')} WHERE catalog_instance_id=%s",
                        (self.source_id,))
            total, incomplete, with_candidates = cur.fetchone()
            counts = self.diagnostics['counts']
            if incomplete or total != counts['albums'] + counts['artists']:
                raise CatalogScanError("Relationship checkpoint is incomplete")
            if total > 1 and not with_candidates:
                # An empty list reads as "nothing similar", so nothing else shows this.
                log.warning("relationship build source=%s found no similar album or artist "
                            "for any of its %s entities; the index may not match the "
                            "analysis ids", self.source_id, total)
            # Generate the journal BEFORE replacing published results. A stable
            # ordering makes retries deterministic, with unchanged rows omitted.
            cur.execute(f"""
                WITH delta AS (
                    SELECT n.entity_type, n.entity_id, 'upsert'::text AS operation, n.payload
                      FROM {t('relationship_build_entities')} n
                      LEFT JOIN {t('relationship_results')} old
                        ON old.catalog_instance_id=n.catalog_instance_id
                       AND old.entity_type=n.entity_type AND old.entity_id=n.entity_id
                     WHERE n.catalog_instance_id=%s AND old.result_fp IS DISTINCT FROM n.result_fp
                    UNION ALL
                    SELECT old.entity_type, old.entity_id, 'delete'::text, NULL::jsonb
                      FROM {t('relationship_results')} old
                     WHERE old.catalog_instance_id=%s AND NOT EXISTS (
                        SELECT 1 FROM {t('relationship_build_entities')} n
                         WHERE n.catalog_instance_id=old.catalog_instance_id
                           AND n.entity_type=old.entity_type AND n.entity_id=old.entity_id)
                )
                INSERT INTO {t('relationship_changes')}
                    (catalog_instance_id, epoch, seq, generation, entity_type, entity_id, operation, payload)
                SELECT %s, %s, %s + row_number() OVER (ORDER BY entity_type, entity_id),
                       %s, entity_type, entity_id, operation, payload FROM delta
            """, (self.source_id, self.source_id, self.source_id, epoch, head_seq, generation))
            changes = cur.rowcount
            cur.execute(f"""
                INSERT INTO {t('relationship_results')}
                    (catalog_instance_id, entity_type, entity_id, result_generation, result_fp, payload)
                SELECT catalog_instance_id, entity_type, entity_id, %s, result_fp, payload
                  FROM {t('relationship_build_entities')} WHERE catalog_instance_id=%s
                ON CONFLICT (catalog_instance_id, entity_type, entity_id) DO UPDATE SET
                    result_generation=EXCLUDED.result_generation, result_fp=EXCLUDED.result_fp,
                    payload=EXCLUDED.payload, computed_at=now()
            """, (generation, self.source_id))
            cur.execute(f"DELETE FROM {t('relationship_results')} WHERE catalog_instance_id=%s "
                        "AND result_generation<>%s", (self.source_id, generation))
            cur.execute(f"""
                UPDATE {t('relationship_state')} SET relationship_schema_version=%s, algorithm_version=%s,
                    scoring_revision=%s,
                    source_catalog_generation=%s, source_analysis_generation=%s,
                    result_generation=%s, head_seq=%s, status=%s, album_count=%s, artist_count=%s,
                    next_retry_at=CASE WHEN %s THEN NULL
                        ELSE now() + make_interval(secs => %s) END,
                    completed_at=now(), last_error=NULL, updated_at=now()
                 WHERE catalog_instance_id=%s
            """, (e.RELATIONSHIP_SCHEMA_VERSION, e.RELATIONSHIP_ALGORITHM_VERSION,
                  self.identity['scoring_revision'],
                  self.staged_catalog_generation, self.analysis_generation,
                  generation, head_seq + changes,
                  # Settled with the publication, under its locks: a rebuild
                  # claimed after this commit is not overwritten (see the
                  # 'complete' branch of run_relationship_build).
                  'complete' if self.inputs_current else 'queued',
                  counts['albums'], counts['artists'],
                  self.inputs_current, e.RELATIONSHIP_MIN_GAP_SECONDS, self.source_id))
            e.compact_change_journal(
                cur, catalog_instance_id=self.source_id, state_table='relationship_state',
                changes_table='relationship_changes', epoch_column='epoch', floor_column='floor_seq',
                epoch=epoch, head_seq=head_seq + changes,
                retention_limit=e.change_journal_retention_limit(total))
            self.diagnostics['result'] = {
                "catalog_instance_id": self.source_id, "status": "complete", "generation": generation,
                "album_count": counts['albums'], "artist_count": counts['artists'],
                "track_count": counts['tracks'], "changes": changes,
                "cursor": opaque_cursor(self.source_id, epoch, head_seq + changes),
            }
            # Published rows, cursor and completion marker commit together.
            cur.execute(f"UPDATE {t('relationship_builds')} SET phase='complete' "
                        "WHERE catalog_instance_id=%s", (self.source_id,))
        self.checkpoint(cur, 'complete')

    def refresh_covers(self, cur):
        """Give the published rows the cover ids of the live catalogue generation.

        For a completed build whose inputs are still current while the
        catalogue has published a newer generation: nothing the build scores
        changed (the digest matches), but cover ids may have. They are read
        with the build's own input query, so each album and artist gets the
        cover a rebuild would give it, and only the rows whose cover ids
        differ are rewritten and journalled, as one new relationship
        generation. With no such row, only the catalogue generation the rows
        stand for is recorded. Returns the number of rows rewritten.
        """
        from . import catalog_enrichment as e
        cur.execute(f"SELECT source_catalog_generation FROM {t('relationship_state')} "
                    "WHERE catalog_instance_id=%s", (self.source_id,))
        row = cur.fetchone()
        generation, analysis_generation = self.live_catalog_generation, self.analysis_generation
        if not self.inputs_current or row is None or int(row[0]) == generation:
            self.db.commit()
            return 0
        with self.timed("cover_refresh"):
            covers = e._relationship_entity_covers(e._load_relationship_inputs(cur, {
                "catalog_instance_id": self.source_id,
                "catalog": {"generation": generation},
                "analysis": {"generation": analysis_generation},
            }))
            # The load took no lock. Publish under the publication's locks, and
            # only if the generations just read are still the live ones.
            self.db.commit()
            cur.execute("SET LOCAL lock_timeout = '2s'")
            self.verify_inputs(cur, lock=True)
            if (not self.inputs_current or self.live_catalog_generation != generation
                    or self.analysis_generation != analysis_generation):
                raise InputsChanged(
                    "Catalogue or sonic analysis changed while refreshing relationship covers")
            cur.execute(f"SELECT result_generation, epoch, head_seq FROM {t('relationship_state')} "
                        "WHERE catalog_instance_id=%s FOR UPDATE", (self.source_id,))
            previous_generation, epoch, head_seq = cur.fetchone()
            cur.execute(f"SELECT entity_type, entity_id, payload FROM {t('relationship_results')} "
                        "WHERE catalog_instance_id=%s ORDER BY entity_type, entity_id",
                        (self.source_id,))
            rows = cur.fetchall()
            changed = []
            for entity_type, entity_id, stored in rows:
                payload = e._json(stored, {}) or {}
                refreshed = e._with_relationship_covers(payload, covers)
                if refreshed is not payload:
                    changed.append((entity_type, entity_id, canonical_json(refreshed),
                                    e._fingerprint(refreshed)))
            result_generation = int(previous_generation) + (1 if changed else 0)
            if changed:
                # In the publication's order, so the journal reads the same.
                execute_values(cur, f"""
                    INSERT INTO {t('relationship_changes')}
                        (catalog_instance_id, epoch, seq, generation, entity_type, entity_id,
                         operation, payload) VALUES %s
                """, [(self.source_id, epoch, head_seq + number, result_generation,
                       entity_type, entity_id, 'upsert', payload)
                      for number, (entity_type, entity_id, payload, _fp)
                      in enumerate(changed, start=1)],
                    template="(%s, %s, %s, %s, %s, %s, %s, %s::jsonb)", page_size=500)
                execute_values(cur, f"""
                    UPDATE {t('relationship_results')} r
                       SET payload=v.payload::jsonb, result_fp=v.result_fp, computed_at=now()
                      FROM (VALUES %s) AS v(catalog_instance_id, entity_type, entity_id,
                                            payload, result_fp)
                     WHERE r.catalog_instance_id=v.catalog_instance_id
                       AND r.entity_type=v.entity_type AND r.entity_id=v.entity_id
                """, [(self.source_id, *item) for item in changed], page_size=500)
                cur.execute(f"UPDATE {t('relationship_results')} SET result_generation=%s "
                            "WHERE catalog_instance_id=%s", (result_generation, self.source_id))
            cur.execute(f"""
                UPDATE {t('relationship_state')}
                   SET source_catalog_generation=%s, result_generation=%s, head_seq=%s,
                       updated_at=now()
                 WHERE catalog_instance_id=%s
            """, (generation, result_generation, head_seq + len(changed), self.source_id))
            if changed:
                e.compact_change_journal(
                    cur, catalog_instance_id=self.source_id, state_table='relationship_state',
                    changes_table='relationship_changes', epoch_column='epoch',
                    floor_column='floor_seq', epoch=epoch, head_seq=head_seq + len(changed),
                    retention_limit=e.change_journal_retention_limit(len(rows)))
                # What a later step of this completed build answers with.
                self.diagnostics['result'] = {
                    **(self.diagnostics.get('result') or {}),
                    "generation": result_generation, "changes": len(changed),
                    "cursor": opaque_cursor(self.source_id, epoch, head_seq + len(changed)),
                }
                cur.execute(f"UPDATE {t('relationship_builds')} SET progress=%s::jsonb, "
                            "updated_at=now() WHERE catalog_instance_id=%s AND build_id=%s",
                            (canonical_json(self.diagnostics), self.source_id, self.build_id))
        self.db.commit()
        log.info("relationship covers refreshed source=%s build=%s catalog_generation=%s "
                 "rows=%s generation=%s", self.source_id, self.build_id, generation,
                 len(changed), result_generation)
        return len(changed)

    def queued(self, cur, reason='batch_complete'):
        self.checkpoint(cur)
        cur.execute(f"UPDATE {t('relationship_state')} SET status='queued', updated_at=now() "
                    "WHERE catalog_instance_id=%s", (self.source_id,))
        self.db.commit()
        return {"catalog_instance_id": self.source_id, "status": "queued", "reason": reason,
                "phase": self.phase, "progress": self.diagnostics['counts']}


def run_relationship_build(source_id, *, db, candidate_lookup, progress=None,
                           batch_size=128, time_budget_seconds=20):
    from . import catalog_enrichment as e
    build = Build(db, source_id, progress, batch_size, time_budget_seconds)
    cur = db.cursor()
    acquired = False
    try:
        cur.execute("SELECT pg_try_advisory_lock(hashtext('lumae.relationships'), hashtext(%s))", (source_id,))
        acquired = cur.fetchone()[0]
        db.commit()
        if not acquired:
            return {"status": "coalesced", "reason": "already_running"}
        build.initialize(cur)
        if build.phase == 'fingerprints':
            build.fingerprints(cur)
        if build.phase == 'scoring' and (build.work == 0 or not build.exhausted()):
            build.score(cur, candidate_lookup)
        if build.phase == 'publishing':
            build.publish(cur)
        if build.phase == 'complete':
            # Scratch storage is bounded to the active build, not a history of
            # full-library embeddings. Retain only counts/timings after success.
            # A completed build whose input digest still matches is current for
            # the present analysis generation too: record that generation
            # instead of recomputing identical relationships. One that
            # finished its staged inputs after newer ones arrived (SQ.2) stays
            # queued: its generation is published, and the next build starts.
            # W2: the next build of newer inputs waits the minimum gap after
            # the generation just published. A publication in this step settled
            # all this in its own transaction; only a resumed complete build
            # (still 'running' from initialize) is settled here, so a rebuild
            # claimed since (queued) is never overwritten.
            # A catalogue generation published since with the same inputs may
            # carry new cover ids: the published rows take them first.
            build.refresh_covers(cur)
            cur.execute(f"UPDATE {t('relationship_state')} SET status=%s, "
                        "source_analysis_generation=%s, next_retry_at=CASE WHEN %s THEN NULL "
                        "ELSE now() + make_interval(secs => %s) END "
                        "WHERE catalog_instance_id=%s AND status='running'",
                        ('complete' if build.inputs_current else 'queued',
                         build.analysis_generation, build.inputs_current,
                         e.RELATIONSHIP_MIN_GAP_SECONDS, source_id))
            db.commit()
            try:
                cur.execute(f"DELETE FROM {t('relationship_build_entities')} WHERE catalog_instance_id=%s", (source_id,))
                cur.execute(f"DELETE FROM {t('relationship_build_tracks')} WHERE catalog_instance_id=%s", (source_id,))
                db.commit()
            except Exception:
                db.rollback()
                log.warning("relationship checkpoint cleanup deferred source=%s", source_id, exc_info=True)
            return build.diagnostics['result']
        return build.queued(cur)
    except Exception as exc:
        db.rollback()
        code = getattr(exc, 'pgcode', None)
        message = getattr(getattr(exc, 'diag', None), 'message_primary', None) or str(exc)
        build.diagnostics['error'] = {"phase": build.active_phase, "sqlstate": code, "message": message[:1000]}
        status = ('waiting_for_inputs' if isinstance(exc, InputsNotPublished)
                  else 'queued' if isinstance(exc, InputsChanged) or code in ('55P03', '40P01')
                  else 'waiting_for_index' if isinstance(exc, e.RelationshipIndexUnavailable) else 'failed')
        log.warning("relationship build stopped source=%s phase=%s sqlstate=%s status=%s error=%s",
                    source_id, build.active_phase, code, status, message[:1000])
        # Rollback precedes diagnostics; progress must never commit partial publication.
        if hasattr(build, 'build_id'):
            cur.execute(f"UPDATE {t('relationship_builds')} SET progress=%s::jsonb, updated_at=now() "
                        "WHERE catalog_instance_id=%s AND build_id=%s",
                        (canonical_json(build.diagnostics), source_id, build.build_id))
        # A build without published inputs is not due again until its retry
        # time, unless a publication queues it first (claim_relationship_preparation).
        cur.execute(f"UPDATE {t('relationship_state')} SET status=%s, last_error=%s, updated_at=now(), "
                    "next_retry_at=CASE WHEN %s THEN now() + make_interval(secs => %s) "
                    "ELSE next_retry_at END "
                    "WHERE catalog_instance_id=%s",
                    (status, f"{build.active_phase}{f' [SQLSTATE {code}]' if code else ''}: {message}"[:2000],
                     status == 'waiting_for_inputs', WAITING_FOR_INPUTS_RETRY_SECONDS, source_id))
        db.commit()
        if status in ('queued', 'waiting_for_index', 'waiting_for_inputs'):
            return {"catalog_instance_id": source_id, "status": status, "reason": message[:1000]}
        raise
    finally:
        if acquired:
            # Release even on BaseException/worker cancellation; a dead session
            # also releases this lock automatically in PostgreSQL.
            db.rollback()
            try:
                cur.execute("SELECT pg_advisory_unlock(hashtext('lumae.relationships'), hashtext(%s))", (source_id,))
                db.commit()
            finally:
                cur.close()
        else:
            cur.close()
