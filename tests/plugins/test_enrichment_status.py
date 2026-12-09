"""Unit tests for enrichment_status projection and database-state UX polish (lumae#30)."""

import importlib

from test_lumae_analysis import load_plugin

load_plugin()
database_state = importlib.import_module("plugins.LumaeAnalysis.database_state")
status_model = importlib.import_module("plugins.LumaeAnalysis.status_model")


def _base_enrichment_kwargs(**overrides):
    data = {
        "eligible_tracks": 16491,
        "catalog_generation": 12,
        "profiles_summary": {
            "total_with_files": 16491,
            "ready_current": 16435,
            "pending": 0,
            "failed": 56,
            "skipped": 0,
            "needs_analysis": 0,
        },
        "waveform_revision_failed": 56,
        "waveform_transient_failed": 0,
        "profile_backfill_status": "complete",
        "edges_enabled": True,
        "edge_ready": 16435,
        "edge_active": 0,
        "edge_failed": 0,
        "edge_unsupported": 0,
        "edge_backfill_status": "complete",
        "loudness_ready": 16433,
        "loudness_parked": 56,
        "loudness_retrying": 0,
        "loudness_backfill_status": "complete",
        "loudness_reconciled_generation": 12,
        "runners": [
            {"role": "worker", "heartbeat_age_seconds": 5.0, "mode": "idle", "current_action": None}
        ],
        "maintenance_paused": False,
        "heavy_work": "auto",
        "worker_online_seconds": 120,
    }
    data.update(overrides)
    return data


def test_complete_library_with_permanently_skipped_tracks_reports_complete():
    status = status_model.build_enrichment_status(**_base_enrichment_kwargs())
    assert status["runner"] == {"state": "idle", "current_action": None, "waiting_reason": None}
    assert status["waveforms"] == {
        "state": "complete",
        "total": 16491,
        "ready": 16435,
        "remaining": 0,
        "skipped_permanent": 56,
        "failed_retrying": 0,
    }
    assert status["edges"] == {
        "state": "complete",
        "total": 16491,
        "ready": 16435,
        "remaining": 0,
        "skipped_permanent": 56,
        "failed_retrying": 0,
    }
    # 56 parked + 2 too_long folded into skipped_permanent once pass completes for current gen.
    assert status["loudness"] == {
        "state": "complete",
        "total": 16491,
        "ready": 16433,
        "remaining": 0,
        "skipped_permanent": 58,
        "failed_retrying": 0,
    }


def test_active_background_backfill_reports_working_and_queued():
    status = status_model.build_enrichment_status(
        **_base_enrichment_kwargs(
            eligible_tracks=77457,
            profiles_summary={
                "total_with_files": 77457,
                "ready_current": 77457,
                "pending": 0,
                "failed": 0,
                "skipped": 0,
                "needs_analysis": 0,
            },
            waveform_revision_failed=0,
            edge_ready=24786,
            edge_active=8,
            edge_backfill_status="running",
            loudness_ready=25560,
            loudness_parked=0,
            loudness_backfill_status="queued",
            loudness_reconciled_generation=11,
            runners=[
                {
                    "role": "worker",
                    "heartbeat_age_seconds": 2.0,
                    "mode": "working",
                    "current_action": "edge_backfill",
                }
            ],
        )
    )
    assert status["runner"] == {
        "state": "working",
        "current_action": "edge_backfill",
        "waiting_reason": None,
    }
    assert status["waveforms"]["state"] == "complete"
    assert status["edges"]["state"] == "working"
    assert status["edges"]["remaining"] == 77457 - 24786
    assert status["loudness"]["state"] == "queued"
    assert status["loudness"]["remaining"] == 77457 - 25560
    assert status["loudness"]["skipped_permanent"] == 0


def test_runner_yielding_to_audiomuse_and_maintenance_pause():
    waiting = status_model.build_enrichment_status(
        **_base_enrichment_kwargs(
            edge_ready=1000,
            edge_backfill_status="queued",
            runners=[
                {
                    "role": "worker",
                    "heartbeat_age_seconds": 3.0,
                    "mode": "waiting_host",
                    "reason": "audiomuse:analysis",
                    "current_action": None,
                }
            ],
        )
    )
    assert waiting["runner"]["state"] == "waiting_for_audiomuse"
    assert waiting["runner"]["waiting_reason"] == "audiomuse:analysis"
    assert waiting["edges"]["state"] == "waiting_for_audiomuse"

    paused = status_model.build_enrichment_status(
        **_base_enrichment_kwargs(edge_ready=1000, edge_backfill_status="queued", maintenance_paused=True)
    )
    assert paused["runner"]["state"] == "paused"
    assert paused["edges"]["state"] == "paused"


def test_loudness_stale_reconciled_generation_keeps_remaining_tracks_queued():
    status = status_model.build_enrichment_status(
        **_base_enrichment_kwargs(
            catalog_generation=13,
            loudness_reconciled_generation=12,
            loudness_ready=16000,
            loudness_parked=56,
            loudness_backfill_status="complete",
        )
    )
    assert status["loudness"]["state"] == "queued"
    assert status["loudness"]["remaining"] == 16491 - 16000 - 56
    assert status["loudness"]["skipped_permanent"] == 56


def test_disabled_edges_and_missing_runtime():
    status = status_model.build_enrichment_status(
        **_base_enrichment_kwargs(
            edges_enabled=False,
            loudness_ready=0,
            loudness_parked=0,
            loudness_backfill_status="waiting_runtime",
        )
    )
    assert status["edges"]["state"] == "disabled"
    assert status["loudness"]["state"] == "unavailable"


def test_database_state_page_removes_false_red_alarms_and_clarifies_skipped_tracks():
    snapshot = {
        "captured_at": "2026-12-09T00:00:00Z",
        "status": "ready",
        "core": {"core_version": "3.2.0", "core_adapter": "v3_registry"},
        "errors": [],
        "sources": [
            {
                "identity": {
                    "catalog_instance_id": "cat-1",
                    "server_id": "srv-1",
                    "name": "Navidrome",
                    "provider_type": "navidrome",
                    "is_default": True,
                    "rebind_status": "active",
                },
                "catalog": {
                    "status": "complete",
                    "generation": 12,
                    "head_seq": 100,
                    "floor_seq": 1,
                    "entity_counts": {"track": 16491, "album": 1200, "artist": 400, "library": 1},
                },
                "analysis": {"status": "complete", "generation": 5, "head_seq": 50, "floor_seq": 1},
                "links": {
                    "total": 16491,
                    "usable": 16490,
                    "verified": 16490,
                    "provisional": 0,
                    "pending": 0,
                    "suspect": 0,
                    "missing": 1,
                    "usable_analysis_ids": 16036,
                },
                "items": {
                    "items": 16036,
                    "musicnn_vectors": 16036,
                    "clap_vectors": 16036,
                    "analysis_groups": 16036,
                    "shared_groups": 300,
                    "largest_group": 4,
                },
                "profiles": {
                    "catalogue_tracks": 16491,
                    "eligible_tracks": 16491,
                    "stored": 16491,
                    "published": 16435,
                    "due": 0,
                    "pending": 0,
                    "deferred_no_media_revision": 0,
                    "ready": 16435,
                    "deferred": 0,
                    "cooling": 0,
                    "exhausted": 0,
                    "awaiting_revision": 56,
                    "unscheduled": 0,
                    "schedulable": True,
                    "failure_categories": [
                        {"category": "silent_audio", "tracks": 42, "retry": "revision"},
                        {"category": "unsupported_media", "tracks": 14, "retry": "revision"},
                    ],
                },
                "enrichment": {
                    "edges": {"published": 16435, "active": 0, "failed": 0, "unsupported": 0},
                    "loudness": {"published": 16435, "parked": 0, "retrying": 0},
                },
                "workflow": {
                    "preparation": {"status": "ready", "phase": "catalog_ready", "updated_at": "2026-12-01T09:08:42Z"},
                    "backfill": {"status": "complete", "updated_at": "2026-12-02T08:02:36Z"},
                    "analysis_runs": [],
                },
                "journals": {
                    "catalog": {"head": 100, "floor": 1, "rows": 100},
                    "analysis": {"head": 50, "floor": 1, "rows": 50},
                    "bootstrap_leases": {"active": 0, "completed": 1},
                },
                "core": {
                    "mode": "source_scoped",
                    "mapping_rows": 16490,
                    "canonical_analysis_ids": 16036,
                    "scored": 16036,
                    "musicnn_vectors": 16036,
                    "clap_vectors": 16036,
                    "chromaprint": 16478,
                },
                "readiness": {"status": "ready", "blockers": []},
                "diagnostics": {"operations": []},
                "errors": [],
            }
        ],
    }

    body = database_state.render_database_state(snapshot)

    # Plain-English skipped label, never styled danger-red.
    assert "Awaiting new media" not in body
    assert '<div class="db-metric"><span>Skipped (unmeasurable)</span><strong>56</strong></div>' in body
    # Inline skipped explanation visible outside <details>.
    assert "Skipped waveform tracks: silent audio (42), unsupported audio format (14)" in body
    # Zero-count metrics are neutral (not red or orange).
    assert '<div class="db-metric"><span>Due for analysis</span><strong>0</strong></div>' in body
    assert '<div class="db-metric"><span>Retries exhausted</span><strong>0</strong></div>' in body
    assert '<div class="db-metric"><span>Not scheduled</span><strong>0</strong></div>' in body
    assert '<div class="db-metric"><span>Usable but flagged</span><strong>0</strong></div>' in body
    # High-coverage Chromaprint is green (ready), not amber (pending).
    assert '<div class="db-metric db-metric-ready"><span>Chromaprint fingerprints</span><strong>16,478</strong></div>' in body
    # Deduplicated recordings explained clearly.
    assert "Unique songs analyzed" in body
    assert "454 duplicate or shared recordings reuse an existing analysis" in body
    # AudioMuse post-analysis hooks clarified.
    assert "AudioMuse post-analysis hooks" in body
    assert "runs automatically after AudioMuse analysis jobs" in body
    # Edge and loudness meters rendered in Section 4.
    assert "Published edge profiles (SmoothFade)" in body
    assert "Published loudness profiles" in body
