# Lumae sync contract (plugin ↔ Auralscape)

- **Status:** authoritative. Every contract work package edits this file in the same PR.
- **Describes:** plugin `lumae_analysis` **1.2.5** (`PLUGIN_VERSION`, `plugins/LumaeAnalysis/__init__.py:117`), verified against `main` at 629089f.
- **Planned changes:** §7 lists K1–K13. Each one is `planned` until its work package flips it to `shipped in <version>`; K11 is superseded by K13.
- **Sources:** everything below was taken from the code, with file:line citations (paths are relative to `plugins/LumaeAnalysis/` unless shown otherwise). Where the plan (`docs/plan/LUMAE_FINAL_PLAN_2026-09-24.md`) or the hand-off says something different, **the code wins**. The difference is recorded in a "Note" and collected in §9.
- **Auralscape copy:** the app agent copies this file to `docs/contracts/` in `rendyhd/Auralscape`. The copy in this repo is the master.

Contents:
1. Conventions
2. Health and capabilities
3. Profile endpoints (and §3.9, the loudness stream)
4. Edge profile payload
5. Collections and shelves
6. Client rules already relied on
7. Planned changes (K1–K13)
8. Compatibility rules
9. Code-versus-plan notes

---

## 1. Conventions

### 1.1 Base path

All paths in this document are relative to **`/plugins/lumae_analysis`**, the prefix the AudioMuse host mounts the blueprint at (`Blueprint("lumae_analysis", …)`, `__init__.py:206`; the test harness uses the same prefix at `tests/plugins/test_lumae_analysis.py:8831`). For example, health is `GET /plugins/lumae_analysis/api/health`.

### 1.2 Authentication

The plugin has no authentication of its own. Every route is behind the AudioMuse host's authentication.

| Host mode | Behaviour | Collections and shelves principal (`collection_manager.py:60-72`) |
|---|---|---|
| `AUTH_ENABLED=true`, password/JWT session | Authenticated | `user:<username>`, private to that user |
| `AUTH_ENABLED=true`, installation bearer token | Authenticated | `__global__` (shared library) |
| `AUTH_ENABLED=true`, malformed session (session method, no user) | `abort(401)`: Flask HTML 401 | none (fails closed) |
| `AUTH_ENABLED=true`, any other host auth method (`g.auth_method` not `session` or `bearer`, for example a plugin-scoped token) | Authenticated by the host. **From 1.3.0 (P3-4b):** `abort(401)`: Flask HTML 401 | 1.2.5: `user:<username>` when the host set a user, otherwise `__global__` (fails **open**). 1.3.0: none (fails closed) |
| `AUTH_ENABLED=false` | **Anonymous.** Every transfer, including the v2 profile bootstrap, is open to anyone who can reach the host. | `__global__` |

Rules for clients:
- Health still reports `capabilities.profile_bootstrap.auth: "host_authenticated"` when `AUTH_ENABLED=false` (`__init__.py:1840`). That string describes the design, not the live setting, and it is unchanged in 1.3.0. **From 1.3.0 (K4, P1-6):** `capabilities.profile_bootstrap.auth_enabled` is the host's live `AUTH_ENABLED` (`false` when the host does not set it). With `auth_enabled: false`, every transfer is anonymous (last row above).
- The host redirects an unauthenticated request for a non-`/api/` host path to `/login` with **HTTP 302** instead of returning 401. This is host behaviour, not visible in this repo; it was *verified in the 2026-09-24 audit* (`docs/audit/2026-09-24/LUMAE_AUDIT_2026-09-24.md`, P3 list under AUD-12). Every plugin path starts with `/plugins/`, so plugin API calls get this redirect too. A client must treat any **3xx response, or any `text/html` body where JSON was expected, as `authentication_required`**. It must never parse the login page as data and must never follow the redirect as success.
- Profile data (waveform and edge) is shared by everyone who can reach the catalogue source; it is scoped by `catalog_instance_id`, not by user. Collections and shelves are scoped by principal. Shelves are also scoped by catalogue.
- The two fail-closed rows answer 401 on the collection, shelf and personal-discovery routes. On `GET /api/health` they differ: a malformed session gets 401 there too, as in 1.2.5, but an unknown host auth method gets the normal 200, with `scope: null` on `collections`, `shelves` and `personal_discovery` (§2), so a new host auth method cannot break capability detection.

### 1.3 Requests

- JSON request bodies need `Content-Type: application/json`. Every handler uses `request.get_json(silent=True)`, so without that header the body is read as empty. The v2 bootstrap then answers 400, and collection creation answers 400 "Collection name is required."
- Body size limits: v2 bootstrap 16,384 bytes (`__init__.py:2604`); edge analyze and backfill 64,000 bytes (`__init__.py:2800, 2813`). These limits are checked against `Content-Length` only (`__init__.py:2054-2057`). **From 1.3.0 (P1-6):** the v2 bootstrap also reads at most 16,384 bytes from the request stream (`_v2_body`), so a chunked body without `Content-Length` that is larger gets the same 400 `invalid_profile_bootstrap` ("Invalid bootstrap request.").
- Unknown JSON fields and unknown query parameters are **ignored** everywhere, with one exception: v2 `page`/`catchup`/`release` bodies reject `page_size` (`profile_bootstrap.py:119-120`). §8 depends on this.

### 1.4 Error envelopes

There are three shapes. Clients must accept all three.

| Family | Shape | Helper |
|---|---|---|
| Profiles, v2 bootstrap, edges, catalogue | `{"error": "<code>", "message": "<text>"}`. The v2 bootstrap sets `message` to the same value as `error`, except when the body is too large or is JSON but not an object (`"Invalid bootstrap request."`, `__init__.py:2605-2606`). | `_catalog_error`, `__init__.py:2050-2051` |
| Collections | `{"error": "<code or human sentence>"}`, sometimes with extra keys (`current`) | `_error`, `collection_manager.py:515-516`, plus inline `jsonify` |
| Shelves | `{"error": "<human sentence or code>"}`, sometimes with extra keys (`order`) | `shelves.py:209, 228, 143` |
| Vibes (1.4.0) | `{"error": "<human sentence or code>"}`; `vibe_conflict` carries `record` | `vibes.py` (§5.5) |
| Covers (1.5.0) | `{"error": "<human sentence or code>"}`; `cover_conflict` carries `record`, `cover_image_missing` carries `imageId` | `covers.py` (§5.6) |
| Journeys (1.9.0) | `{"error": "<human sentence or code>"}`; `journey_conflict` carries `record` | `journeys.py` (§5.7) |

- Collection and shelf validation errors put a **human sentence** in `error`, for example `"Item kind must be album or track."`. Branch only on the codes listed in §5.
- An unhandled exception is the host's HTML 500, and an unknown route is Flask's HTML 404/405. Treat an HTML body on a non-2xx status as a server error. Treat a 404 on a route this contract documents as "the plugin is older than this route".

### 1.5 Response headers

`_private_json` (`__init__.py:2041-2047`) sets `Cache-Control: private, no-store` (the v2 bootstrap, edges and errors) or `private, no-cache` (legacy `/profiles/bootstrap` and `/profiles/changes`), plus `Vary: Authorization, Cookie` and `X-Content-Type-Options: nosniff`. Health and the collection routes use plain `jsonify`, with no cache headers. Shelves set `private, no-store` on reads (`shelves.py:218`).

- **1.2.5:** `GET /api/profiles` used plain `jsonify`, with no cache headers.
- **1.3.0 (unreleased, P1-4):** `GET /api/profiles` uses `_private_json`: `Cache-Control: private, no-store`, `Vary: Authorization, Cookie`, `X-Content-Type-Options: nosniff`.

**`Retry-After` (K4).** 1.2.5 never sends it. From 1.3.0 (unreleased, P1-6) every v2 bootstrap **429** carries `Retry-After: <seconds>` (a whole number, 1–300) and every v2 bootstrap **503** carries `Retry-After: 5` (§3.5). From 1.3.0 (unreleased, P3-4a) a collection mutation's **503 `collection_busy`** (§5.3) and every **503 from the collections snapshot** (§5.2a) also carry `Retry-After: 5`. Other routes and statuses do not send it. Clients wait at least that long before retrying, and use their own backoff when the header is absent (1.2.5).

**Compression (K1).** 1.2.5 never compresses. From 1.3.0 a blueprint `after_request` hook (`_compress_json_response`, 1.3.0 `__init__.py:249-273`) gzips a plugin response (level 4) when **all** of these hold:
- the request's `Accept-Encoding` allows gzip: `gzip` or `x-gzip` with q>0, or, when neither is listed, `*` with q>0. `gzip;q=0` (or `*;q=0` with no explicit gzip) refuses it; names are case-insensitive;
- the status is 200;
- the mimetype is `application/json`;
- the uncompressed body is at least 1,024 bytes;
- the response has no `Content-Encoding` yet and is neither streamed nor `direct_passthrough`.

A compressed response carries `Content-Encoding: gzip` and `Content-Length` set to the **compressed** size. Every response that meets the last four conditions (whether or not the client accepted gzip) gets `Accept-Encoding` appended to its existing `Vary` (for example `Vary: Authorization, Cookie, Accept-Encoding`), never duplicated. Errors, small bodies, binary vectors and host routes outside the plugin blueprint are never compressed. The two JSON download attachments are also plugin JSON, so they are gzip-eligible like any other route: the collection backup download (`_backup_response`, `collection_manager.py:358`, `application/json; charset=utf-8`) and the provider-identity transition manifest download (`lumae-provider-rekey-<id>.json`, 1.3.0 `__init__.py:2482-2505`). `Content-Disposition` is unchanged; a client or browser saving the file receives the decoded JSON. The JSON after decoding is byte-for-byte the uncompressed body.

Client rules: send `Accept-Encoding: gzip` only when the HTTP stack decodes it (native stacks do this transparently). Never use `Content-Length` as the decoded size: a transparent decoder may drop it or leave the compressed size (C-7). Measured on a 50-row page with real-sized (~20 KB) edges: about 1,002 KB → 372 KB (2.7×, level 4) when the rows' edges differ; pages whose edges repeat compress far more.

### 1.6 Timestamps

Timestamps are ISO-8601 strings, but the zone varies. Clients must accept every form below.

| Field | Column type | Wire form |
|---|---|---|
| profile `analyzed_at` | `TIMESTAMP` without zone (`__init__.py:1222`) | **no zone designator**, for example `2026-09-24T10:11:12.123456`; wall-clock time in the database session zone (`catalog_enrichment.py:96-99`). **Unchanged in 1.3.0**: the column has no zone, so the server cannot convert it, and it is part of the stored profile payload that events, snapshots and reads must agree on. |
| profile change `created_at` (`/profiles/changes` and v2 catch-up), v2 `expires_at`, relationship `computed_at`/`started_at`/`completed_at`/`updated_at` | `TIMESTAMPTZ` | 1.2.5: `…Z` when the server runs in UTC, otherwise with a numeric offset such as `+02:00` (`profile_bootstrap.py:209-210`). **From 1.3.0 (P1-6): always UTC with `Z`**, for example `2026-09-24T08:11:12.123456Z`, whatever the database TimeZone (`_iso` in `profile_bootstrap.py` and `catalog_enrichment.py`). Catch-up events captured by a 1.2.5 server keep the form they were captured with. |
| collection `created_at`/`updated_at`/`deleted_at`/`added_at`, change `created_at` | `TIMESTAMPTZ` | `…Z` in UTC, otherwise a numeric offset, in 1.2.5 and 1.3.0 (`collection_manager.py:234-237`) |
| shelf `addedAt`/`at` | client-supplied number | stored and echoed as sent (`shelves.py:41-44`) |

Never compare server timestamps with the device clock. `expires_at` is advisory; the server decides expiry with its own `now()` (`profile_bootstrap.py:195-197`). Parse timestamps as ISO-8601 with an optional zone (`Z` or an offset), and keep accepting offsets from 1.2.5 servers.

---

## 2. Health and capabilities

### `GET /api/health` (`__init__.py:1823-1864`)

This route always answers 200 (unless an exception occurs, or the request carries a malformed session: 401, as in 1.2.5, §1.2). It has no side effects. From 1.3.0 it also reads the `integrity` object below (two index lookups, well under 1 ms at 94k profiles and 200k collection events).

| Key | Value in 1.2.5 | Source |
|---|---|---|
| `plugin` | `"lumae_analysis"` | 1828 |
| `plugin_version` | `"1.2.5"`; `"1.3.0"` from 1.3.0 (unreleased, P1-3) | 1829 |
| `core_version`, `core_adapter`, `supported_core_range` | host detection; the range is `">=2.6.0,<4.0.0"` | 1830-1832 |
| `sync_contract` | `{revision, producer, core_api_contract, streams:{catalog, analysis, profiles:{schema_version:1, analyzer_version:1, semantic_contracts:["lumae_playback_profile_v1"]}, credits, relationships}}`. **1.8.0 (unreleased, K13) adds** `streams.loudness: {schema_version: 1}`, the loudness stream's gate (§3.9) | `sync_contract()`, 1765-1801 |
| `schema_version` | `1` (profile schema) | 1834 |
| `analyzer_version` | `1` (waveform analyzer) | 1835 |
| `status` | `"ok"` when the core is supported, otherwise the core compatibility status | 1862 |
| `capabilities` | the table below | 1836-1861 |
| `integrity` | absent | **New in 1.3.0 (unreleased, P1-3, AUD-05).** Operator diagnostics, not a client gate: `{collections_feed_ok: bool\|null, profiles_unpublished_ready: int\|null, profiles_orphaned: int\|null, profiles_checked_at: string\|null, fences_installed: bool\|null}` (`profiles_orphaned` from P3-7). `fences_installed` is live (one catalogue lookup): `false` means the 1.3.0 migration has not installed every old-writer fence (`writer_generation` NOT NULL without default on `profile_changes` and `catalog_changes`, no default on `collection_changes.seq`). `collections_feed_ok` is live: `false` means a collection change row sits past the feed head, and every collection mutation then returns 503 `collection_feed_invariant` (§5.3) until an operator repairs it. `profiles_unpublished_ready` counts current `ready` source profiles with no published row, and `profiles_orphaned` published profiles whose track the source's current catalogue generation no longer has; both are recounted at install, at web-worker start and by the settings repair (P3-7), and `profiles_checked_at` (UTC, `Z`) says when. `null` means unknown (no database or an older schema). Repair SQL: `docs/runbooks/UPGRADE_1.3.md`. |

`capabilities`: every key that exists today, with exact names.

| Key | Fields (1.2.5) | Notes |
|---|---|---|
| `profile_bootstrap` | `protocol_version: 2`, `schema_version: 1`, `auth: "host_authenticated"`, `transfer_contract: "source_scoped_v1"`, `available: bool`. **1.3.0 adds** `auth_enabled: bool`, `sliding_expiry: true`, `idempotent_create: true` (P1-6). **1.3.4 adds** `create_adoption: true` (K12). | 1.2.5: `available` is only `bool(config.DATABASE_URL)` (1842). It is **not** a probe. **From 1.3.0 (K4):** `available` is `true` only when `DATABASE_URL` is set, the v2 tables and the 1.3.0 session columns exist, and a probe on the plugin's own connection succeeded; a success is cached for 60 s and a failure for 10 s, and the probe connects with a 2 s timeout (`profile_bootstrap.availability`). `auth_enabled` is the host's live `AUTH_ENABLED` (§1.2); `auth` keeps its 1.2.5 value. `sliding_expiry` gates K3, `idempotent_create` gates K5 and `create_adoption` gates K12 (§3.5). |
| `edge_profiles` | `schema_version: 2`, `method: "lumae-edge-kweighted-bands-48k-k4-v2"`, `available: bool`, `enabled: bool`. **1.3.0 adds** `served: true` and `stored: bool|null`. | `available`: the process's PyAV runtime qualifies (`edge_profiles.edge_runtime_status()`): PyAV >= 16.0 with libswresample, and the real decode+resample path reproduces the bundled reference measurements (`edge_qualification_v2.json`) within ±2 centidB and ±4 Q15, frame counts and digital-zero positions exact. Qualification runs once per process (about 0.1–0.2 s). **From 1.3.0 (unreleased)** the exact PyAV 16.1.0 / libswresample 6.1.100 pin of 1.2.5 is gone; `measurement.resampler` and `source.decoder` record the actual runtime (for example `pyav-17.1.0-swr-6.3.101`). `enabled`: the setting `edge_profiles_enabled` and `available` (`__init__.py:2762-2763`). **From 1.3.0 (unreleased):** `available` and `enabled` describe only the answering web process (its PyAV runtime and the setting); edges are computed by the analysis worker, so they say nothing about whether transfers carry edges. `served: true` states that every profile transfer (v2 pages and catch-up, legacy bootstrap, `/profiles/changes`, `/api/profiles`) embeds a published edge whenever one exists, whatever `available`/`enabled` say. `stored` is live (one `LIMIT 1` probe of `edge_profiles`): `true` when at least one edge is stored, `false` when none is, `null` when unknown (no database or an older schema). It is install-wide, not per source. Clients size profile pages by it: small pages (for example 50 rows) unless `stored` is `false`; without `served` (1.2.5), assume edges may be present. **Also new in 1.3.0 (unreleased, edge priority plan):** `analyzable: bool|null` is the gate for `edges/analyze` and `edges/backfill`: `false` when the setting is off; otherwise `true` when the answering process or an analysis worker that reported within 6 hours has a qualified runtime, `false` when fresh worker reports all lack one, `null` when no worker has reported (treat as unknown and retry later). Workers report at start, on every edge task and on each reconcile tick (`edge_runtime_state`); from 1.9.0 on each worker-runner turn instead of the tick, and the web process qualifies its own runtime before its runner takes heavy work. `worker_runtime` is the freshest such report (`{available, pyav, libswresample, reason, detail, qualified_at, qualification_ms, reported_at}`) or `null`. `server_backfill: true`: the server walks the whole library itself (§3.6), so a client only needs to request edges for tracks it is about to use. `edge_status: true`: `GET /api/profiles` accepts `edge_status=1` (§3.2). `deferred_requests: true`: the analyze routes answer a `deferred` list (§3.6). **1.9.0 (runner plan R6) adds** `pending_requests: true`: on-demand requests are recorded for Lumae's runners and never refused, so the `deferred` lists are always empty. `queue: {pending, running, interactive}` job counts, or `null` when unknown. A client without `analyzable` (older plugin) keeps gating on `available && enabled`. **1.7.0 (unreleased, SF.3) adds** `schema_versions: [2, 3]`: every profile transfer serves edge schema v3 to a client that asks for it (§4.5); absent means `[2]`, and `schema_version` stays `2`. |
| `personal_discovery` | `schema_version: 1`, `enabled`, `scope: "shared"\|"personal"`, `features: ["album_memory_context","enjoyment_feedback"]` | out of scope here; see `docs/discovery-api-v1.md` |
| `music_metadata` | `schema_version: 1`, `enabled`, `provider: "musicbrainz"`, `daily_request_limit: 80`, `recording_membership: true` | out of scope |
| `shelves` | `schema_version: 1`, `enabled`, `scope` | `enabled` is the collection-manager setting. `scope` is `"shared"` or `"personal"`, the caller's collections principal (§1.2); **from 1.3.0 (P3-4b)** it is `null` when the host auth method names no principal, and then every shelf, collection and personal-discovery route answers that caller 401. The same holds for `personal_discovery.scope` and `collections.scope`. |
| `vibes` | absent in 1.3.4 and earlier. **1.4.0:** `schema_version: 1`, `enabled`, `scope`, `max_vibe_bytes: 65536` | Saved Vibe sync (§5.5). `enabled` and `scope` follow the `shelves` rules above. |
| `covers` | absent in 1.4.0 and earlier. **1.5.0:** `schema_version: 1`, `enabled`, `scope`, `max_cover_bytes: 4096`, `max_image_bytes: 524288`, `image_types: ["image/jpeg","image/png","image/webp"]` | Custom covers (§5.6). `enabled` and `scope` follow the `shelves` rules above. |
| `journeys` | absent in 1.8.0 and earlier. **1.9.0:** `schema_version: 1`, `enabled`, `scope`, `max_journey_bytes: 1500000` | Journey sync (§5.7). `enabled` and `scope` follow the `shelves` rules above. |
| `pick_exclusions` | absent in 1.10.x and earlier. **1.11.0 (KX.9):** `schema_version: 1`, `enabled`, `scope`, `max_list_bytes: 262144`, `max_track_ids: 4096`, `max_resolved_ids: 100000`, `resolved_page: 5000` | Exclude from Keep playing (§5.9). `enabled` and `scope` follow the `shelves` rules above. |
| `collections` | `schema_version: 1`, `backup_version: 1`, `enabled`, `scope`. **1.3.0 adds** `feed_epoch: true` (K8, P3-4a), `contract: 2` (K9, P3-4b) and `source_scoped_items: true` (K10, P3-5a). **Unreleased (for 1.12.0, CA.1) adds** `artist_items: true` (§5.10). | `collection_manager.py:18-20, 53-57`. `feed_epoch` gates the feed `epoch` echo and 410 (§5.2) and the snapshot route (§5.2a). `contract` is the collections contract a request can opt in to with the header `X-Lumae-Collections-Contract` (K9, §5.3); it also covers shelf mutations (§5.4). |
| `catalog_mirror` | `contract_revision`, `catalog_schema_version: 3`, `analysis_schema_version: 2`, `catalog_builder_version`, `supported_core_range`, `supported_provider_types: ["navidrome"]`, `features: [...]` | `catalog_capability()`, 1753-1762. `features` is the static `CATALOG_FEATURES` list (120-162), which includes `profile_cursor_stream` and `source_scoped_profiles`. **1.6.0:** `supported_provider_types: ["jellyfin", "navidrome"]` (sorted); see §2.1. |
| `credits` | `credits_service.capability()` | out of scope |
| `transport` | `gzip: true` | **New in 1.3.0 (unreleased, K1).** Informational: gzip is negotiated per request through `Accept-Encoding` (§1.5). Absent in 1.2.5. |
| `profile_stream` | `edge_refs: true` (1.3.0), `omit_edges: true` (unreleased, for 1.12.0) | **New in 1.3.0 (K6, P3-2):** `edge_refs` accepts the edge-reference opt-in on `/profiles/changes` and on v2 create (§3.7). **Unreleased (for 1.12.0):** `omit_edges` accepts `include_edges=0`/`false` on `/api/profiles`, `/api/profiles/bootstrap`, `/api/profiles/changes` and `include_edges: false` on v2 create to omit `edge_profile` and `edge_profile_ref` server-side without querying `edge_profiles`. Absent in 1.2.5. |
| `analysis_vectors` | `generation_fallback: true`, `missing: true`, `strict_generation: true` | **New in 1.3.0 (unreleased, F9, Phase C).** `POST /api/catalog/analysis/vectors` serves a pruned generation from the current one, lists absent ids in `missing`, and accepts `strict_generation` (§3.8). Absent in 1.2.5. |
| `analysis_chromaprints` | absent in 1.10.x and earlier. **1.11.0:** `version: 1`, `available: bool`, `max_ids: 100`, `max_items: 4096`, `encoding: "u32le-base64"` | `POST /api/catalog/analysis/chromaprints` (§3.8a). `available` is true on the v3 adapter unless the host's `CHROMAPRINT_COLLECTION_ENABLED` is false: the host keeps prints, which doesn't mean every track has one. The route exists whenever the key does. |
| `loudness` | absent in 1.7.x and earlier. **1.8.0 (unreleased, K13):** `version: 1`, `methods: ["bs1770-4-48k", "bs1770-4-native"]`, `album: true` | Describes the loudness stream (§3.9); a client gates on `sync_contract.streams.loudness`. |

**Keys that do not exist in 1.2.5.** A client must treat each of these as absent/false: `integrity` (top level, added in 1.3.0, P1-3), `transport` (added in 1.3.0, K1), `profile_stream` (added in 1.3.0, K6), `analysis_vectors` (added in 1.3.0, F9), `profile_bootstrap.sliding_expiry`, `profile_bootstrap.idempotent_create`, `profile_bootstrap.auth_enabled` (these three added in 1.3.0, P1-6), `edge_profiles.compact_transport`, `edge_profiles.served`, `edge_profiles.stored` (both added in 1.3.0), `edge_profiles.analyzable`, `edge_profiles.worker_runtime`, `edge_profiles.server_backfill`, `edge_profiles.edge_status`, `edge_profiles.deferred_requests`, `edge_profiles.queue` (all added in 1.3.0), `edge_profiles.pending_requests` (added in 1.9.0), `collections.feed_epoch` (added in 1.3.0, P3-4a), `collections.contract` (added in 1.3.0, P3-4b), `collections.source_scoped_items`, `vibes` (added in 1.4.0, §5.5), `covers` (added in 1.5.0, §5.6), `servers[].provider_server_id` and `servers[].provider_version` (added in 1.6.0, §2.1), `edge_profiles.schema_versions` (added in 1.7.0, §4.5), `loudness` and `sync_contract.streams.loudness` (added in 1.8.0, §3.9), `journeys` (added in 1.9.0, §5.7), `analysis_chromaprints` (added in 1.11.0, §3.8a), `pick_exclusions` (added in 1.11.0, §5.9), `collections.artist_items` (unreleased, for 1.12.0, §5.10), `profile_stream.omit_edges` (unreleased, for 1.12.0, §§3.2–3.5), `servers[].provider_identity_transition.rekey_contract`, `.last_applied_transition_id`, `.last_applied_contract`, `.last_applied_first_seq`, `.last_applied_last_seq`, `.last_applied_manifest_sha256` and `.retained_transitions` (added in 1.6.0, §2.2), the manifest's `previous_transition_id` (v2 manifests only, 1.6.0, §2.2), and `lumae_analysis_profiles`.

> Note: `lumae_analysis_profiles` is a **manifest** capability in `plugin.json` (with `schema_version`, `analyzer_version`, `profile_source`, `features`). It is not part of the health payload. See §9 item 1.

### Choosing v2 bootstrap (what Auralscape does today)

The client uses v2 only when all of these hold: `status == "ok"`, `profile_bootstrap.available`, `protocol_version == 2`, `schema_version == 1`, `auth == "host_authenticated"` and `transfer_contract == "source_scoped_v1"`. Otherwise it uses the legacy `/profiles/bootstrap`. Incremental sync always uses legacy `/profiles/changes`. This client behaviour (`profileBootstrapV2.ts:69-93`, `pluginEnrichmentSync.ts:264-325`) was *verified in the 2026-09-24 audit* (`docs/audit/2026-09-24/LUMAE_AUDIT_2026-09-24.md`; hand-off H.2); it cannot be checked from this repo.

### Discovering `catalog_instance_id`

Every profile route is scoped by `catalog_instance_id`. Clients get it from `GET /api/catalog/health` → `servers[].catalog_instance_id` (`__init__.py:1867` onwards).

### `GET /api/catalog/health` is read-only from 1.3.0 (unreleased, P2-1)

The response shape and values are unchanged. What changed is when its values are computed:
- The route still pings the provider on every request. It writes the provider-identity observation only when a stored field of it would change, and then commits that change itself, per server, before reading on. That is the case when:
  - the transition state, provider version, detection reason or required action changes;
  - a failed ping reports an error text different from the stored one (a ping that keeps failing the same way writes once);
  - while the state is `normal`, the observation's baseline follows the published catalogue and projection generations. So the first request after either publishes writes once.
- **From 1.5.1 a failed ping is not evidence.** It writes only `provider_identity_transition.last_error` (once per distinct error text, as above). `state`, `detection_reason` and `required_action` keep their stored values, so a ping failure no longer closes `catalog_sync_allowed`, `analysis_sync_allowed` or `v3_readiness.admission`, and adds no `provider_identity_transition` blocker. The next verified ping sets `last_error` back to `null`. Up to 1.5.0, one failed ping on a published catalogue stored `state: "transition_pending"` with `detection_reason: "provider_version_unverified"` and `required_action: "retry_provider_identity_check"`, and later successful pings kept it pending until a catalogue refresh re-inspected the IDs (the `provider_identity_recheck` cron, up to 30 minutes). A verified ping now clears those two values where 1.5.0 left them. A real Navidrome upgrade is still detected by the next ping that answers, which closes admission as before.
- The route no longer re-inspects an applied transition's AudioMuse migration (`audiomuse_health`); the `provider_identity_recheck` cron refreshes it at minutes 2 and 32 of every hour (from 1.9.0 the server runner, at most every 30 minutes while a transition needs it; no cron row).
- The counts behind `servers[].v3_readiness` (eligible, mapped and fingerprinted tracks, link counts) and therefore its `blockers` and `admission` come from a committed summary. It holds exactly what the former live query returned when it was taken:
  - link counts are written in the transaction that publishes a projection generation;
  - catalogue coverage is recounted right after every catalogue refresh and every projection, including one that publishes nothing.
  So an AudioMuse mapping or Chromaprint change appears with the next catalogue refresh or projection; every analysis run and every provider-migration recheck ends with one. For the moment between a publication and its recount, or when no summary describes the published generation and server, the route counts live, read-only, as 1.2.5 did.
- 1.2.5 answered in about 0.4 s p95 at 94k tracks, and the route wrote to the database on every request. 1.3.0 answers in about 5 ms p95, excluding the provider ping, and performs no write when nothing changed.
- From 1.3.0 (P3-10, LUM-021) the free-text error fields are redacted and capped at 300 characters: whitespace is collapsed, so a multi-line error becomes one line, and credentials, tokens and file paths are masked. The fields are `servers[].catalog.last_error`, `servers[].analysis.last_error`, `servers[].preparation.last_error` and `servers[].provider_identity_transition.last_error`, plus `reason` of a 503 `server_discovery_failed`; `last_error` of `/api/catalog/prepare` is treated the same way. Field names and types are unchanged, a retry category code is returned as is, and structured codes (`status`, `phase`, `refresh_reason`, `detection_reason`, `required_action`) are untouched.


### 2.1 Music servers and provider identity (1.6.0)

**Supported server types.** `catalog_mirror.supported_provider_types` is `["jellyfin", "navidrome"]` from 1.6.0 (`["navidrome"]` before). Jellyfin needs release 12.0 or later. Every other type (Emby, Lyrion, Plex, an unknown or empty value) is hidden: such a server is listed in `/api/catalog/health` with `status: "provider_unsupported"`, `supported: false` and no `catalog_instance_id`, and a persisted source of such a type is never resolved, fetched, streamed, rekeyed or deleted. Emby and Lyrion have no reader at all from 1.6.0 (JF.2). A catalogue never changes server type: if AudioMuse later names another type for the same server, the source keeps its type and the identity check below blocks it.

**Per-source identity fields** (additive, every `servers[]` entry of `/api/catalog/health` that has a catalogue):

| Key | Type | Meaning |
|---|---|---|
| `provider_server_id` | string or `null` | The Jellyfin server `Id` (from `/System/Info/Public`, 32 lowercase hex characters) bound to this catalogue at its first verified probe. `null` for Navidrome, and for a Jellyfin catalogue not yet probed. Never changes once bound. |
| `provider_version` | string or `null` | The server version the identity guard last verified: Navidrome `ping` `serverVersion`, Jellyfin `/System/Info/Public` `Version`. Equal to `provider_identity_transition.current_provider_version`. |

A client cross-checks them against the server it signed in to (Jellyfin: `Id` and `Version` from its own `/System/Info/Public` probe) before it adopts the catalogue.

**Jellyfin identity guard.** Every observation (`/api/catalog/health`, a refresh, the identity recheck: the `provider_identity_recheck` cron up to 1.8.0, the server runner from 1.9.0) probes `GET {server}/System/Info/Public` without credentials. No Navidrome canonical-ID logic ever runs for a Jellyfin catalogue. The outcome is the source's `provider_identity_transition` (same object and states as for Navidrome: `normal | transition_pending | applied | blocked`):

| Probe result | `state` | `detection_reason` | `required_action` |
|---|---|---|---|
| The bound server (or the first one seen, which is then bound), `ProductName` contains "Jellyfin", `Version` ≥ 12.0.0 | `normal` (an `applied` state is kept) | `fresh_catalogue` before the first publication, else `provider_identity_verified` | `null` |
| Another server `Id` than the bound one | `blocked` | `provider_server_changed` | `restore_provider_server` |
| `Version` below 12.0.0 or unparseable | `blocked` | `provider_version_unsupported` | `upgrade_jellyfin` |
| `ProductName` without "Jellyfin" | `blocked` | `provider_product_mismatch` | `restore_provider_server` |
| AudioMuse names another server type for this catalogue's server | `blocked` | `provider_type_changed` | `set_up_new_catalogue` |
| No answer, or no `Version` or `Id`, or still starting after 3 tries | unchanged (the stored value) | unchanged | unchanged |

A failed probe is not evidence, as for Navidrome from 1.5.1 (§2): it stores only `provider_identity_transition.last_error` (once per distinct error text); `state`, `detection_reason` and `required_action` keep their stored values, so an unanswered probe neither closes client admission nor lifts a block, an applied transition keeps its action and a proven move keeps its pending rekey. The call that saw the failure still fails closed: a refresh never reads a server it could not verify, and the analysis projection of a published `normal` catalogue defers (`provider_identity_unverified`), as for Navidrome. The next verified probe sets `last_error` back to `null`. A starting Jellyfin answers 503, and sometimes briefly a camelCase body (`version`, `id`) before the normal PascalCase one: the probe accepts either casing, and asks again up to 3 times, 1 s apart, on a 503 or a body without `ProductName`.

`blocked` and `transition_pending` deny catalogue and analysis sync (`catalog_sync_allowed: false`), as for Navidrome. A blocked Jellyfin server, or one the refresh's own probe could not verify, is never read: the refresh stops before fetching, and the last complete generation stays published. A different server `Id` is never adopted as the same catalogue, whatever its library looks like; when the bound server answers again, the block lifts. `provider_type_changed` also applies to a Navidrome catalogue whose AudioMuse server row now says `jellyfin`.

**Jellyfin catalogue.** The plugin reads each selected music library (`/Items?ParentId=<library>&Recursive=true`, Audio and MusicAlbum) inside the bound AudioMuse server context, so it uses that server's own credentials (AudioMuse sends `Authorization: MediaBrowser Token="…"`; Jellyfin 12 rejects the legacy `X-Emby-Token` forms by default). `libraries` and track library membership are produced exactly as for Navidrome; a track visible in two libraries is one track with two memberships. A track's album is its `AlbumId`; `ParentId` (a folder, a `CD1`/`CD2` disc folder on multi-disc albums) is kept only on a track without `AlbumId`. Payloads keep the Jellyfin item's own keys (`Id`, `Name`, `AlbumId`, `ArtistItems`, `ProviderIds`, compact `MediaSources`, …) minus user data, paths and blur hashes; Jellyfin's untagged-date value `0001-01-01` is dropped (no `PremiereDate`, no year). A track's `suffix` (published as `audio_properties.container`) is the file's own extension, lower-case (`m4a`, `flac`, `mp3`, `opus`, `ogg`, …), as Navidrome's is; only when the file has none, a single-token container, then the audio codec (`aac`/`alac` → `m4a`, `vorbis` → `ogg`, `pcm_*` → `wav`). Jellyfin's own `Container` is ffprobe's demuxer list for MP4 files (`mov,mp4,m4a,3gp,3g2,mj2`) and `ogg` for an Opus file; a comma list is never published (the payload's `Container` keys are dropped when they hold one), and the file path never is. `cover_art_id` is the item whose `Primary` image shows the entity (the track, else its album; the album; the artist). Artist portraits come from `/Artists` and `/Artists/AlbumArtists` with `ParentId` (their `MusicArtist` IDs equal the tracks' `ArtistItems`/`AlbumArtists` IDs; `/Persons` IDs never do); a failed portrait walk keeps the published portraits. A library the AudioMuse account may not open (Jellyfin answers 401 "… is not permitted to access Library …" while the token is valid), a 401 for the account itself and an unknown library (400) each stop the refresh with their own `last_error`, and the last complete generation stays published. Jellyfin `ProviderIds.MusicBrainzRecording` maps to `external_ids.musicbrainz_recording_id` and `MusicBrainzTrack` to `external_ids.musicbrainz_release_track_id`; the analysis projection's dedup check (a shared analysis ID whose occurrences carry no common recording ID gets `provider_evidence_conflict`) reads only `MusicBrainzRecording` and ISRC for Jellyfin, so one recording on two releases is no conflict (Navidrome unchanged). The workbench stream and artwork proxies (§5.1a) also use the catalogue's own server credentials, never the host's legacy global settings; a Jellyfin preview streams `/Audio/{id}/stream?static=true` (the original file with byte ranges; `/Items/{id}/Download` needs Jellyfin's download permission); a source whose server type changed is answered 409 `provider_type_changed`.

A proven move (§2.2) is the one other way a Jellyfin catalogue enters `transition_pending`: `detection_reason: "provider_ids_moved"`, `required_action: "wait_for_lumae_rekey"`.

### 2.2 Jellyfin moves: `provider_identity_rekey_v2` (1.6.0)

Jellyfin item IDs are `MD5(type + path)`. Moving, renaming or re-casing a file or folder gives its tracks, and its album, new IDs, and the old IDs answer 404; artist IDs are name-based and stay. Moving the files back restores the old IDs. (Jellyfin's own user data follows the move; its server playlists drop the moved entries.) A Jellyfin catalogue therefore keeps a moved track's identity through a fingerprint rekey. Nothing in this section ever runs for Navidrome.

**Held tracks.** A published track that a complete scan no longer returns, while its library is still read, is held: its published rows are carried unchanged (same payload, fingerprints, album totals and memberships) into every generation for 14 days from the first refresh that missed it. There is no availability flag the plugin could publish, so a held track looks exactly as before; it cannot play (Jellyfin answers 404) until it is rekeyed or comes back. A held ID that reappears is released: no event, no rekey. A held track still unpaired after 14 days becomes an ordinary `delete`. A track whose library is no longer read is an ordinary `delete` at once. Held tracks are not listed in health.

**Pairing.** A held track pairs with a new track when AudioMuse maps both to the same content fingerprint (`track_server_map.item_id`, an `fp_…` ID; the held track's own fingerprint is read from the plugin's analysis link first, then AudioMuse's map), that fingerprint belongs to exactly one held track and to exactly one track of the current scan, and that track's ID is not published. Only IDs of the latest successful scan are targets, so a rekey never goes to a stale ID. Duplicates (two held tracks, or two current tracks, with one fingerprint) never pair: the held tracks run out their 14 days and the new tracks publish as new. Album and artist rekeys are derived from the track pairs only when unambiguous: one-to-one in both directions, the old ID absent from the target, the new ID never published, and (artists) the new artist credited only by rekeyed tracks or albums.

**Held-back tracks.** A new track that could still become a pair target is not published yet: a pair target until its rekey publishes, and an unmapped new track whose album artist, album, disc, track number and title match a held, fingerprinted track until AudioMuse maps it or the held track is released. The pairs of one album wait while a sibling's target still waits for AudioMuse, so the album rekey can be derived. A new album whose only tracks are held back is not published either. While AudioMuse runs an analysis, cleaning or migration task, or the stored analysis baseline is incomplete, pairs wait the same way and no transition opens.

**Transition.** The source's `provider_identity_transition` (same object and states: `normal | transition_pending | applied | blocked`) adds `rekey_contract`: `"provider_identity_rekey_v2"` for a Jellyfin rekey under way or applied, `null` for Navidrome (v1) and when no rekey is under way. A proven pair opens `transition_pending` with a new `transition_id` (`detection_reason: "provider_ids_moved"`, `required_action: "wait_for_lumae_rekey"`, `counts.rekey` = mappings); like v1 it needs two identical scans of the target (same catalogue, same mappings, same baselines). The refresh that opens it runs the confirming scan at once, so the pending window is one extra scan. Publication then works exactly as v1 (one transaction: new catalogue and analysis generations, plugin-owned state rekey, contiguous journal range, pinned previous generation, manifest) and sets `applied` with `audiomuse_health: "ready"` (the pairs are AudioMuse's own current mappings) or `"busy"` while AudioMuse runs a task (`required_action: "wait_for_audiomuse_analysis"`). Transitions are sequential; every one has its own `transition_id`. A publication that fails 3 times in a row is abandoned: the transition returns to `normal` with `detection_reason: "provider_rekey_abandoned"`, the old tracks stay held until their 14 days end and the new ones publish as new tracks.

**Applied transitions in health** (additive, every `provider_identity_transition`, Navidrome included). The current `state` describes only the transition under way; an applied transition stays visible whatever happens next (a later transition abandoned, a block that cleared back to `normal`):

| Key | Type | Meaning |
|---|---|---|
| `last_applied_transition_id` | string or `null` | The newest applied transition of the catalogue (from its retained manifest); `null` when none was ever applied. |
| `last_applied_contract` | string or `null` | Its contract: `provider_identity_rekey_v1` or `provider_identity_rekey_v2`. |
| `last_applied_first_seq`, `last_applied_last_seq` | integer or `null` | Its journal range. |
| `last_applied_manifest_sha256` | string or `null` | Its manifest hash. |
| `retained_transitions` | array | The newest 100 applied transitions, oldest first: `{transition_id, contract, previous_transition_id, published_catalog_generation, first_seq, last_seq, manifest_sha256}`. `previous_transition_id` is `null` for a v1 transition and for the catalogue's first one. |

Every manifest is retained and served by the manifest route, not only the latest. A client whose checkpoint fell out of the retained journal applies the transitions after it in this order (or walks `previous_transition_id` back from `last_applied_transition_id`), using each manifest's `mappings`.

**Journal.** One contiguous `catalog_changes` range with `change_reason: "jellyfin_fingerprint_rekey_v2"`: the rekey events (`operation: "rekey"`, `entity_id` the new ID, `old_entity_id` the old one, full payload; artists, then albums, then tracks), then the ordinary upserts and deletes of the same scan. Every event's `evidence` carries `transition_id`, `provider_version_before` and `provider_version_after` (the Jellyfin `Version` before and after; usually equal), `deterministic: false`, `analysis_identity_preserved: true` and `kind: "audiomuse_fingerprint"`. A track rekey adds `fingerprint_id`; an album or artist rekey adds `derived_from: "track"` and `fingerprint_ids` (sorted, the fingerprints of the track pairs it was derived from).

**Manifest.** `GET /api/catalog/provider-identity/manifest?transition_id=<id>` returns the same fields as v1 with `contract: "provider_identity_rekey_v2"` (v1 manifests report `"provider_identity_rekey_v1"`): `transition_id`, `catalog_instance_id`, `baseline_catalog_generation`, `published_catalog_generation`, `baseline_analysis_generation`, `published_analysis_generation`, `provider_version_before`, `provider_version_after`, `target_fingerprint`, `first_seq`, `last_seq`, `counts`, `analysis_baseline`, `mappings`, `manifest_sha256`, `created_at`. `manifest_sha256` is, as for v1, the SHA-256 of `json.dumps(manifest, sort_keys=True, separators=(",", ":"))` over every field except `manifest_sha256` and `created_at`. `mappings` is `[{entity_type, old_id, new_id}]` sorted by entity type (artist, album, track) and `old_id`; every ID is 32 lowercase hex characters, the mapping is one-to-one per entity type, `old_id != new_id`, and no ID is both an old and a new ID anywhere in the manifest. `target_fingerprint` is the SHA-256 of the v1 stable-scan fingerprint of the target and the canonical mappings. A v2 manifest adds `previous_transition_id`: the catalogue's previous applied transition (any contract), `null` for the first; it is part of the hashed fields of a v2 manifest and absent from v1 manifests. As for v1, `published_catalog_generation` and `published_analysis_generation` are the baselines plus one, `last_seq − first_seq + 1 = counts.rekey + counts.addition + counts.confirmed_removal`, `counts.conflict` is 0 and `analysis_baseline.integrity` is `true`.

**What moves with the rekey** (as v1): source and published profiles (a published profile is a `deleted` event for the old ID and a `ready` event for the new one; edge profiles are recomputed), loudness records (from 1.8.0, K13: rekeyed in place, the loudness stream's epoch rotates, §3.9), Living Collections items (feed events, §5.2), shelves, Vibes, covers, journeys (from 1.9.0, §5.7) and the carried analysis links. Derived rows a target ID still held from an earlier publication (an ID that came back) are removed first. The legacy pre-registry profile table is never touched for Jellyfin. Personal discovery records are not rewritten, as for v1: a client applies the journal or the manifest to its own records.

### 2.3 Tags from Jellyfin files (1.6.0)

Jellyfin 12 does not expose several tags that Navidrome serves through OpenSubsonic (measured on 12.2.0: release type, compilation and explicit flags, lyricist/producer/engineer/mixer/remixer/arranger/conductor/performer credits, ISRC, disc subtitle, original date, BPM, sort names, ReplayGain peaks, album gain from tags, and any MP4 ReplayGain; its own `NormalizationGain` is never used). Whenever the plugin holds a Jellyfin track's original file (AudioMuse's analysis hook `audio_path`, or the file the plugin downloads for profiles), it reads the tags in an isolated child process, with mutagen when it is installed, else PyAV's container and stream metadata, and stores them per track. The next catalogue refresh merges them into the raw Jellyfin rows under exactly the OpenSubsonic keys the Navidrome reader produces, so the published fields and payload keys are the same as for Navidrome. Only tags present in the file are emitted; nothing is ever inferred. A Navidrome catalogue never reads files or this table.

| Tag (ID3 / Vorbis / MP4) | Track key (payload) | Album key (payload) | Canonical field |
|---|---|---|---|
| `TXXX:MusicBrainz Album Type`, `RELEASETYPE` | — | `releaseTypes` (list) | album `release_type`, inherited by its tracks |
| `TCMP`, `COMPILATION`, `cpil` | `isCompilation` | `isCompilation` | track `compilation` |
| `ITUNESADVISORY`, `rtng` (1/4 explicit, 2 clean) | `isExplicit`, `explicitStatus` | `explicitStatus` (`explicit` when any track is) | track `explicit` |
| `TCOM`, `TEXT`, `TIPL`, `TMCL`, `TPE3`, `TPE4`, `COMPOSER`, `LYRICIST`, `PRODUCER`, `ENGINEER`, `MIXER`, `REMIXER`, `ARRANGER`, `CONDUCTOR`, `PERFORMER` (`Name (instrument)`) | `contributors` (`[{role, subRole?, artist: {name}}]`, role order composer, lyricist, producer, engineer, mixer, remixer, arranger, conductor, performer) | — | — |
| `TSRC`, `ISRC` | `isrc` (list) | — | `external_ids.isrc` |
| `TSST`, `DISCSUBTITLE` | `discTitle` | — | `disc_title` (and the album's `disc_titles`) |
| `TDOR`, `TORY`, `ORIGINALDATE`, `ORIGINALYEAR` | — | `originalReleaseDate` (`{year, month?, day?}`) | — |
| `TBPM`, `BPM`, `tmpo` | `bpm` | — | — |
| `REPLAYGAIN_TRACK_GAIN`/`_PEAK`, `REPLAYGAIN_ALBUM_GAIN`/`_PEAK` | `replayGain` (`trackGain`, `trackPeak`, `albumGain`, `albumPeak`) | — | `_lumae.replay_gain` (`track_gain_db`, `track_peak`, `album_gain_db`, `album_peak`) |
| `TSOT`, `TITLESORT`, `sonm` | `sortName` | — | — |
| `TSOA`, `ALBUMSORT`, `soal` | — | `sortName` | album `sort_name` (before Jellyfin's own `SortName`, which stays in the payload) |

An album key is emitted only when every tagged track of the album that carries the tag agrees. The keys of a Jellyfin row with file tags are folded into its metadata fingerprint, so a changed tag is an ordinary `upsert` (a retagged file is re-read when its media changes and the plugin analyses it again). A fingerprint rekey (§2.2) carries the moved file's tags to the new ID. Known limits: PyAV does not return ID3 `TIPL` names or the MP4 `tmpo` atom (mutagen does); artist sort names have no OpenSubsonic track or album key and are not emitted; Opus `R128_*` gains are not converted. `release_type` and `external_ids.isrc` keep the Navidrome reader's existing text form of a list (`"['album']"`), on both paths (§2.4).

### 2.4 `release_type` and `external_ids.isrc` are text; a list is its Python list text

Album and track `release_type` and track `external_ids.isrc` are text (a string or `null`), never a JSON array. The plugin publishes each through `_text` (`catalog.py`: `str(value)`, NFC, trimmed, `""` → `null`), so what a client receives depends on what the server sent:

| Server value | Published text |
|---|---|
| a string (`"album"`, `"Album"`) | that string (`"album"`, `"Album"`) |
| a list: OpenSubsonic `releaseTypes: ["album", "compilation"]`, `isrc: ["NLTST2400001"]`; Jellyfin file tags (§2.3) the same | its Python list literal text: `"['album', 'compilation']"`, `"['NLTST2400001']"` |
| an empty list | `"[]"` |
| missing, `null` or empty text | `null` |

List text follows Python's `repr` of each element: single quotes; double quotes when the element holds a single quote and no double quote (`"[\"rock 'n' roll\"]"`); backslash escapes for a backslash, the quote and non-printable characters (`\\`, `\'`, `\t`, `\n`, `\r`, `\xNN`, `\uNNNN`, `\UNNNNNNNN`), printable non-ASCII as is; `, ` between elements, in the server's order and case. A track without its own value carries its album's `release_type` text unchanged. The raw provider `payload` keeps the server's own array (`payload.releaseTypes`, `payload.isrc`).

**Clients** must decode both a plain string and the list text, by scanning it, never by evaluating it as code, and must not compare the field with a single value (`release_type = 'album'` never matches a list). Unknown elements carry no meaning. Lumae (app step AS.25) decodes it in `src/lib/releaseTypes.ts` (`parseReleaseTypeList`, which also accepts a JSON array string, a `,`/`;`/`/`/`|`-separated string and an array) for every release-type read, stores the published text unchanged, and reads no ISRC.

**Kept for stability.** This text is the published format, not a defect to be fixed in place: `release_type` is part of every album's and track's `metadata_fp`, and `external_ids` of every track's, so publishing a real array or another text form would change almost every catalogue row at once: a catalogue-wide `upsert` wave to every phone, and Lumae Radio preparing its stations again. A different form needs a new, capability-gated field (§8 rules 1 and 2).

### 2.5 `POST /api/catalog/refresh` (`catalog_refresh_api`; SQ.1, 1.9.0)

Body: `server_id`, optional `catalog_instance_id`, optional `if_stale_for_seconds` (0–604,800). Answers:

| Status | Body `status` | Meaning |
|---|---|---|
| 200 | `fresh` | The published catalogue completed less than `if_stale_for_seconds` ago; nothing is recorded. |
| 202 | `queued` | The request is recorded (`catalog_state.refresh_wanted_at`) and the server runner refreshes on its next pass (runner plan R6), whatever AudioMuse is running. |
| 409 | `source_required`, `source_mismatch`, `rebind_required` | As before. |

Up to 1.8.0 a busy queue surfaced as AudioMuse's 409 (`[1201] Task In Progress`) and the request was dropped. From 1.9.0 nothing goes on AudioMuse's queue, so the answer never depends on what AudioMuse runs. A client reads the new catalogue with a later sync: a refresh is never awaited in the request. Any finished scan serves every request kept before it started, whatever ran it (an app's refresh, the server runner's own cadence `catalog_refresh_hours`, an analysis run's finalization, catalogue preparation).

From SQ.1 a refresh that changed the catalogue projects AudioMuse's analysis at once (as an analysis run's finalization does), so a new song reaches a client with the analysis AudioMuse already holds. Before, the catalogue could publish a song whose analysis stream entry followed only with the next finalization or projection.

### 2.6 Album and artist relationships while a build runs (SQ.2, 1.9.0)

`POST /api/catalog/relationships/prepare`, `GET …/relationships/status`, `…/bootstrap` and `…/changes` carry the relationship state: `status` (`not_initialized | queued | running | complete | failed | waiting_for_index`) describes the **build**, while `generation`, `cursor`, `album_count` and `artist_count` describe the last **published** generation. The bootstrap and changes routes always serve that published generation, whatever the build is doing. A client downloads it when `generation > 0` with a `cursor`, and waits only when nothing was ever published. Lumae up to the 2026-10-24 RCA waited whenever `status` wasn't `complete` (app SQ.3 fixes that, and works with every plugin version).

From SQ.2:
- A build that has staged its inputs finishes the generation it started when the catalogue generation or the analysis digest changes; `source_catalog_generation` and `source_analysis_generation` name the inputs it read, and `status` stays `queued` after its publication so the next build starts. A changed epoch, server or algorithm still restarts it.
- `prepare` records the request and wakes the runners, which build it step by step; it no longer queues a root task (`job_id` is absent).
- From W2 a build starts no sooner than 15 minutes after the change that asked for it and at most every 6 hours after the last publication; a source's first generation starts at once, and the settings page's rebuild starts one now. The published generation is served meanwhile.

From scoring revision 2 (1.9.2): the state also carries `scoring_revision`, the plugin's own revision of how relationships are scored (2: energy on the library's energy scale and moods as ranks, as the app's Album Dynamics v2; 1 before). A source whose published generation has an older revision turns `stale` at migration and the next build replaces it. `algorithm_version` stays 1 on every route, because Lumae rejects a relationship change page with any other value (`pluginEnrichmentSync.ts`).

From scoring revision 3 (1.10.2): `candidates` holds what the index finds. Before it, every candidate list was `[]` on a library whose analysis ids differ from its provider track ids, because the index's ids were looked up as track ids. Clients need no change; a revision 2 generation turns `stale` the same way and its replacement reaches them as ordinary upserts.

### 2.7 Catalogue and analysis bootstrap sessions; `GET /api/catalog/changes` (1.11.0)

The catalogue and analysis streams' sessions (`POST /api/catalog/bootstrap-sessions` with `stream: "catalog"|"analysis"`, pages from `GET /api/catalog/bootstrap` and release with `DELETE /api/catalog/bootstrap-sessions`, the token in `X-Lumae-Bootstrap-Token`) are not the v2 profile sessions of §3.5. Only what 1.11.0 changes is listed here.

- **Principal.** A session belongs to its creator's caller kind: `user:<name>` for a signed-in host account, `bearer` for the installation token, `anonymous` otherwise (`_catalog_principal_key`, the same caller as the v2 rate limit, §3.5). Up to 1.10.2 a caller without a host account was keyed by its client address (`client:<address>`), so a phone that changed network lost its session and every phone behind one proxy shared one. The 256-bit session token is what binds a session; every phone of a `bearer` or `anonymous` install shares the principal.
- **Limit.** At most **4** unexpired sessions per `user:` principal and **32** for `bearer` and for `anonymous` (4 for every principal before). The count and the insert are one step under a per-principal lock, so concurrent creates cannot pass the limit. A create over it answers **409 `bootstrap_unavailable`** ("Too many active bootstrap sessions"), as before.
- **After the upgrade.** A session a `bearer` or `anonymous` caller created before it is stored under its old address principal, so its next page answers **410 `bootstrap_required`** once; create a new session. Its release answers 200 `{released: false}`. Sessions of signed-in users keep their principal and continue.
- **Creates wait a bounded time.** A create waits at most 8 s for another create of the same principal (`BOOTSTRAP_PRINCIPAL_LOCK_TIMEOUT`), then answers the existing retryable **409 `bootstrap_unavailable`** ("Another bootstrap session of this client is being created, retry shortly"). An `analysis` create also waits at most 3 s for a running analysis projection (which holds the analysis state until it commits), then answers the same 409 ("a projection is running, retry shortly") instead of waiting out the projection; when it gets the state it pins the generation the projection published, never one being pruned. A `catalog` create still waits for a running catalogue publication as before, without that bound. Retry a 409 `bootstrap_unavailable` after a short delay.
- **`GET /api/catalog/changes`** resolves its source from the `server_id` and the cursor's (or the query's) `catalog_instance_id` together, so a `server_id` that is a proven v2 alias of that catalogue's server is accepted with a valid cursor. Up to 1.10.2 it resolved by `server_id` alone, and a client still sending the alias got 410 `bootstrap_required` on every call. A `server_id` that names no server is still 410; one of another catalogue is still 400 `invalid_cursor`.

---

## 3. Profile endpoints

### 3.1 Waveform profile object (`serialize_profile`, `catalog_enrichment.py:428-457`)

| Field | Type | Meaning |
|---|---|---|
| `track_id` | string | provider track id |
| `source` | `"waveform"` | constant |
| `sample_rate`, `duration_ms` | int | |
| `ref_lufs` | number or null | analyzer v1 reference loudness at the stored `REAL` (float4) precision, emitted as a decimal that round-trips the float4 value; equal to PostgreSQL's text form for the LUFS range (`catalog_enrichment.float4`). Every path emits the same value since P1-1; events recorded by 1.2.5 still in the journal carry the analyzer's float64, which can differ in low digits. A non-finite value is `null`. |
| `start_ramp`, `end_ramp` | base64 string | MixRamp blobs |
| `analyzer_ver` | int | `1` in 1.2.5 |
| `analyzed_at` | ISO string without a zone (§1.6) | |
| `media_signature` | string or null | **equal to `media_revision`**. The internal signature is never published. |
| `media_revision` | `"sha256:<64 hex>"` or null | `opaque_revision(signature)` = `"sha256:" + sha256_hex(utf8(signature))` (`edge_profiles.py:49-52`) |
| `edge_profile` | object, optional | present **only** when the stored edge's `track_id` equals this `track_id` **and** its `media_revision` equals this row's `media_revision` (`catalog_enrichment.py:454-456`). The edge is joined on an exactly equal internal media signature, newest first (`edge_profile_store.py:39-47`). |

### 3.2 `GET /api/profiles` (direct fetch; `__init__.py:2507-2551`)

| Parameter | Rule |
|---|---|
| `catalog_instance_id` | optional when exactly one source exists; otherwise required. If it is missing, ambiguous or unknown: **409** `source_required` (2510-2514). |
| `ids` | comma-separated track ids. Each is trimmed; empty entries are dropped; duplicates are removed in first-seen order; the result is **truncated to the first 500** (`parse_ids`, 1380-1390). Ids past 500 are **silently ignored** and do not appear in `missing`. |

Response 200: `{schema_version:1, analyzer_version:1, catalog_instance_id, profiles:[profile…], missing:[id…], failed:[{track_id, reason}…]}`.
- `profiles`: published rows (`published_source_profiles`), with an edge when one matches (§3.1).
- `failed`: the latest attempt is `failed` or `skipped_no_file`, with `last_error` as the reason, or serialization failed.
  - A reason written by 1.2.5 is one of its failure categories: `download_unavailable`, `media_unavailable`, `silent_audio`, `unsupported_media`, `resource_limit`, `analysis_timeout`, `analysis_error`, `queue_unavailable`. It is `failed` when none is stored; rows carried over from pre-0.8 installs can still hold older free text.
  - From 1.3.0 (P3-8, LUM-018) the server records two finer categories, `media_error` (the decoder rejected the data) and `analysis_crash` (the analysis worker died). It reports them as `unsupported_media` and `analysis_error`, so no new reason reaches clients (§8.5).
  - The per-file time limit is the server setting `analysis_time_limit_seconds` (default 900 s, the fixed deadline of 1.2.5). An analysis still running at the limit stops, and a hung one is killed 30 s later. Both are reported as `analysis_timeout`, as before.
- `missing`: everything else, including pending work.

Headers: from 1.3.0 the 200 response has private cache headers (§1.5); in 1.2.5 it has none. It is gzipped under K1 when large enough (§1.5).

This is the K6 miss fetch (§3.7, C-10). Each profile in `profiles` carries the **full current edge** of its published row, whether or not the client uses K6; the route has no opt-in. A client fetching misses sends at most 500 ids per request, comma-joined (`,` may be sent unescaped), and keeps the request line within the host's limit (below).

**Request line.** The stock AudioMuse host runs gunicorn with its default `--limit-request-line` of **4,094 bytes** (method, path, query and protocol; AudioMuse-AI 8aa1639c `deployment/supervisord.conf` does not change it); a longer line gets a host 400 before the plugin runs (measured: 350 ids of 10 characters, a 3,960-byte line, answer 200; 500 of them, 5,610 bytes, answer 400). With 22-character Navidrome ids that is about 150 ids per request, so the 500-id server cap does not bind: batch by both. A fixed count is not enough for arbitrary ids: budget the request line in bytes, as Auralscape's `batchIdsForUrl` (`src/services/syncReconcile.ts`, a 3,500-byte budget) already does. The hand-off's 100 ids fit only when ids are short ASCII, about 32 characters or fewer.

This route is read-only: it never schedules analysis. Use `POST /api/analyze` (below) for that.

**New in 1.7.0 (SF.3):** `edge_schema=3` serves every `edge_profile` in schema v3 (§4.5); `edge_schema=2` or none is today's v2; any other value is 400 `invalid_edge_schema`. The same parameter applies to §3.3 and §3.4, and `edge_schema: 3` in a v2 session's create body to its pages and catch-up (§3.5).

**Unreleased (for 1.12.0; gate `capabilities.profile_stream.omit_edges`):** `include_edges=0` or `false` (case-insensitive) omits `edge_profile` (and `edge_profile_ref`) without querying `edge_profiles`; absent, empty, `1` or `true` keeps the default (edges included); any other value is 400 `invalid_include_edges`. The same parameter applies to §3.3 and §3.4, and `include_edges: false` in a v2 session's create body applies to its capture, snapshot pages and catch-up (§3.5). When `include_edges=0`/`false` is requested, it takes precedence over `edge_refs` and `edge_schema`.

**New in 1.3.0 (unreleased):** with `edge_status=1` (or `true`) the body adds `edge_status: {track_id: {status, retry_at?}}` for every requested id that has a published waveform row. `status` is `ready` (an edge for the current media is served), `pending` (queued or running), `failed` (with `retry_at`, UTC `Z`: when a request can queue it again), `unsupported` (the analyzer can never measure this media, for example more than two channels; terminal until the media changes, never re-request it) or `absent`. Without the parameter the response is unchanged. Advertised by `capabilities.edge_profiles.edge_status`.

**From 1.11.0:** a job whose analysis failed five times for the current media under the current analyzer (`EDGE_FAILURE_CAP`) is no longer retried until the media or the analyzer changes, and reports `failed` **without** `retry_at`. A failed download (`edge-download-unavailable`) does not count toward the five: it reports `failed` with a `retry_at` six hours on, as any other uncapped failure.

### 3.3 `GET /api/profiles/bootstrap` (legacy keyset bootstrap; `__init__.py:2554-2574`, `catalog_enrichment.py:539-580`)

| Parameter | Rule |
|---|---|
| `catalog_instance_id` | **required**. Missing: 400 `invalid_profile_bootstrap`. Unknown or ambiguous: 400. |
| `page_token` | omitted on the first page; afterwards the `next_page_token` from the previous page |
| `limit` | default 250, clamped to **1–500**. Not an integer: 400. |
| `edge_schema` | **From 1.7.0 (SF.3), optional.** `3` serves edges in schema v3 (§4.5); `2` or none, v2. Send the same value on every page. |
| `include_edges` | **Unreleased (for 1.12.0), optional.** `0` or `false` (case-insensitive) omits `edge_profile` without querying `edge_profiles`; `1`, `true`, empty or absent keeps the default. Any other value is 400 `invalid_include_edges`. Gate: `capabilities.profile_stream.omit_edges`. |

Response 200: `{schema_version:1, catalog_instance_id, profiles:[…], cursor, next_page_token|null, has_more}`.
- The first page pins the profile stream head. `cursor` is `opaque_cursor(source, epoch, pinned_head)` and is the same on every page.
- Pages walk the **live** published table in `track_id` order. This is not a snapshot: rows published during paging may or may not appear. Replaying `/profiles/changes` from `cursor` after the last page makes the result consistent.
- **410** `bootstrap_required`: the token's source or epoch no longer matches (551-553). **400**: malformed token.

### 3.4 `GET /api/profiles/changes` (profile journal; `__init__.py:2577-2597`, `catalog_enrichment.py:583-632`)

| Parameter | Rule |
|---|---|
| `cursor` | **required**. Missing: 400 `cursor_required`. Opaque: base64url (no padding) of canonical JSON `{"catalog_instance_id","epoch","seq"}` (`catalog.py:2118-2136`). Clients must not build or edit cursors. |
| `catalog_instance_id` | optional. If given, it must match the cursor's source, otherwise 400 `invalid_cursor`. |
| `limit` | default 250, clamped to **1–1000** (609). Not an integer: 400. |
| `edge_refs` | **From 1.3.0 (K6, P3-2), optional.** `1` or `true` (case-insensitive) opts in to edge references (§3.7). Any other value, or none, is the default: every edge in full. Gate: `capabilities.profile_stream.edge_refs`. |
| `edge_schema` | **From 1.7.0 (SF.3), optional.** `3` serves edges, and the digests in edge references, in schema v3 (§4.5); `2` or none, v2. Gate: `capabilities.edge_profiles.schema_versions`. |
| `include_edges` | **Unreleased (for 1.12.0), optional.** `0` or `false` (case-insensitive) omits `edge_profile` and `edge_profile_ref` (including stripping legacy embedded edges) without querying `edge_profiles`, preserving dense sequence numbers; `1`, `true`, empty or absent keeps the default. Any other value is 400 `invalid_include_edges`. Gate: `capabilities.profile_stream.omit_edges`. |

Response 200: `{schema_version:1, catalog_instance_id, changes:[{seq, track_id, operation, payload, created_at}…], cursor, head_cursor, has_more}`.
- `operation` is `"upsert"` (with `payload` = the profile object from §3.1, frozen when the event was recorded) or `"delete"` (with `payload: null`) (`catalog_enrichment.py:465-481`).
- `cursor` = the last returned seq (or the input seq if nothing was returned); `has_more = next_seq < head_seq`.

Status codes:

| Status | Code | When |
|---|---|---|
| 410 | `bootstrap_required` | the cursor epoch ≠ the current epoch, **or** `cursor.seq < floor_seq` (the journal was compacted past it) (591-593), **or** (from P1-7) the page is not dense: with `cursor.seq < head_seq` the returned seqs are not exactly `cursor.seq+1 … cursor.seq+min(limit, head_seq − cursor.seq)` (an event is missing) |
| 400 | `invalid_cursor` | malformed cursor; the cursor belongs to another source; **the cursor is ahead of head** (594-596; unchanged by P1-7) |

From P1-7 (unreleased, ships in 1.3.0): the reader takes the stream state (epoch, head, floor) and the page of events in **one statement** (`catalog.read_change_page`: a CTE over `profile_stream_state` laterally joined with `profile_changes`), so both come from one snapshot. Before, the state and the events were two statements, and a compaction committing between them could return a page that silently started after a deleted event (LUM-001 gap F5). The page is then checked for density as above; a violation is the same 410 `bootstrap_required` the floor and epoch checks return. The response shape is unchanged. The catalogue (`GET /api/catalog/changes`), analysis (`GET /api/catalog/analysis/changes`) and relationship (`GET /api/catalog/relationships/changes`) change readers had the same two-statement pattern and use the same single-snapshot read and density check, with the same 410 `bootstrap_required` and 400 `invalid_cursor` (cursor ahead of head) codes; their `head_cursor`, `has_more` and, for the catalogue, `remaining_events`, `snapshot_generation`, `snapshot_entity_counts`, `snapshot_estimated_bytes` and `fingerprint_schema_version` now come from that same snapshot.

Retention: each publication compacts the journal to its last **50,000** events (`PROFILE_CHANGE_RETENTION_EVENTS`, `catalog_enrichment.py:50, 497`). The maintenance path uses `max(1000, 2 × profile_count)` (`catalog_enrichment.py:158-210`, line 193; `catalog.py:50-55`). A client more than about 50k events behind gets a 410 and must bootstrap again.

From P1-2 (unreleased, ships in 1.3.0): one retention limit per source, `profile_stream_state.retention_limit` = max(50,000, 2 × library), where the library is the larger of the published profiles and the catalogue's tracks. It is refreshed when the catalogue publishes a new generation (from that generation's track count) and by maintenance (`compact_enrichment_storage`, run at plugin start); the limit never drops below 50,000; publication reads it and never counts. Each publication deletes only the expired range of the current epoch; other epochs are purged in maintenance or on catalogue epoch rotation. The floor does not advance past the `snapshot_seq` of an unexpired v2 session whose catch-up has not captured its head, but never keeps more than 4 × the retention limit. So a client is at least one full library of events (and at least 50k) behind before it gets a 410. The client-visible contract (410 `bootstrap_required` when `cursor.seq < floor_seq`) is unchanged.

Since P1-1, event payloads are stored exactly as `serialize_profile` returns them (`catalog_enrichment._profile_json`: sorted keys, compact separators, no NaN), the same serializer that direct reads, bootstraps and v2 snapshots use, so an event and a read of the same row are equal. Events recorded by 1.2.5 went through `catalog.canonical_json` (`catalog.py:295-319`), which NFC-normalises and trims strings and turns empty strings into `null` (for example an empty ramp); such events can stay in the journal until compacted.

From K6 (P3-2, 1.3.0): the journal stores an upsert's waveform payload plus a reference to its edge, and this route joins the edge back when it serves the event (§3.7). Without `edge_refs` the response is byte-identical to the pre-K6 server's for the same history while the referenced edge is still published; §3.7 gives the one difference, for an edge replaced or removed later.

### 3.5 v2 profile bootstrap (`profile_bootstrap.py`; routes at `__init__.py:2600-2633`)

All four routes are `POST` with a JSON body of at most 16 KiB. Every body carries this **envelope**, which is validated by `_require_request` (104-123):

```json
{"protocol_version": 2, "schema_version": 1, "transfer_contract": "source_scoped_v1",
 "catalog_instance_id": "<1–512 chars>"}
```

The integers must be JSON integers; `true` or `2.0` is rejected.

| Route | Extra body fields | Success (200) body |
|---|---|---|
| `POST /api/profiles/bootstrap/sessions` (create; 220-289) | `page_size`: int **1–500**, default 250. It is fixed for the whole session. **From 1.3.0 (P1-6), both optional:** `expiry_mode`: `"absolute"` (default) or `"sliding"` (K3); `client_request_id`: a UUID string, at most 64 characters, compared case-insensitively (K5). Any other value of either field is 400. `null` means absent. **From 1.3.0 (K6, P3-2), optional:** `edge_refs`: a JSON boolean, default `false`; `true` opts the session's catch-up in to edge references (§3.7). Any other value is 400; `null` means absent. **From 1.7.0 (SF.3), optional:** `edge_schema`: JSON integer `2` (default) or `3`; `3` serves the session's snapshot pages and catch-up in edge schema v3 (§4.5). Any other value is 400 `invalid_edge_schema`; `null` means absent. **Unreleased (for 1.12.0), optional:** `include_edges`: a JSON boolean, default `true`; `false` omits `edge_profile` and `edge_profile_ref` from capture, snapshot pages and catch-up without querying `edge_profiles` (part of create adoption identity, like `edge_refs`). Any other value is 400 `invalid_profile_bootstrap`; `null` means absent. | envelope + `session_token` (64 hex), `page_size`, `snapshot_count`, `total_profiles`, `catalog_epoch`, `profile_epoch`, `snapshot_seq`, `expires_at`, `snapshot_cursor`, `cursor` (= `snapshot_cursor`), `next_page_token` (always present, for ordinal 0). **From 1.3.0 (K6):** also `edge_refs: true`, only when the create sent `edge_refs: true`. **From 1.7.0:** also `edge_schema: 3`, only when the create sent it. **Unreleased (for 1.12.0):** also `include_edges: false`, only when the create sent `include_edges: false`. |
| `POST …/sessions/page` (292-312) | `session_token`, optional `page_token`; **`page_size` is forbidden** | envelope + `profiles:[…]`, metadata¹, `cursor` (= snapshot cursor), `next_page_token\|null`, `has_more` |
| `POST …/sessions/catchup` (315-382) | `session_token`, optional `page_token`; `page_size` forbidden | envelope + `changes:[{seq,track_id,operation,payload,created_at}…]`, metadata¹, `cursor` (last seq in this page), `head_cursor`, `next_page_token\|null`, `has_more` |
| `POST …/sessions/release` (385-397) | `session_token` | **only** `{protocol_version, schema_version, transfer_contract, released: true}`, with **no `catalog_instance_id`** (396-397). Clients must not apply full-envelope validation to the release response. |

¹ metadata = `catalog_epoch`, `profile_epoch`, `snapshot_cursor`, `snapshot_seq`, `total_profiles`, `expires_at` (213-217).

**Semantics:**
- **Create.**
  - 1.2.5: runs synchronously in the request, on its own connection, under the **global** session advisory lock `pg_advisory_lock(110094, 10)` (142), held for the whole capture, so a second create for *any* source waits up to 5 s and then gets 503.
  - **From 1.3.0 (P1-6, AUD-11)** it still runs synchronously on its own connection (`application_name` `lumae-profile-bootstrap`, TCP keepalives on), in three short steps:
    1. *Admission*, one transaction under `pg_advisory_xact_lock(110094, 10)` (held for a few statements, not the capture): the rate limit, K5 replacement, the slot check over **live** sessions only (below), and the insert of the session in state `capturing`. It commits before the capture, so the session holds its slot, and with the admission head as a lower bound of `snapshot_seq` it also holds the P1-2 journal floor while the capture runs.
    2. *Purge* of sessions that are not live, without the global lock: expired, identity-stale (source inactive or rebound, core server, catalogue epoch or profile epoch changed), replaced by K5, or still `capturing` 10 minutes after admission (an abandoned capture). Their snapshot and catch-up rows go with them. Each create purges at most 2 such sessions (oldest expiry first), and a failed purge is logged and never fails the create; dead sessions hold no slot while they wait.
    3. *Capture* under a **per-source** lock `pg_advisory_lock(110094, hashtext(catalog_instance_id))`, unlocked explicitly afterwards. Creates for different sources capture concurrently. A second create for the same source waits for the first capture for **up to 5 s**, instead of failing at once, and then gets 503 with `Retry-After: 5`. The wait plus a capture (about 3 s at 94k profiles) fits a 10 s client request timeout, so a create does not finish after its client gave up. If the capture fails, its session is deleted.
  - A session is **live** when it is unexpired, not an abandoned capture, and its source is still `active` with the session's core server, catalogue epoch and profile epoch. Only live sessions count toward the 4-per-source and 32-global limits or hold the journal floor. The rest would answer 410 anyway.
  - Captures every published profile of the source in one REPEATABLE READ snapshot, **with each row's edge embedded at capture time** (250-275), and pins `snapshot_seq` = the profile head at capture.
  - From P1-5 (K2, unreleased, ships in 1.3.0): the capture stores each row's waveform payload plus an edge **reference** (column `edge_ref`), instead of a copy of the edge. The reference names the edge row `(media_revision, profile_digest)` that `edge_join()` picks. A snapshot stores a reference only when that edge's `media_revision` equals the row's own (the only case in which an edge is embedded), so snapshot references are always `{"profile_digest": …}` and the row's `media_revision` completes the key. The edge is resolved at page read (below). This is server-internal; the wire format does not change.
  - From P2-4 (unreleased): the snapshot rows and the first catch-up's rows are built in SQL (`INSERT … SELECT`, batches of 5,000 profiles or journal events) instead of one row at a time in the web worker's Python. The stored JSON, the pages and the byte caps are the same as before, and an equivalence test keeps the Python capture as its oracle. A 94k capture takes about 2 s and no longer holds the worker's GIL, so captures of different sources run in parallel. From P2-4b, a profile whose `ref_lufs` is not an ordinary level (NaN or infinite, at least 2^23 in magnitude, or non-zero below 1e-4; analyzed loudness is in practice never one of these, only a level within 1e-4 LUFS of 0 could be) is still serialized in Python, by `serialize_profile` itself. The page queries choose their rows before the edge lookup, so a fresh table without statistics can no longer make a page look up every remaining row's edge. Server-internal; no wire change. The snapshot batches share the capture's REPEATABLE READ snapshot. The first catch-up reads its interval in several statements rather than through one cursor. An event deleted meanwhile still answers 410 as a gap, never a silent one. The floor hold keeps every event of the interval while the session is live and the interval is within the hold's cap (4 × `retention_limit`). The hold stops covering the interval, and a compaction during the capture can delete events of it, when:
    - at least (cap − interval) more events are published during the capture;
    - the session stops being live (it expires, or its source's identity changes);
    - maintenance lowers `retention_limit`.
  - 1.2.5 deletes expired sessions first (229); 1.3.0 purges as in step 2.
  - **Idempotent create (K5, 1.3.0; gate `idempotent_create`).** When the body has a `client_request_id`, an unexpired session of the same source with the same id that has not served a page or catch-up yet (`pages_served = 0`) is **replaced**: it expires at once and is purged, and the new session takes its slot. This also applies while the earlier create is still capturing; that request then ends with 410. A session that has served a page is claimed and never replaced. Send one UUID per logical create and reuse it when retrying a create that timed out.
  - **Create adoption (K12, 1.3.4; gate `create_adoption`).** The capture runs inside the create and grows with the library, so a create can outlive its client's request timeout; it still finishes and leaves a `ready` session nobody holds a token for. From 1.3.4 a create carrying a `client_request_id` first looks for the live, never-paged session of the same source with that id. If it is `ready`, the retry **adopts** it: the session's token is replaced by the retry's, nothing is captured, and the answer is that session's create response (same `snapshot_count`, `snapshot_seq`, cursors, epochs, `expires_at` and the ordinal-0 `next_page_token`). If it is still `capturing`, the retry waits for the source's capture like a same-source create (up to 5 s) and then adopts it; past the wait it answers 503 with `Retry-After`, and the client keeps the id to adopt the finished capture later. Adoption needs the same `page_size`, `expiry_mode` and `edge_refs` as the session, and the source's identity and epochs it captured; otherwise the K5 replacement above applies. Adoption is not a new create: it counts against neither the rate limit nor the slots. The token of the adopted create's own response is no longer valid (410).
  - **Rate limit (K4, 1.3.0).** At most **6 admitted creates per 10 minutes per (source, caller)**. The caller is the host account (`g.auth_user`), else `bearer` for the installation token, else `anonymous` (all anonymous clients share one budget). A create over the limit is 429 `bootstrap_session_limit` with `Retry-After` = the seconds until the oldest counted create leaves the window (capped at 300). Refused creates are not counted.
- **Session lifetime.**
  - 1.2.5: fixed at **60 minutes from creation** (`now() + interval '60 minutes'`, 245). Pages do **not** extend it. (`SESSION_MINUTES` at line 26 is not used.)
  - 1.3.0: one constant, `SESSION_MINUTES = 60`, for both modes. **Absolute** (the default): unchanged, 60 minutes from creation. **Sliding** (K3, `expiry_mode: "sliding"`, gate `sliding_expiry`): every successful page or catch-up sets `expires_at = LEAST(now() + 60 minutes, created_at + 24 hours)` (never earlier than it already was), and that response's `expires_at` shows the new value. A sliding session therefore lives while the client keeps paging at least once an hour, and at most 24 hours in total. Clients must accept a changing `expires_at` in sliding mode.
- **Tokens.**
  - `session_token` is a bearer secret; the server stores only its SHA-256.
  - A `page_token` is `base64url(json{s,p,o,z}).hex_hmac_sha256`, at most 2,300 characters (77-101). It is bound to the session, the phase (`snapshot`/`catchup`), the ordinal and the page size.
  - The first page of either phase may omit `page_token` (ordinal 0).
- **Page.**
  - Reads the frozen snapshot in ordinal order.
  - The ordinal must be ≤ `snapshot_count` and a multiple of `page_size`, otherwise 400 (298-299).
  - Profiles are the frozen JSON, including an edge that may have been replaced since.
  - From P1-5 (K2): the page joins each row's reference to `edge_profiles` on `(catalog_instance_id, track_id, media_revision, profile_digest)`. While that edge is still published, the row is **byte-identical** to the pre-K2 frozen JSON with the edge embedded. **If the edge was replaced or withdrawn after capture, the row arrives without `edge_profile`**; the catch-up interval (or `/profiles/changes` after `head_cursor`) contains the replacing event. Clients already treat an upsert without an edge as "no edge". Sessions captured before the upgrade (NULL `edge_ref`) keep paging their frozen JSON unchanged.
  - From P2-3 (unreleased, ships in 1.3.0): when a catalogue publication withdraws a profile (new media or a removed track), its edge payload is deleted in a short transaction right after the publication commits, not inside it: a sweep of the edges that no published profile of the same signature reaches. Until that sweep runs (if it fails: until the next publication or the next maintenance run, `compact_enrichment_storage`), a snapshot or catch-up page can still embed the withdrawn track's own old-revision edge in its older rows, as the pre-K2 frozen JSON did; the withdrawal's delete event follows in the journal either way. Direct fetches and the legacy bootstrap read edges through the published profile, so they never return it. The wire format is unchanged.
- **Catch-up.**
  - The first call (ordinal 0) materialises the journal from `snapshot_seq` to the **current** head into the session. It returns 410 if `snapshot_seq < floor_seq` or if a seq gap is found (324-360).
  - Later calls page that frozen set.
  - From P1-5 (K2): an upsert event is stored as its waveform payload plus an edge reference and resolved at page read like the snapshot. The reference also carries `media_revision`, but only when the journalled edge names a different revision than the event payload. So an event whose edge was replaced after it was journalled arrives without `edge_profile`; the later event that replaced it (in the interval or after `head_cursor`) carries the current edge. Delete events are unchanged.
  - From K6 (P3-2): the journal itself already stores the waveform payload and the reference, and the capture copies both (events journalled before K6 are still split as above). Pages are unchanged for a session created without `edge_refs`. A session created with `edge_refs: true` gets a ref-eligible upsert as `edge_profile_ref` instead of `edge_profile` (§3.7); snapshot pages of that session still carry full edges.
  - The final `cursor` equals `head_cursor`. Continue incremental sync with legacy `/profiles/changes` from it.
- **Session validity (every page and catch-up; in 1.2.5 also release; `_session`, 181-201).** The token must exist, the body's `catalog_instance_id` must match, the session must not be expired and must be schema 1, and the source must still be `active` with an unchanged core server id, catalog epoch and profile epoch. Otherwise the answer is **410**.
- **Release.** 1.2.5 validates the session like a page first, so releasing an expired or stale session returns 410 and **leaves the row**, which keeps its slot until it expires (AUD-11). **From 1.3.0 (P1-6)** release deletes the session matching the token hash **and** `catalog_instance_id`, whether it is live, expired or identity-stale, and always answers 200 `released: true` for a valid request: also for an unknown or already-released token, and for another source's token (which deletes nothing). Release is the way to free a slot at once; always release a session you no longer page.

**Status codes** (the `error` code equals the `message`):

| Status | Code | Cause |
|---|---|---|
| 400 | `invalid_profile_bootstrap` | bad envelope; `page_size` outside 1–500 or not an int; `page_size` on page/catchup/release; malformed, forged, wrong-phase or misaligned `page_token`; `session_token` not 64 lowercase hex; body > 16 KiB (from 1.3.0 also a chunked body), not JSON or not an object; from 1.3.0 an invalid `expiry_mode` or `client_request_id` on create |
| 410 | `bootstrap_required` | **create:** the source is unknown, inactive or has no core server id (`_state` 176-177, called at 236). The 429 slot check (233-235) runs first, so a host whose slots are full answers 429 even for an unknown source. From 1.3.0 also: the source's identity changed between admission and capture, or a retried create (K5) replaced this one. From 1.3.4 a retry that adopts (K12) does not end the earlier create with 410; that create answers normally, but its token no longer pages. **Page/catchup/release:** unknown token (page/catchup), expired session, source inactive or rebound, epoch changed, catch-up floor passed or gap. **Release** in 1.2.5 of an existing but expired or stale session also returns 410, and the row is **not** deleted: it keeps its slot until it expires (393). From 1.3.0 release never returns 410 (see Release above). |
| 413 | `bootstrap_snapshot_limit` | create: > **200,000** rows or > **128 MiB** of compact JSON (edges included). The first catch-up: > **50,000** events or > 128 MiB (270-271, 352-353). Nothing is kept, so a retry fails the same way. Fall back to legacy bootstrap. **From P1-5 (1.3.0):** both byte caps count waveform JSON only (edges excluded), so a 94k library with edges fits (about 45 MB of waveform JSON). The first catch-up admits `4 × max(50,000, retention_limit)` events, which is the P1-2 floor-hold cap, and `max(128 MiB, 1 KiB × that event limit)` bytes. A session the floor hold kept readable is therefore never refused. |
| 429 | `bootstrap_session_limit` | ≥ **4** unexpired sessions for the source or ≥ **32** globally (233-235). There is **no `Retry-After`** in 1.2.5. **From 1.3.0 (K4):** only live sessions count (identity-stale and abandoned ones never do), and the same code also answers a create over the rate limit (6 per 10 minutes per source and caller). Every 429 carries `Retry-After`: for a full source or host, the seconds until the earliest counted session expires (an abandoned capture counts until 10 minutes after admission); for the rate limit, until the oldest counted create leaves the window. Always a whole number from 1 to 300. |
| 503 | `bootstrap_unavailable` | `config.DATABASE_URL` is unset (2601-2602); any database error, statement timeout (20 s), lock timeout (5 s; a second concurrent create waits up to 5 s for the global lock), or any other unexpected exception (156-157, 2612-2613). Nothing is logged. There is no `Retry-After`. **From 1.3.0 (K4, P1-6):** every 503 carries `Retry-After: 5`. The admission lock is held only briefly, and a create waits up to 5 s for another capture of the same source before a 503. Connection failures (including a malformed `DATABASE_URL`) and timeouts are logged as a warning with only the error class; any other exception is logged with its class and traceback (never the session token or the DSN) and is still 503. |

> Note: the v2 routes never return **404** or **409**. A 404 means the route does not exist (the plugin predates v2): treat v2 as unsupported. 409 is not used by v2.

Release is idempotent for tokens the server does not know: it returns 200 `released:true` for an unknown or already-released token. From 1.3.0 it also deletes expired and stale sessions and never returns 410 (see Release above).

### 3.6 Analysis requests

- **`POST /api/analyze`** (`__init__.py:2721-2758`). Body: `{catalog_instance_id?, ids:[…]}`. The ids are parsed like §3.2, then capped at **12** (`MAX_INTERACTIVE_PROFILE_IDS`). Up to 1.8.0 the work was enqueued at high priority in chunks of 3; from 1.9.0 (runner plan R6) it is recorded on demand, the runners are woken, and they serve it first in their next pass, between the files of a library pass.
  - 202: `{accepted, already_ready, already_pending, deferred}`.
  - **`deferred` is new in 1.3.0 (unreleased).** AudioMuse refuses a new plugin task from the web process while any plugin task or AudioMuse main job runs (`ERR_TASK_IN_PROGRESS`). Such ids are no longer released with an error: they stay pending on demand and the next worker task serves them (a running background batch before its next track, the next reconcile tick first thing, or AudioMuse's per-song hook during its own analysis). Treat `deferred` like `accepted`; do not retry them. Any other queue error still fails the request. **From 1.9.0** nothing is queued or refused: `deferred` is always `[]`, kept for older clients.
  - 409 `source_required`; 503 `maintenance_paused`.
  - **From 1.11.0:** a JSON body that is not an object, or `ids` that is not a list of strings, is **400 `invalid_analyze_request`** (`ids` as a string was split into characters before, and other shapes were a 500). A body that is not JSON, or an empty one (`[]`, `null`, `0`, `""`, `false`), still reads as `{}`: 202 with every list empty. A missing `ids` is `[]`.
  - **From 1.11.0:** a repeated request for a track already pending on demand keeps its attempt: an id in `already_pending` whose on-demand analysis a runner is doing is left to that analysis (before, the new request superseded it and the runner's result was dropped), and one that no live runner holds is marked waiting again under the same attempt.
- **`POST /api/profiles/edges/analyze`** (`__init__.py:2797-2807`). Body: `{catalog_instance_id?, ids:[string 1–512 chars], ≤100}`.
  - 202: `{available, accepted:[track_id…], already_ready:[track_id…], already_pending, unsupported, deferred}` (the last three new in 1.3.0, unreleased).
  - When edges are disabled, maintenance is paused, or `analyzable` is not `true`: 202 with `available:false` and every list empty. **From 1.3.0 the answering process no longer needs PyAV**: a fresh qualified worker report is enough.
  - **From 1.3.0 (unreleased):** this route is on-demand priority. A track already queued by a background batch is reported in `already_pending` and its job is promoted: it is queued again on the high queue with the same job token, and whichever task starts it first wins. `unsupported` tracks are never queued for the same media. A request the host refuses is saved (`deferred`, as for `/api/analyze`), not failed. **From 1.9.0** a new or promoted job is recorded on demand and the runners serve it first; nothing is queued or refused, and `deferred` is always `[]`. An on-demand waveform analysis also queues its edge on demand; from the next release (unreleased) it makes the edge in its own analysis call instead (below).
  - 400 `invalid_edge_request` for a bad body, or a missing, ambiguous or unknown source.
  - Only ids with a published waveform row and a non-null revision are considered. A row counts as "ready" when its current edge has schema 2 and the current method.
  - Jobs coalesce. They are claimed again when the revision changes, after 30 minutes stale pending/running, 2 s after an enqueue failure (from 1.9.0: after a background batch released it unstarted, the same `edge-enqueue-failed` marker), or 6 hours after any other terminal state (`edge_profile_store.py:50-83`).
  - **Up to 1.8.0, if enqueueing raised** (other than the host's busy refusal, from 1.3.0), the claimed jobs are marked failed with `edge-enqueue-failed` and the exception propagates (`__init__.py:2778-2781`). The analyze and backfill routes catch only `KeyError`/`ValueError`/`CatalogScanError` (`__init__.py:2806, 2825`), so the client got the **host's HTML 500**, not a JSON envelope. The jobs could be claimed again 2 s later. From 1.9.0 the routes queue nothing, so this path is gone.
- **`POST /api/profiles/edges/backfill`** (`__init__.py:2810-2826`). Body: `{catalog_instance_id?, after?: string ≤512, limit?: int 1–100}`. **From 1.3.0 (unreleased) this is a compatibility route:** with `capabilities.edge_profiles.server_backfill` the server walks the library itself and a client should stop calling it. It still works, at background priority: a refused enqueue is reported in `deferred` and the jobs are due again at once; a queued background batch yields after 60 s and releases its unstarted jobs the same way. **From 1.9.0** it creates no job: it makes the source's library pass due now (a finished pass starts again) and wakes the runners, and answers the page's ids in `already_pending`.
  - 202: the analyze body plus `next_after`.
  - Candidates are taken in track-ID order after `after`: tracks without an edge for their media and without a job attempted in the last 6 hours; `next_after` is the last candidate. From P3-7 (unreleased, ships in 1.3.0) they are published waveform rows, as for analyze. Before, they were analysis-attempt rows, so a page could name tracks without a published row (which analyze then skipped) and miss published ones whose attempt was on other media.

A successful waveform analysis also schedules an edge upgrade automatically (`_schedule_edge_upgrade`, `__init__.py:2785-2794`). From 1.3.0 it inherits the waveform attempt's priority. From 1.7.0 only an on-demand waveform does; a background one (the waveform backfill) leaves its edge to the server library pass below, as AudioMuse's per-song hook does. From the next release (unreleased) no edge task is queued per track: with edges on, the waveform backfill, on-demand work and AudioMuse's per-song hook make the waveform, the edge and its loudness in one analysis call on one download (each analysis decodes the file itself, so every payload is the one a separate call gives), publishing the waveform, then the edge, then the loudness record. A file the edge analyzer refuses gets its edge marked `unsupported` and its loudness from the standalone meter in the same call. The library pass below then covers only what that call did not: tracks analysed with edges off, a failed edge past its back-off, replaced media and the 6-hour re-sweep. Analysis downloads fetch the original file through the catalogue server's own stream (Navidrome `stream.view` with `format=raw`, Jellyfin `/Audio/{id}/stream?static=true`), falling back to AudioMuse's download.

**Server library pass (1.3.0, unreleased).** The reconcile watchdog walks each active source's published waveform rows by track ID (`edge_backfill_state`), after the waveform backfill and at the same low priority: about 30 s of work (at most 25 tracks) at a time, one track at a time, serving refused on-demand work between tracks. From 1.7.0 the pass starts no track after the watchdog tick's 45 s budget; from the next release (unreleased) it works until that deadline, reading 25 tracks at a time, instead of about 30 s, and finishes in the same turn when it reaches the end. The tick (every minute while work is due) skips while AudioMuse has a refused schedule to retry or a main job running, then comes 5–15 minutes later. **From 1.9.0 (runner plan)** there is no tick: the pass runs in Lumae's worker runner (in the web process with `heavy_work: server`) in 15-second slices; the worker runner steps aside while any AudioMuse job runs, and the per-track passes pause while AudioMuse analyses. A finished pass sweeps again after 6 hours (failed jobs past their back-off, new publications) and a catalogue refresh with changes starts one at once. Without a qualified worker the pass is parked (`waiting_runtime`) and resumes when one reports. Measured on the AudioMuse worker (20 cores): about 1.8 s of edge analysis per 4-minute 44.1 kHz stereo FLAC, plus the download.

### 3.7 Edge references (K6; 1.3.0, unreleased, P3-2)

A waveform-only republish (the analyzer changed the waveform fields, the media did not change) keeps the track's edge (P1-1), and its upsert must still carry that edge, because a client deletes its edge on an upsert without one (§6 rule 1). That is about 19 KB per event (LUM-005 would republish every profile). With K6 a client that opts in receives a reference to the edge instead and keeps its own copy.

**Gate and opt-in.** `capabilities.profile_stream.edge_refs: true` (§2). Opt in with `edge_refs=1` (or `true`) on `GET /api/profiles/changes` (§3.4), and with `edge_refs: true` in the v2 create body (§3.5), which the session keeps for its catch-up. `/profiles/changes` is the only legacy stream route that takes it. A server without K6 ignores both (§8 rule 3), so a client sends them only when the capability is advertised and must still accept full edges.

**What is ref-eligible.** Only an upsert journalled by a waveform-only republish whose edge was kept. The server records this with the event (the journal's `edge_ref` has `"kept": true`, `catalog_enrichment.journal_edge_ref`). Everything else is served as without the opt-in:
- an **edge publication** (`publish_edge_profile`) always carries the full edge, in both modes;
- an upsert without an edge (first publication, new media, rekey), and `delete` events, are unchanged;
- **snapshot pages** (v2 `…/sessions/page`) and the legacy `/profiles/bootstrap` always carry full edges: they are the device's baseline, and a device starting from nothing holds no edge a reference could match;
- `GET /api/profiles` (§3.2) always carries full edges;
- events journalled before the upgrade (by 1.2.5, or by 1.3.0 before K6) are served exactly as stored, with their embedded edge.

**Wire shape with the opt-in.** A ref-eligible upsert's `payload` has no `edge_profile` and one new key:

```json
{"seq": 812, "track_id": "tr-0000042", "operation": "upsert", "created_at": "2026-09-25T10:00:00.123456Z",
 "payload": {"track_id": "tr-0000042", "source": "waveform", "sample_rate": 44100, "duration_ms": 240000,
             "ref_lufs": -13.5, "start_ramp": "…", "end_ramp": "…", "analyzer_ver": 1,
             "analyzed_at": "2026-09-25T10:00:00.123456",
             "media_signature": "sha256:<64 hex>", "media_revision": "sha256:<64 hex>",
             "edge_profile_ref": {"media_revision": "sha256:<64 hex>", "profile_digest": "<64 hex>"}}}
```

- `edge_profile_ref.media_revision` always equals the payload's `media_revision`; `profile_digest` is the §4.2 digest of the edge.
- `edge_profile` and `edge_profile_ref` never appear together.
- The reference names the edge that was current when the event was recorded. It is served as recorded, also when that edge was replaced or removed since; a later event in the stream then carries the replacement (an edge publication) or the removal (a new-media upsert without an edge, or a `delete`).
- A ref-eligible event is about 0.8 KB of JSON instead of about 20 KB. Measured on the wire (gzip): 124 B per event in `/changes` pages of 100 (and in v2 catch-up pages); in the end-to-end gate's full waveform-only republish of 94,000 tracks, 150 B per track (14 MB) including headers and 50 miss fetches, against 8,329 B per track (783 MB) for a device without K6 (`scripts/e2e`, `lum005_k6`).

**Without the opt-in (every client that does not send it).** The server expands each reference to the full edge, so the response is **byte-identical** to the pre-K6 server's for the same history while the referenced edge is still published (pinned by golden responses generated from the pre-K6 code, `tests/plugins/fixtures/k6_old_client_golden.json`). Old clients see no change, with one difference for an edge that was replaced or removed **after** the event:
- `/profiles/changes`: the event carries the edge of that digest (for the event's track and `media_revision`); if that edge is gone, the edge **currently** published for the same `media_revision`; if there is none, no `edge_profile`. Before K6 the server replayed the historical edge instead. Either way the event that replaced or removed the edge follows in the stream (every path that replaces or removes an edge row journals an event for the track after the ones that referenced it), so a client that applies the stream in order ends with the same edge.
- v2 catch-up: unchanged from K2 (§3.5): the edge of that digest, or no `edge_profile`.

**Client rule (C-10).**
1. When `capabilities.profile_stream.edge_refs` is true, send `edge_refs=1` on every `/profiles/changes` request and `edge_refs: true` on v2 create. Otherwise keep today's rule (§6 rule 1).
2. For an upsert with `edge_profile_ref`, apply the waveform fields as usual. If the local edge of the track (published or opportunistic) has the same `media_revision` **and** `profile_digest` as the reference, **keep it**. Otherwise drop the local edge and queue the track for a miss fetch. A later event for the track replaces its queued fetch.
3. Fetch misses through `GET /api/profiles?catalog_instance_id=…&ids=…` (§3.2) in batches of **at most 500 ids** (the server ignores ids past the 500th and does not list them in `missing`) and within the host's request-line limit (§3.2). Verify each returned edge (§4.2 digest, §6 rule 5) and store it only when its `media_revision` equals the event's (the queued) `media_revision`. Its digest can differ from the reference's when the edge was replaced after the event; that edge is still valid for the revision, and the replacing event follows. A profile without an edge, or listed in `missing` or `failed`, leaves no edge. Keep the queue durable with the page's write (the cursor may advance past the event) and retry a failed fetch later; until it succeeds the track has no edge, as after any upsert without one.

**Server side (informational).** The journal row stores the waveform payload plus `edge_ref` (`{"profile_digest", "kept"?}`) instead of a copy of the edge; publication therefore no longer copies about 16 KB per event, and the journal no longer holds edges (an edge row is shared by every event that references it). Rows journalled before the upgrade kept their embedded edge, and every reader serves both forms. **From 1.6.1** the migration rewrites such a row to this form (`externalize_journal_edges`, never `kept`) when the edge it embeds is still stored for its track and `media_revision`: every page serves it byte-identically when that happens, and from then on a replacement or removal of that edge reaches it as it reaches any reference (above). A row whose edge is already gone keeps its frozen copy. On a restored 36k-track production backup it rewrote 4,105 of 6,029 such rows (the other 1,924 edges had been replaced), and all 71,429 events read the same before and after in both modes. The migration adds `profile_changes.edge_ref` (nullable) and `profile_bootstrap_sessions.edge_refs` (`false` by default).

### 3.8 `POST /api/catalog/analysis/vectors` (analysis vectors; `analysis_vectors_api`, `catalog_analysis.vector_batch`)

Body (JSON, at most 64,000 bytes): `catalog_instance_id` (required), `analysis_ids` (required, a list of at most 250 ids; duplicates are dropped), `family` (`"musicnn"`, the default, or `"clap"`), `generation` (optional analysis projection generation, default the current one). **From 1.3.0 (unreleased, F9, Phase C), optional:** `strict_generation`: JSON `true` opts in to the 410 below; any other value is the default.

Response: `application/vnd.lumae.f32le-v1`, private no-store headers (§1.5), never gzipped. The body is a `uint32` little-endian header length, the header as canonical JSON (sorted keys, UTF-8), then the concatenated little-endian `float32` vectors. Header: `format: "lumae-f32le-v1"`, `family`, `generation`, `vectors: [{analysis_id, offset, byte_length, dimensions, checksum}]` (ordered by `analysis_id`; `offset` is into the data after the header; `checksum` is the stored `musicnn_fp`/`clap_fp`).

Errors: 400 `invalid_batch` for a missing `catalog_instance_id` or `analysis_ids`, more than 250 ids, an unknown family, a negative generation or a generation newer than the current one (unchanged in 1.3.0).

**Pruned generations (new in 1.3.0, unreleased, F9, Phase C).** A new analysis projection prunes older generations unless an unexpired v2 bootstrap lease pins them (`catalog.prune_snapshot_generations`). In 1.2.5 a request for a pruned generation (for example a client replaying `/api/catalog/analysis/changes` a day late) answered 200 with an empty `vectors` list. From 1.3.0:
- A generation older than current that has no rows left for the source is served from the **current** generation. The header then adds `requested_generation` (the generation asked for) and `generation` is the one served. Every vector keeps its `checksum`, so a client can tell whether the vector it holds for that id changed. `requested_generation` is present only when it differs from `generation`.
- A generation still pinned by a lease (it has rows) is served exactly, as before: a first full sync is unchanged.
- With `strict_generation: true` a pruned generation is instead **410** `{error: "generation_expired", message, requested_generation, current_generation}`.
- The header always carries `missing: [{analysis_id, reason}]`, in request order, for each requested id without a served vector: `not_in_generation` (no row in the served generation) or `no_vector` (a row with no vector of this family). `missing` is `[]` when every id was served. A page is never silently empty.

**Client rule.** When `capabilities.analysis_vectors.generation_fallback` is true, compare `generation` with the generation you asked for: vectors served from a newer generation are current and can be stored for it; re-check `missing` ids against the analysis stream rather than retrying them. Without the capability (1.2.5), treat an empty page for an older generation as possibly pruned and refetch at the current generation.

### 3.8a `POST /api/catalog/analysis/chromaprints` (Chromaprints; `analysis_chromaprints_api`, `catalog_analysis.chromaprint_batch`; 1.11.0)

AudioMuse makes a Chromaprint of every file it analyses (`tasks/chromaprint.py`: `fpcalc -raw`, the first 120 s, about 8 items a second) and keeps it in its own `chromaprint` table. This route hands those prints to a client that passes them on. Lumae sends them to Lumae Explore with an album's bundle (Explore plan, BK.2) and stores none. The plugin itself still reads the table only for its dedup evidence (`catalog_analysis._apply_progressive_evidence`).

**Gate.** `capabilities.analysis_chromaprints` with `version: 1` and `available: true`. A plugin without the key answers 404.

Body (JSON, at most 64,000 bytes): `catalog_instance_id` (required), `provider_track_ids` (required, a list of at most `max_ids` = 100 ids; duplicates are dropped).

Response (JSON, private no-store headers, §1.5):

```json
{"catalog_instance_id": "…", "encoding": "u32le-base64",
 "items": [{"provider_track_id": "…", "chromaprint": "<base64>"}]}
```

- `chromaprint` is the print's raw items as little-endian `uint32`, base64 (standard alphabet, padded). The host stores them zlib-compressed in its own byte order; the plugin inflates them, within a bound, and fixes the order.
- Only tracks with a print are listed, in request order. A track analysed before the host collected prints, one whose stored print doesn't inflate, and an unknown id are all simply absent.
- A print longer than `max_items` = 4,096 items is cut to its start, which is a print of the same audio.
- Prints are read by the catalogue's own core server id and provider track id, so the same id on another server is never served.
- On the v2 adapter (no table) `items` is always `[]` and `available` is false.

Errors: 400 `invalid_batch` for a missing `catalog_instance_id` or `provider_track_ids`, more than 100 ids, or an unknown catalogue.

### 3.9 Loudness stream (K13; 1.8.0, unreleased; Lumae LN.3)

Whole-track and album loudness, measured the industry's way, so clients can level songs (Auralscape's volume-normalization plan, `docs/volume-normalization-handoff-2026-10-13.md` N1–N4 and decision D11). It travels in its own stream, beside the catalogue and the profiles, never inside them:
- **Not in catalogue entities.** A loudness change never moves the catalogue cursor, so it never builds a new catalogue generation on a client (on Lumae Radio a new generation stales every station's preparation).
- **Not in profile rows or edge payloads.** `ref_lufs`, the MixRamp ramps and `analyzer_ver` keep their v1 meaning, and `analyzer_ver` stays 1. An edge payload never gains a key: `publish_edge_profile` refuses a changed digest (§4.2) and edge qualification (`edge_profiles.compare_to_reference`) fails on any extra key.
- **No histograms.** The plugin pools albums itself and publishes their result.

**Gate.** A client reads the stream only when `sync_contract.streams.loudness` is present (`{schema_version: 1}`). `capabilities.loudness` describes it: `{version: 1, methods: ["bs1770-4-48k", "bs1770-4-native"], album: true}`: `version` is the measurement version the plugin publishes, `methods` the methods its records may name, and `album: true` says the stream carries album records. A client that doesn't know the stream never reads it, so the plugin release and the clients can ship in either order.

**Scope and identity.** Every route is scoped by `catalog_instance_id`, as the profile routes are. Track ids are the provider's (`provider_track_ids_v1`); `album_id` is the catalogue's (`catalog.py` album grouping). Any provider-identity rekey (v1 or v2, §2.2) rekeys the loudness tables, recomputes each album's `track_set_hash` over the new ids without measuring again, and **rotates the stream's epoch**, so a client gets a 410 and bootstraps again under the new ids.

#### Items

**Track:**

```json
{"kind": "track", "track_id": "…", "media_revision": "sha256:<64 hex>", "version": 1,
 "method": "bs1770-4-48k", "integrated_lufs": -11.42, "true_peak_dbtp": -0.31, "sample_peak_dbfs": -0.42,
 "lra_lu": 8.4, "max_short_term_lufs": -7.9, "max_momentary_lufs": -6.2, "channels": 2, "sample_rate": 44100}
```

| Field | Meaning |
|---|---|
| `media_revision` | the file it was measured on, in the profile rows' form: `opaque_revision(signature)` = `"sha256:" + sha256_hex(utf8(signature))` (§3.1, §4.3). A client compares it with the revision it derives for the current media (Auralscape `catalogMediaRevision(media_fp)`, Lumae Radio `catalogMediaRevision`) and **skips a record that doesn't match**. A record for older media stays published until the new measurement replaces it. |
| `version` | the measurement version, `1`. A later change to the measurement bumps it, and the plugin measures every track again in its backfill; a record of an older `version` stays published until its new measurement replaces it. **A client skips an item whose `version` it doesn't know, without deleting what it holds for that id.** |
| `method` | `bs1770-4-48k`: measured on a 48 kHz series: in the edge pass, from its canonical 48 kHz K-weighted series (any source of one or two channels), or on the standalone path from any source above 48 kHz, converted to 48 kHz first, so ultrasonic content doesn't count (DSD's shaped noise above 20 kHz read 4.7–5.7 LU loud at the decoded rate on two DSD256 files). `bs1770-4-native`: the standalone path at the file's own rate, 48 kHz or below, with K-weighting designed per sample rate. The standalone path measures what the edge pass doesn't: more than two channels, some WAV layouts, unqualified runtimes, and the backfill's tracks (edges off, no waveform profile, the edge pass gave up). The two agree within 0.005 LU at 44.1/48 kHz; a hi-res PCM source's 48 kHz record is within 0.04 LU of a measurement at its own rate. |
| `integrated_lufs` | ITU-R BS.1770-4/5 integrated loudness: 400 ms blocks with 75 % overlap, the −70 LUFS absolute and −10 LU relative gates; channel weights L/R/C 1.0, surrounds 1.41, LFE 0; **mono measured as dual-mono** (it plays on two speakers). `null` for an item under 0.4 s, or when no block passes the gates (digital silence). Files with more than 8 channels get no record. |
| `true_peak_dbtp` | the whole file's true peak, 4× oversampled (`bs1770-4-48k`: over the 48 kHz series, the peak a 48 kHz player meets; ultrasonic content doesn't count, so it can read below the file's own peak, by up to about 0.2 dB on hi-res PCM and 1.4–1.7 dB on DSD). Never an edge-window peak. `null` for digital silence and for a peak under −60 dBTP (the clients' range). |
| `sample_peak_dbfs` | the largest absolute sample (`bs1770-4-48k`: of the 48 kHz series). `null` for digital silence. |
| `lra_lu` | EBU Tech 3342 loudness range: 3 s windows at a 10 Hz hop, the −70 absolute and −20 LU relative gates, p95 − p10 (ffmpeg's convention; libebur128's 1 Hz hop differs by up to 0.28 LU). `null` under 3 s or when no window passes the gates. |
| `max_short_term_lufs`, `max_momentary_lufs` | the largest 3 s and 400 ms loudness. `null` under 3 s and under 0.4 s, for digital silence, and under −70 LUFS. |
| `channels`, `sample_rate` | the measured file's channel count (1–8) and rate. |

A track record is about 250 bytes. Every number is finite or `null`: a value the measurement can't give (under the durations above, digital silence, `-inf`, NaN) is published as `null`, never as a stand-in number such as ffmpeg's "−70.0".

**Album:**

```json
{"kind": "album", "album_id": "…", "track_set_hash": "sha256:<64 hex>", "version": 1,
 "integrated_lufs": -12.8, "true_peak_dbtp": -0.2, "loudest_track_lufs": -10.9, "lra_lu": 9.1,
 "members": 12, "exact": true}
```

- Published when every member of the album (its music tracks, `analysis_eligible`, in the source's published catalogue generation) has a track record of the current `version` for its current media, and their pooled integrated loudness is not `null`; withdrawn (a deletion) when that stops being true.
- `integrated_lufs` pools the members' gated 400 ms blocks and gates them once, which is the loudness of the album played whole. The plugin keeps each member's blocks as a 0.1 dB histogram (internal, never published), which is within 0.03 LU of gating every block and within 0.05 LU of ffmpeg on the concatenated album. `lra_lu` pools their 3 s windows the same way (a window never spans two tracks). `true_peak_dbtp` is the largest of the members' true peaks (a member without one is digitally silent or under −60 dBTP, so it never holds the maximum; `null` when no member has one), `loudest_track_lufs` the largest of the members' non-null integrated loudness, `members` their count. `lra_lu` is `null` when no pooled window passes the gates.
- `track_set_hash` = `"sha256:" + sha256_hex(utf8(json.dumps(pairs, separators=(",", ":"), ensure_ascii=False)))`, where `pairs` is `[[track_id, media_revision], …]` sorted by `track_id` in code-point order (no Unicode normalization or trimming). It changes when membership or any member's media changes, and the album is then pooled again.
- `exact` is `true` for every plugin record. (Clients mark their own energy-mean approximation `false`; the plugin never publishes one.)

**Deletion:** `{"kind": "track" | "album", "id": "…", "op": "delete"}`: the track left the catalogue, or the album record was withdrawn. An item with `op: "delete"` is a deletion; a record never carries `op`.

#### `GET /api/catalog/loudness/bootstrap`

A lease-less keyset bootstrap, in the shape of the legacy profile bootstrap (§3.3). Not the catalogue/analysis bootstrap sessions, which `create_bootstrap_session` limits to those two streams.

| Parameter | Rule |
|---|---|
| `catalog_instance_id` | **required**. Missing, unknown or ambiguous: 400 `invalid_loudness_bootstrap`. |
| `page_token` | omitted on the first page; afterwards the `next_page_token` from the previous page. Opaque. |
| `limit` | default 500, clamped to **1–1000**. Not an integer: 400 `invalid_loudness_bootstrap`. |

Response 200: `{schema_version: 1, catalog_instance_id, items: […], cursor, next_page_token | null, has_more}`.
- The first page **pins the stream head**: `cursor` is `opaque_cursor(source, epoch, pinned_head)` and every page returns the same one.
- Pages walk the **live** published tables: track records in `track_id` order, then album records in `album_id` order. Clients must not rely on the order. A page token stays valid until the epoch rotates, so a client may store it and resume. This is not a snapshot: a record published during paging may or may not appear. **Replaying `/loudness/changes` from `cursor` after the last page makes the result consistent.** Pages carry records only, never deletions.
- **410** `bootstrap_required`: the token's source or epoch no longer matches. **400** `invalid_loudness_bootstrap`: a malformed token.

#### `GET /api/catalog/loudness/changes`

The loudness journal, with §3.4's rules.

| Parameter | Rule |
|---|---|
| `cursor` | **required**. Missing: 400 `cursor_required`. Opaque: base64url (no padding) of canonical JSON `{"catalog_instance_id","epoch","seq"}`. Clients must not build or edit cursors. |
| `catalog_instance_id` | optional. If given, it must match the cursor's source, otherwise 400 `invalid_cursor`. |
| `limit` | default 500, clamped to **1–1000**. Not an integer: 400 `invalid_cursor`. |

Response 200: `{schema_version: 1, catalog_instance_id, changes: [{seq, created_at, item}…], cursor, head_cursor, has_more}`.
- `item` is a track record, an album record (both as they were when the event was recorded) or a deletion.
- `cursor` is the last returned seq (or the input seq if nothing was returned); `has_more = next_seq < head_seq`.
- The stream state (epoch, head, floor) and the page are read in **one statement** and the page is checked for density, as the other change readers do (P1-7).

| Status | Code | When |
|---|---|---|
| 410 | `bootstrap_required` | the cursor's epoch is not the current epoch, `cursor.seq < floor_seq` (the journal was compacted past it), or the page is not dense |
| 400 | `invalid_cursor` | a malformed cursor, a cursor of another source, or a cursor ahead of head |

**Retention** follows the profile journal (§3.4, P1-2): a persisted limit of max(50,000, 2 × (catalogue tracks + albums)) events. A client further behind gets a 410 and bootstraps again.

#### Publication

- **Batches.** The backfill publishes in batches of many records, so clients see few large pages rather than many small ones, and journals one event per changed record.
- **Loudness only.** Measuring loudness never republishes a profile, an edge or a catalogue entity: no `profile_changes` or `catalog_changes` events.
- **Backfill (Auralscape D8).** Music tracks (`analysis_eligible`) without a record of the current `version` for their current media are measured on the standalone path at low priority: after a runner turn's other track work (the reconcile tick's up to 1.8.0; only the share-gated credits and MusicBrainz lookups come later), so only when no interactive or analysis work is waiting, serving on-demand work between tracks, until its slice's deadline, reading the admin batch size of tracks at a time (before WP1a, unreleased: at most one such page and 30 s per turn). One download and one decode per track: a track whose edge the edge pass will still compute waits for it (edges measure loudness in the same decode), so the backfill takes it once its edge exists for its current media (and isn't flagged for its v3 recheck), the edge pass cannot take it (no published waveform profile of that media), the edge pass gave up on that media (unsupported, or failed and backing off), or edges are off. A turn publishes each page's measurements together, so a client reads few large pages rather than many small ones. A failed measurement backs off (1, 6, 24, then 72 hours for the same media); from 1.9.0 (W3) a file stops being retried until its media changes when the analyzer calls it unsupported, after its second decode error, or after its fifth failure of any other kind, and a track longer than 6,553.6 s is recorded as `too_long` without a download. New analyses measure inside the edge pass (from the next release, unreleased: inside the waveform's own analysis call). Each turn first follows the published catalogue when its generation moved: records of tracks that left it are withdrawn, and album records are pooled again or withdrawn.

#### Client rules

1. Gate on `sync_contract.streams.loudness`. Ignore unknown keys. **Skip an item** whose `kind`, `version` or `method` is unknown (the methods in `capabilities.loudness.methods`), whose `channels` is not an integer from 1 to 8 (track records), or with a number that is neither `null` nor finite and in range: `integrated_lufs` and `loudest_track_lufs` −70…+6, `true_peak_dbtp` −60…+12, `lra_lu` 0…60, `max_short_term_lufs` and `max_momentary_lufs` −70…+12. A skipped item deletes nothing the client holds for that id. (Lumae Radio's LN.R2 applies exactly these rules; a gain policy treats an integrated loudness of −70 or below as no loudness.)
2. Bootstrap when the stream first appears: page to the end, then replay `/loudness/changes` from the pinned `cursor`. Never read changes before the bootstrap is complete.
3. On a 410, bootstrap again; replace what the old epoch delivered (records it doesn't deliver again are gone).
4. Use a track record only when its `media_revision` matches the current media's.
5. Use an album record only when its `track_set_hash` equals the hash of the album's members (its `analysis_eligible` tracks) in the client's own catalogue (the formula above); otherwise treat the album as unmeasured.
6. A loudness change never changes a catalogue binding or generation on the client.

---

## 4. Edge profile payload (EdgeProfileV2)

Producer: `analyze_edge_blocks` (`edge_profiles.py:320-416`). Golden fixture: `tests/plugins/edge_profile_v2_golden.json`. Measurement semantics: `plugins/LumaeAnalysis/EDGE_PROFILES.md`.

### 4.1 Fields

| Field | Content |
|---|---|
| `schema_version` | `2` |
| `analyzer_version` | `"lumae-edge-v2.0.0"` |
| `catalog_instance_id`, `track_id` | source identity (1–512 chars) |
| `media_revision` | `"sha256:<64 hex>"`. It equals the owning waveform row's `media_revision` (§4.3). |
| `representation_id` | `"sha256:" + content_sha256` |
| `content_sha256` | 64 hex: SHA-256 of the analysed file bytes, checked before and after decoding |
| `source` | `{sample_rate, channel_layout: "mono"\|"stereo", decoded_frames, decoder, padding: "decoder-output-v1", timeline_verified}`. `sample_rate` is the **source** rate (10–384,000). |
| `measurement` | `{method, sample_rate: 48000, channel_rule: "mean-power", quantization: "s16le-centidb-u16le-q15-v2", resampler, true_peak_oversample: 4, crossover_hz: [150, 2500]}` |
| `leading_silence` | `{frames, method: "digital-zero", verified: true}` |
| `noise_floor_cdb` | int |
| `landmarks` | `{audible_start_frame, body_start_frame, body_end_frame, audible_end_frame, leading_padding_frames, trailing_padding_frames, confidence_q15, terminal_silence_confidence_q15, hidden_content_guard}` |
| `head`, `tail` | window: `{origin_frame, covered_frames, bin_count, boundaries:[int…], valid, level_cdb, peak_cdb, true_peak_cdb, low_power_cdb, mid_power_cdb, high_power_cdb, spectral_flux_q15, onset_density_q15}` (`edge_profiles.py:238-252`) |
| `profile_digest` | 64 hex (§4.2) |

- Windows:
  - `head`: origin `0`, end `min(decoded_frames, 30·sample_rate)`.
  - `tail`: origin `max(0, decoded_frames − 30·sample_rate)`, end `decoded_frames` (`edge_profiles.py:395-396`).
  - `covered_frames = end − origin`. On short files the head and tail are identical.
- Arrays are base64 of little-endian int16 centidB (`-32768` = exact digital zero) or uint16 Q15. `valid` is an LSB-first bitmask with `bin_count` bits.
- The payload contains only strings, integers, booleans, lists and objects, with **no floats**. Its size is about 19 KB of compact JSON for a full-length track.

### 4.2 Digest

```
profile_digest = sha256_hex( utf8( canonical_json( payload without the key "profile_digest" ) ) )
canonical_json = JSON with keys sorted at every level, separators "," and ":",
                 no insignificant whitespace, non-ASCII emitted as UTF-8 (ensure_ascii=False),
                 NaN/Infinity forbidden
```

Source: `edge_profiles.py:45-56`. Everything else is hashed, **including both `boundaries` arrays**, identity, `source` and `measurement`. The server checks the digest again before publication (`edge_profile_store.py:103-106`). Payloads are stored as JSONB, so wire key order is arbitrary: a verifier must sort the keys again.

### 4.3 `media_revision` rule

- `media_revision = "sha256:" + sha256_hex(utf8(internal_media_signature))` (`edge_profiles.py:49-52`). A catalogue-backed signature is `catalog-media:<media_fp>`.
- An edge is published only if all of these hold: the job's revision equals the revision of the waveform row's current signature; that signature equals the catalogue's current `media_fp`; and the job token is still current (`edge_profile_store.py:100-161`).
- An edge is served only next to a waveform row with the **same** `media_revision` and `track_id` (§3.1).

### 4.4 `boundaries` derivation (verified)

The code (`edge_profiles.py:146-152`) is:

```python
def _boundaries(sample_rate, origin, end):
    result = [origin]
    index = 1
    while result[-1] < end:
        result.append(min(end, origin + index * sample_rate // 10))
        index += 1
    return result
```

Python evaluates `index * sample_rate // 10` as `(index * sample_rate) // 10`. So, for each window:

```
rate   = source.sample_rate            (the SOURCE rate, not measurement.sample_rate)
origin = window.origin_frame
end    = window.origin_frame + window.covered_frames
boundaries[i] = min(end, origin + floor(i * rate / 10))     for i = 0, 1, …, bin_count
len(boundaries) = bin_count + 1;  boundaries[0] = origin;  boundaries[bin_count] = end
```

- Use integer arithmetic (`floor` of an exact integer product).
- The equivalent form in the plan's K7 derives each window's `origin`/`end` from `source.decoded_frames` and the 30-second rule in §4.1. It gives identical results.
- This was checked against the code for rates 10 Hz–384 kHz and window lengths from 1 frame to 61 s, and against the golden fixture (48 kHz, 10,003 frames, 4 boundaries per window). The fixture's digest also verifies with the §4.2 rule.

### 4.5 Schema v3 (1.7.0; SF.3)

Gate: `capabilities.edge_profiles.schema_versions` includes `3` (§2). Decisions D3 and D9 of the SmoothFade review (Auralscape `docs/smoothfade-handoff-2026-10-11.md`).

**Opt-in, per transfer.** `edge_schema=3` on `GET /api/profiles` (§3.2), the legacy `GET /api/profiles/bootstrap` (§3.3) and `GET /api/profiles/changes` (§3.4); `edge_schema: 3` in the body of a v2 session create (§3.5), which the session keeps for its snapshot pages and catch-up (it is part of the create's identity for K5/K12 retries, like `edge_refs`). `2` or absent is v2, byte-for-byte as in 1.6.1; any other value is 400 `invalid_edge_schema`. A 1.6.1 server ignores the parameter and serves v2, so a client checks the capability first and each payload's `schema_version` second (§8.3).

**Payload.** v3 is a deterministic projection of the stored edge:

- `schema_version: 3`. Every other v2 field is unchanged, including `analyzer_version` (`"lumae-edge-v2.0.0"`), `measurement`, `landmarks` and the windows' `origin_frame`, `covered_frames`, `bin_count`, `boundaries` and `valid`.
- Windows (`head`, `tail` and the optional `ending`) carry `level_cdb`, `true_peak_cdb`, `low_power_cdb`, `mid_power_cdb`, `high_power_cdb` and `onset_density_q15`: **no `peak_cdb` and no `spectral_flux_q15`** (D3; no client planner reads them). About a sixth smaller than v2 (a full-length edge: about 16 KB of canonical JSON against 19.5 KB).
- Optional, always together: `landmarks.music_end_frame` and `ending` (D9, below).
- `profile_digest`: §4.2 over the v3 object. It differs from the v2 digest of the same edge.

**`ending` and `music_end_frame` (D9).** The tail window shows only the last 30 s; when the song's music ends before that window, as with a hidden track after a long silence or a long silent run-out, the window opens on silence and a client could only end the song at the window's start. v3 then says where the music ends:

- `floor` is the clients' excerpt floor: the highest `level_cdb` among valid, non-zero bins of `head` and `tail`, minus `4500` (45 dB).
- The case holds when the tail's first bin is valid and below the floor (or exact zero), and the silence it belongs to began before the window: the whole file's 100 ms bin (boundaries `floor(i·rate/10)` from frame 0, measured like `level_cdb`) that holds frame `tail.origin_frame − 1` is below the floor too.
- `music_end_frame` is the end boundary of the last whole-file bin at or above the floor that ends at or before `tail.origin_frame`, with `0 < music_end_frame ≤ tail.origin_frame`. When no bin before the tail reaches the floor, neither field is sent.
- `ending` is a window measured exactly like `tail` (§4.1) that ends at the music: `origin_frame = max(0, music_end_frame − 30·sample_rate)`, `covered_frames = music_end_frame − origin_frame`, boundaries by §4.4.
- About 0.1% of a library. A client ends the played excerpt at `music_end_frame` and plans the outgoing fade on `ending` instead of `tail`.

A client can check the structure (both fields or neither; the bounds; `ending`'s origin, length and boundaries; the tail's first bin below the floor) but not the whole-file condition.

**Edge references (§3.7) in v3.** `edge_profile_ref.profile_digest` is the referenced edge's v3 digest; a client keeps its local edge when its `media_revision` and v3 digest match. A client that converts its stored v2 edges to v3 locally (drop the two series, set `schema_version: 3`, recompute the digest) gets the server's v3 digest for every edge without `ending`; an edge that gains `ending` differs and is fetched again, which is the intended upgrade for those songs.

**Stored and v2-served edges are unchanged:** a v2 transfer never carries `ending` or `music_end_frame`, and its digest is the 1.6.1 one. Clients that predate v3 see nothing new.

---

## 5. Collections and shelves

All of these routes return **404 `{"error":"collection_manager_disabled"}`** when the collection manager setting is off (`collection_manager.py:611-618`). Data is scoped by principal (§1.2).

### 5.1 Collection and item objects

- Collection: `{id, name, description, revision, created_at, updated_at, deleted_at, album_count, track_count}` (`collection_manager.py:256-265`).
- Item: `{id, collection_id, kind: "album"|"track", track_id, provider_album_id, album_key, title, artist, album, cover_item_id, position, added_at, updated_at}` (281-292).
- Items carry **no `catalog_instance_id`** in 1.2.5 (K10).
- **K10 (1.3.0, unreleased, P3-5a; gate `capabilities.collections.source_scoped_items: true`).** Every item object (item and batch responses, collection detail, feed `upsert` payloads, snapshot, backups) adds **`catalog_instance_id`**: the catalogue the item was chosen from, or `null` when unknown.
  - **Write:** item bodies may send `catalog_instance_id` (a string of at most 256 characters; empty means absent; anything else is 400). Absent: an existing item id keeps its stored catalogue; a new one gets the install's only catalogue when exactly one has ever existed, else `null`. The response and the feed payload carry the value stored.
  - **Membership (K9)** is per catalogue: the same track, provider album id or album key may appear once per catalogue in a collection, and once more as `null`. Two `null` items with the same key still conflict, as in 1.2.5 (unique indexes over `COALESCE(catalog_instance_id, '')`).
  - **Upgrade:** existing items are scoped only when exactly one catalogue has ever existed (sources are never deleted); otherwise they stay `null`. An unscoped item whose scoped twin already exists stays `null`. The backfill writes no feed events, so a client that sees `source_scoped_items` for the first time should take one snapshot (§5.2a) to learn the stored values.

### 5.1a Workbench library reads (K10, 1.3.0, unreleased, P3-5a)

`GET /api/collections/library` (browse), `/library/stats`, `/library/album`, `/library/stream/<item_id>`, `/library/art/<item_id>` and `GET /api/collections/search` take the query parameter **`catalog_instance_id`**.

| Request | Answer |
|---|---|
| names an active source | that catalogue only; stream and art use the source row's `provider_type`, not the host's `MEDIASERVER_TYPE` |
| names no active source | 404 `{"error":"catalog_instance_not_found"}` (stream and art included) |
| absent or empty, exactly one active source | that source: a single-source client gets 1.2.5's bodies plus the echo below |
| absent or empty, more than one active source | **400 `{"error":"catalog_instance_required","catalogs":[{catalog_instance_id, provider_type, server_name, is_default}]}`** |
| absent or empty, no active source | empty results, as before; stream and art 404 |

- Browse adds a top-level `catalog_instance_id` (the catalogue served). Album detail adds a top-level `catalog_instance_id` (its tracks' catalogue, else the one requested, else `null`) and one per track. Stats and search bodies are unchanged.
- A browse query shorter than three characters is answered before any database work and is not checked.
- LUM-015: the workbench no longer offers the "newest year" sort (no year is published yet). `sort=year` is still accepted and orders as before.
- **LUM-014 (1.3.0, unreleased, P3-5b): albums are catalogue albums, `(catalog_instance_id, album_id)`.**
  - **Browse** (`scope=albums` and the albums section of `scope=all`) lists one row per `catalog_albums` row of the served catalogue's current generation, grouped by `album_id`. Same-name editions with distinct ids are separate rows. A row is `{kind:"album", title, artist, album_key, provider_album_id, cover_item_id, track_count, year, rating}`: **`provider_album_id` is always the catalogue `album_id`** (1.2.5 sent `null`). `artist` is the catalogue album's artist, else its tracks'. Rows sort by the old keys, then `album_id`. `GET /api/collections/search?kind=album` rows likewise add `provider_album_id` and are one per album.
  - `album_key` (`casefold(artist)::casefold(title)`) is kept for display and legacy callers only; it is not an identity and can be shared by several albums.
  - Stats `album_count` and the artists scope's `album_count` count distinct `album_id`s (1.2.5 counted distinct title and artist pairs, so editions were merged).
  - **Details:** `GET /library/album?provider_album_id=<album_id>&catalog_instance_id=…` is the lookup; `title` and `artist` are then optional. The body is unchanged in shape: `album.title` and `album.artist` come from the catalogue, `album.provider_album_id` is the id, and the tracks are that album's only. An id with no tracks in that catalogue answers 200 with `tracks: []`.
  - **Legacy fallback:** without `provider_album_id`, `title` and `artist` (the `album_key` a 1.2.5 client has) are still accepted: they are matched case-insensitively, and when several albums match (editions), the one with the lowest `album_id` answers, with its `provider_album_id` in the body. Nothing matching gives 1.2.5's empty body. Without an id, missing `title` or `artist` is still 400 `Album title and artist are required`.
  - **Release gate:** the client must first align its album unique index (C-13 change 5, partial on `provider_album_id IS NULL` for `album_key`), or two same-name editions in one collection break its feed apply. Nothing ships before the app changes; there is no capability flag.
- Stream, art and album details take the catalogue per request, so a mixed-catalogue collection sends each item's `catalog_instance_id` (the workbench does); an item with `null` falls back to the rule above (the only active source, else 400).

### 5.1b Workbench browse paging and totals (LUM-016, 1.3.0, unreleased, P3-5c)

`GET /api/collections/library` sections keep `{items, total}` and add two fields: `{items, total, total_exact, next_cursor}`.

- **Paging:** `next_cursor` is an opaque string, or `null` on the last page. Send it back as `cursor=` with the same `scope`, `q`, `artist`, `sort` and `catalog_instance_id` to get the next page. The page is read by keyset on `(lower(key), id)`: tracks by `(lower(title), track_id)`, albums by `(lower(name), album_id)`, artists by `(lower(name), name)`. Its cost does not grow with depth. A cursor is bound to the section and the order it was issued for: an unreadable cursor, or one sent with another `scope`, or with a `sort` that reads in another order, is 400 `invalid_cursor` (albums by `sort=year` read in title order, so a title cursor carries over). `scope=all` has no cursor (`next_cursor` is always `null`): its sections are capped at 12 rows, as before.
- **Legacy `page` (offset) paging:** `page=N` without `cursor` still works for old clients, and gives the same rows as the cursor walk. It is **legacy**: deep pages cost OFFSET (at 132k tracks, page 1000 takes about 0.2 s against about 2 ms by cursor). `cursor` wins when both are sent. Albums by `sort=artist` and tracks by `sort=artist` or `sort=year` have no indexable order: their `next_cursor` carries the next offset, so it pages them like `page` does, at OFFSET cost.
- **Order:** the same keys as before, with a different tie-break for equal keys: tracks by title break ties by `track_id` (was artist, then album), and albums by title by `album_id` (was artist). `sort=year` is title order (LUM-015).
- **Totals:** `total` is exact when `total_exact` is `true`. The unfiltered track total is the published `catalog_state.entity_counts.track`. Every other total counts matching rows up to 1,000: beyond that, `total` is `1000` and `total_exact` is `false`. Show it as "1000+". Page by `next_cursor`, not by `items.length < total`.
- **Search** matches as before: every whitespace token (at most 8) is a case-insensitive substring of the track's title, artist, album artist or album name, and accent-insensitive when the server has `unaccent`. The text is stored at catalogue publication and indexed by trigrams when `pg_trgm` is installed. Without `pg_trgm`, search gives the same results, only slower.

### 5.2 `GET /api/collections/changes` (`collection_manager.py:1062-1097`)

| Parameter | Rule |
|---|---|
| `cursor` | integer; default 0; negative values clamp to 0. Not an integer: 400 `invalid_cursor`. |
| `limit` | integer, default 200, clamped to **1–500**. Not an integer: also 400 `invalid_cursor` (same `try` block, 1065-1069). |
| `epoch` | **1.3.0 (K8), optional.** The `epoch` of an earlier feed or snapshot response, echoed. Absent or empty means "not echoed". 1.2.5 ignores it. |

Response 200: `{changes:[{seq, collection_id, entity_kind: "collection"|"item", entity_id, operation: "upsert"|"delete", payload, created_at}…], next_cursor}`, plus from 1.3.0 `epoch`, `head_seq`, `floor_seq` and `has_more` (K8, below).
- `seq` values come from one installation-wide counter (`collection_feed_state.head_seq`, 484-501). One principal's seqs therefore have **gaps**. They are strictly increasing.
- Only events with `seq ≤ head_seq` are returned.
- `next_cursor` = the last returned seq, or the request cursor if the page is empty.
- 1.2.5: there is **no `has_more`, no `epoch` and no `head_seq`** in the response. Page until `changes` is empty.
- 1.2.5: it **never returns 410**. A cursor past head returns an empty page and echoes the cursor, so a client cannot detect a server-side reset. From 1.3.0 this still holds for a request that does not echo `epoch`.
- 503 `collection_feed_unavailable`: the feed state row is missing or has an unknown protocol.
- The journal (`collection_changes`) is never compacted; that waits until clients are observed on K8 (`floor_seq`). Idempotency receipts **are** now bounded (F2, 1.3.0, unreleased; see §5.3).

**K8: epoch, head and paging (1.3.0, unreleased, P3-4a; gate `capabilities.collections.feed_epoch: true`).** Every 200 carries four more keys, whether or not the request echoes `epoch`. The 1.2.5 keys and their values are unchanged byte for byte (`tests/plugins/collection_feed_v1_golden.json` pins them).

| Key | Meaning |
|---|---|
| `epoch` | UUID string identifying this feed's lifetime: `collection_feed_state.epoch`. It changes only when the feed is re-seeded (a new database, or the state row recreated) or rotated by an operator (`docs/runbooks/UPGRADE_1.3.md`, repair C). Upgrading to 1.3.0 keeps the existing epoch. Compare it as a UUID. |
| `head_seq` | The installation-wide feed head this page was read at (an integer ≥ 0). Every event with `seq ≤ head_seq` is committed and visible. It is global, so it is usually above the principal's last seq. |
| `floor_seq` | The head at cutover: when this epoch's feed was seeded, or when 1.3.0 first migrated an older installation (and set to the head by a rotation). Nothing at or below it is guaranteed to stay in the journal. 1.3.0 never deletes events, so today the whole journal is present; a later release may compact below it (plan P3-4 item 6), and will say how that is signalled. |
| `has_more` | `true` when this principal has more events with `seq` above `next_cursor` and at or below `head_seq`. Page with `cursor=next_cursor` until it is `false`; do not infer the end from a short page. |

**410 `{"error":"collections_resync_required","reason":…}`** is returned **only when the request echoes `epoch`** (non-empty), and then when:
- `reason: "epoch_mismatch"`: the echoed value is not this feed's epoch (including a value that is not a UUID). Checked first.
- `reason: "cursor_ahead"`: `cursor > head_seq`. The server lost history the client has seen, for example after a database restore.

A request without `epoch` never gets 410: a cursor past head is still the 1.2.5 empty 200 that echoes the cursor (now with `has_more: false`). The plan says the cursor rule applies "or when the cursor is past head" without the echo; that would change an existing status for a client that has not opted in (§8 rule 1), so both 410 causes need the echo. `cursor == head_seq` is a normal empty page.

**Client rules (K8).**
1. Use K8 only when `capabilities.collections.feed_epoch` is `true`. Store the cursor and the epoch together.
2. Without a stored epoch, call without `epoch` (or fetch the snapshot) and store the returned `epoch`. Echo it on every later feed request.
3. On 410, discard the cursor, fetch the snapshot (§5.2a), merge it with unsent local mutations, then continue with `cursor = snapshot.head_seq` and `epoch = snapshot.epoch`.
4. A database restored from a backup keeps its epoch. A client whose cursor is past the restored head gets `cursor_ahead`; one whose cursor is not past it cannot tell, unless the operator rotates the epoch after the restore (runbook repair C).

Payloads:
- collection upsert: the collection object;
- collection delete: `{id, revision}`;
- item upsert: the normalised item plus `collection_revision` and `collection_updated_at`;
- item delete: `{id, collection_id, collection_revision, collection_updated_at}`.

**Provider-identity rekey (1.3.0, unreleased, P3-4c).** When a provider-identity rekey maps old provider ids to new ones, collection items reach clients as ordinary feed events in the same transaction as the catalogue rekey. Each rewritten item (`track_id`, `provider_album_id` or `cover_item_id`) gets an item upsert with its new ids. If the collection already holds an item with the new id, the rekeyed item is a duplicate: it is removed with an item delete, and the item that already held the id stays. Each affected collection's `revision` goes up by one, and every event carries the new `collection_revision`. Earlier events and idempotency receipts are left exactly as they were delivered, with the old ids. 1.2.5 rewrote them in place and sent no events, so a synced client kept the old ids. In 1.3.0 a client that applies the feed in order ends with the server's state. A principal whose items would collide in a way the merge cannot resolve is left unchanged for now; an operator diagnostic is recorded, and the rest of the installation's rekey proceeds. Tombstoned collections are rekeyed with no events. **K10 (P3-5b):** a rekey of catalogue S touches only items whose `catalog_instance_id` is S or `null`; another catalogue's items are never rewritten, even when they hold the same old ids. Membership for the merge is per catalogue, as in the unique indexes, so an S item and a `null` item that end with the same id are both kept. The upserts carry `catalog_instance_id`, like the item write routes' payloads.

### 5.2a `GET /api/collections/snapshot` (1.3.0, unreleased, K8, P3-4a)

The full path is `GET /plugins/lumae_analysis/api/collections/snapshot`. 1.2.5 has no such route (Flask 404). Auth, principal and the 404 `collection_manager_disabled` rule are the same as the feed's. No parameters.

Response 200:
```
{schema_version: 1, scope: "personal"|"shared",
 epoch, head_seq, floor_seq,
 collections: [<collection object>…], collection_count,
 items: [<item object>…], item_count}
```
- `collections`: the principal's **active** collections (tombstones are left out, as in `GET /api/collections`), each exactly the §5.1 object that `GET /api/collections/<id>` returns, ordered by `created_at`, then `id`.
- `items`: every item of those collections, exactly the §5.1 stored-row shape of `GET /api/collections/<id>` (with `collection_id`, `added_at`, `updated_at`), ordered by `collection_id`, `kind`, `position`, `added_at`, `id`.
- `epoch`, `head_seq`, `floor_seq`: as in the feed (§5.2).
- **Consistency.** The route reads on its own connection in one read-only REPEATABLE READ transaction, and the feed state is its first read. Every writer moves the head in the transaction that writes the rows, so the snapshot reflects **exactly** the events with `seq ≤ head_seq`: a write that commits during the snapshot is either entirely in it (and in `head_seq`) or entirely absent. Continue the feed with `cursor = head_seq`.
- **503 `{"error":"collection_feed_unavailable"}` with `Retry-After: 5`**: the feed state row is missing or has an unknown protocol, `DATABASE_URL` is unset, the database is unreachable or timed out (statement timeout 30 s, lock timeout 5 s), or the worker is busy with another snapshot (below). A connection failure is logged as a warning naming only the error class.
- **One at a time.** A web worker process builds one snapshot at a time (a process-wide slot): a request that cannot start within 2 s gets the 503 above, so concurrent requests cannot each hold a large snapshot in memory. Retry after `Retry-After`.

**Size.** One response, not paged. Measured on the test database with realistic item rows: 20,000 items take 0.38 s and 8.0 MB of JSON (0.7 MB with K1 gzip); 100,000 items (the backup limit) take 1.6 s and 40 MB (3.7 MB gzip), with about 200–255 MB of transient memory in the web worker while it is built (hence the one-at-a-time slot). At household sizes no page shape is needed, so none is defined. If one is needed later it would be additive, for example `?limit=&after=<opaque>` pages that each run their own REPEATABLE READ read and return `has_more`, with the client continuing the feed from the **first** page's `head_seq`: every event carries the entity's full state or a delete by id, so replaying events a later page already reflects is harmless.

### 5.3 Mutations

Every mutation runs through `_mutation_response` (546-608).

**Idempotency.**
- Optional header `Idempotency-Key`, trimmed and truncated to 200 characters. It is scoped per principal and serialised with a transaction advisory lock.
- The request fingerprint is SHA-256 over the method, the path, the canonical JSON body and the `If-Match` header (present or absent, and its value) (519-530).
- A replay with the same fingerprint returns the stored status and body, with the header `Idempotency-Replayed: true`.
- A different fingerprint under the same key returns **409 `{"error":"idempotency_key_conflict"}`**. With contract 2 (K9, below) the body adds `current`.
- Only **2xx** results are stored. A 4xx is not recorded, so retrying the same key runs the request again.
- A receipt from before fingerprinting existed replays with `Idempotency-Fingerprint: legacy-unbound`.
- **Receipts are not kept forever (F2, 1.3.0, unreleased).** A cron task (from 1.9.0 the server runner, once a day) deletes `collection_mutations` rows older than `RECEIPT_RETENTION_DAYS` (30) and `shelf_mutations` rows older than its own `RECEIPT_RETENTION_DAYS` (30), in bounded batches (`collection_manager.py`, `shelves.py`). Once a receipt is gone, a retry that reuses its key finds nothing: it is not a replay, and not a conflict — it runs again and is treated as a new request, under that key, as if the key had never been used. A client that only ever retries promptly after a response is unaffected; one that replays a key after 30 days of silence gets a second application of the request instead of the first one's stored answer.

**Optimistic concurrency.**
- The expected revision comes from `If-Match` or body `base_revision` (505-512). If it is absent, empty or `*`, it is not checked. A value that is not an integer never matches.
- A mismatch returns **409 `{"error":"revision_conflict","current":<collection>}`**.

**Other errors:**
- 503 `unsupported_transaction_isolation` (the host connection is not READ COMMITTED);
- 503 `collection_feed_unavailable`;
- **503 `collection_feed_invariant`** (new in 1.3.0, P1-3): a committed change row sits past the feed head (`MAX(seq) > head_seq`, for example left by a 1.2.5 worker before the upgrade fence). The check runs inside each mutation against the head it has just locked; the mutation rolls back and nothing is written. Every collection write, for every principal, returns this until an operator runs the repair in `docs/runbooks/UPGRADE_1.3.md`; health reports it as `integrity.collections_feed_ok: false`. There is no `Retry-After`. Clients treat it like `collection_feed_unavailable`: keep the mutation queued and retry later. 1.2.5 instead failed these writes with a 500 (a unique violation) indefinitely (AUD-05);
- **400 for a malformed body (from 1.11.0; a 500 before):** on the create, patch, delete, item put, item batch and item delete routes, a JSON body that is not an object answers 400 `{"error":"The request body must be a JSON object."}` (a body that is not JSON, or an empty one such as `[]` or `null`, still reads as `{}`); in an item put or batch, an item that is not an object, or a `position` that is not finite or exceeds 2³¹−1, answers 400 with a sentence and nothing is written;
- 409 `item_id_collection_conflict` (the item id already belongs to another collection of this principal);
- **503 `{"error":"collection_busy"}` with `Retry-After: 5`** (new in 1.3.0, P3-4a): the mutation waited more than **3 s** for one lock (the idempotency key's advisory lock, the collection row, or the feed head). Each mutation transaction runs with `SET LOCAL lock_timeout = '3s'`, so the host connection's own setting is untouched. The transaction rolls back: nothing from it is written and no receipt is stored, so retrying with the same `Idempotency-Key` runs the mutation again. In a chunked restore (below) the chunks committed before it stay, and that retry resumes after them. 1.2.5 waited without a bound (the host's timeout, if any, gave a 500). Keep the mutation queued and retry after `Retry-After`.

**Feed writes (1.3.0, P3-4a).** A mutation stages all its change events, then reserves them as one block, `UPDATE collection_feed_state SET head_seq = head_seq + n RETURNING head_seq` (seqs `head−n+1 … head`), and writes them with one multi-row INSERT in feed order. This replaces one head update and one insert per event. The seqs a client sees are unchanged: strictly increasing, gapless at the head, global. The P1-3 fence (no `seq` default) and the invariant check are kept: the INSERT writes nothing if any row already sits at or above the block's first seq, and the mutation answers `collection_feed_invariant`. The feed head is locked only from the block's reservation to commit, and only the event INSERT and (in a restore's last chunk, or any mutation with a key) the receipt INSERT run in that window: nothing per collection or per item. On the test database that is about 17 ms for 500 events, and at most 67 ms per chunk for a 20,000-item restore into one collection, 89 ms for 2,000 collections of 10 items and 180 ms for 2,000 collections of 50 items (the last chunk 4, 73 and 63 ms). Another principal's write during those restores waited at most 76, 98 and 201 ms.

| Route | Body | Success | Notes |
|---|---|---|---|
| `POST /api/collections` (783-810) | `{id?, name (1–120), description? (≤1000)}` | 201 `{collection}` | **An existing id is not an error:** `ON CONFLICT DO NOTHING`, 201 with the existing collection (or `collection: null` if it is tombstoned), and no change event. With contract 2 (K9, below): 409 `collection_exists` or `collection_deleted`. |
| `PATCH /api/collections/<id>` (840-871) | `{name?, description?, base_revision?}` | 200 `{collection}` | 404 `collection_not_found`; revision +1 |
| `DELETE /api/collections/<id>` (874-901) | `{base_revision?}` | 200 `{deleted:true, id, revision}` | Soft delete (tombstone). A **missing** collection always returns 200 `{deleted:true}` (880-882). An **already-deleted** collection returns 200 `{deleted:true}` only if no revision is sent or it matches. The revision check comes **before** the tombstone check, so a mismatched `If-Match`/`base_revision` returns **409 `revision_conflict` with `current`** (the tombstoned collection) (883-887). |
| `PUT /api/collections/<id>/items/<item_id>` (904-908) | item fields | 200 `{collection, items:[item]}` | same as batch with one item. See the returned-item shape below. |
| `POST /api/collections/<id>/items/batch` (911-917) | `{items:[≤500], base_revision?}` | 200 `{collection, items}` | More than 500 items or not a list: 400. Revision +1 per request, **even when `items` is empty**: an empty batch still bumps the revision and returns 200 (915, 928-935). |
| `DELETE /api/collections/<id>/items/<item_id>` (964-1005) | `{base_revision?}` | 200 `{deleted: bool, collection}` | A missing item gives `deleted:false` and no revision bump. |
| `DELETE /api/collections/<id>/items/batch` (1008-1059) | `{item_ids:[1–500], base_revision?}` | 200 `{deleted:[ids], deleted_count, collection}` | |
| `POST /api/collections/restore` (767-780) | backup document | 201 `{restored:true, collections, collection_count, item_count}` | additive restore; chunked from 1.3.0 (below) |

**Restore (1.3.0, unreleased, P3-4a).** The response body and status are unchanged. A restore commits in transactions of at most **2,000 rows**, where a row is one collection it creates or one item (`RESTORE_CHUNK_ROWS`). A backup that fits in one chunk behaves exactly as in 1.2.5: one transaction, each collection at revision 2 (1 if it has no items). A larger backup is split in backup order; a collection's items may span chunks.
- **Events.** The chunk that creates a collection emits its `collection` upsert, and then the items of that chunk. A later chunk that adds items to the same collection bumps its revision once and emits only `item` upserts, each carrying the new `collection_revision`, like a batch upsert. The events of the whole restore are in the same order as in 1.2.5. The final revision of a collection is 1 plus the number of chunks that wrote its items (a 5,000-item collection ends at revision 4, not 2); clients must use the returned revision, not assume 2.
- **Between chunks**, other requests (feed, snapshot, list and detail) see the restored collections grow chunk by chunk. Each committed chunk is a consistent prefix of the restore. A collection deleted by a client before the restore finished stays deleted, and its remaining items are skipped.
- **The response** lists every restored collection as it stands when the last chunk commits (a collection deleted meanwhile is listed as its tombstone); `collection_count` and `item_count` count the backup. It is stored as the receipt in the last chunk's transaction.
- **Interruption and retry.** With an `Idempotency-Key`, each chunk's transaction also records progress (`collection_restores`: the restore's id, chunk size and chunks done) under the key's advisory lock. Collection and item ids derive from that restore id, so a retry with the same key and body resumes after the last committed chunk and ends in the same final state and the same events as an uninterrupted restore, without duplicates. Two requests with the same key never apply a chunk twice; both return the same 201 (one of them with `Idempotency-Replayed: true`). While a keyed restore is unfinished, any request that reuses its key with another fingerprint (another restore body, or any other mutation route) is 409 `idempotency_key_conflict` and changes nothing; only a retry of the same restore resumes it. After it finishes, the stored receipt decides as for any other mutation. The progress row is deleted with the chunk that stores the receipt; one left by a client that never retries (abandoned) is deleted by the same F2 retention work once its `updated_at` is older than `RESTORE_STALE_DAYS` (7) — a resuming client always has a far more recent one, so an in-progress restore is never touched (plan P3-4 item 6). **Without a key**, a restore that fails after its first chunk keeps the chunks already committed, and a retry restores another full copy. Always send a key. The AudioMuse web manager keeps one key per backup checksum for the page's lifetime and forgets it when that restore succeeds (1.3.0, P3-4b). Choosing *Restore copies* again after a failure resumes the restore, also after closing the dialog and choosing the same backup again; after a page reload, restoring it again adds another copy, and the failure message says so.

Read routes:
- `GET /api/collections` (732-753) returns `{schema_version, scope, collections}`;
- `GET /api/collections/<id>` (813-824) returns `{collection, items}`, or 404;
- `GET /api/collections/snapshot` (1.3.0, K8) returns every active collection and item with the feed head (§5.2a);
- backup, export and search are also available.

**Item normalisation and membership (`_normalize_item` 637-659, `_upsert_item` 666-726).**
- `kind` must be `album` or `track`. A track needs `track_id`. An album needs `provider_album_id` or `album_key`.
- `id` defaults to a new UUID. `position` is clamped to ≥ 0.
- **Returned items (PUT and batch) are the `_normalize_item` shape, not the stored row** (648-659, returned from the handler after 945): `{id, kind, track_id, provider_album_id, album_key, title, artist, album, cover_item_id, position}`.
  - There is **no `collection_id`, `added_at` or `updated_at`**.
  - `artist` is `""` (never `null`) when absent.
  - `position` is the clamped request value, not a re-read.
  - Item upsert change events carry this shape plus `collection_revision` and `collection_updated_at`.
- **Duplicate membership is remapped silently.** If the collection already holds the same track (or album key), the request's item `id` is **replaced by the existing item's id**. The response and the change event carry the existing id, and no error is returned. With contract 2 (K9, below) this is 409 `membership_conflict` instead; restores keep the remap in both modes.

**K9: contract 2 (1.3.0, unreleased, P3-4b; gate `capabilities.collections.contract: 2`).** A mutation request opts in with the header **`X-Lumae-Collections-Contract: 2`**: the value `2`, surrounding spaces ignored. Any other value, or no header, gets the 1.2.5 behaviour, and every collection and shelf response is then 1.2.5's byte for byte (`tests/plugins/collection_conflicts_v1_golden.json`, recorded before K9, pins them). The header is not part of the request fingerprint, so a keyed retry replays its stored receipt with or without it. A 409 is never stored, so the same key can be retried after the client has adapted.

| Case | Without the header (1.2.5) | Contract 2 |
|---|---|---|
| An `Idempotency-Key` reused with another request (fingerprint mismatch, or a key held by an unfinished restore) | 409 `{"error":"idempotency_key_conflict"}` | 409 `{"error":"idempotency_key_conflict", "current": <collection> \| null}` |
| `PUT …/items/<item_id>` or `POST …/items/batch`: another item of the collection already holds the membership | the request item takes that item's id; 200 | 409 `{"error":"membership_conflict", "item_id", "existing_item_id", "conflicts": [{"item_id", "existing_item_id"}…], "current": <collection>}` |
| `POST /api/collections` with the id of an existing collection | 201 with that collection, no event | 409 `{"error":"collection_exists", "current": <collection>}` |
| `POST /api/collections` with the id of a deleted collection | 201 `{"collection": null}`, no event | 409 `{"error":"collection_deleted", "current": <tombstone>}` |

- **`current` on `idempotency_key_conflict`** is the collection the key's stored request applied to, as it stands now: the path collection of PATCH, DELETE and the item routes, or the created id of a create (the generated one when the body had no `id`). It is the §5.1 collection object that `revision_conflict` returns, and a deleted collection is its tombstone (`deleted_at` set). It is `null` when the key belongs to a restore (finished, or unfinished and holding the key), when the receipt was stored before 1.3.0 (receipts now record `collection_mutations.collection_id`), or when no such collection exists (for example a DELETE of a missing id). It names the key's collection, which can differ from the one this request names, so match it by `current.id`.
- **Membership** means, within one collection: the same `track_id` for a track; the same `provider_album_id` for an album that has one; the same `album_key` (exact, case-sensitive) for an album without one. Writing an item under the id that already holds the membership is an ordinary update. Items are checked in request order. `conflicts` lists every conflicting request item, and `item_id` and `existing_item_id` repeat its first entry. `existing_item_id` is the stored item that holds the membership, or an earlier item of the same request with the same membership. `current` is the collection before the request. **Nothing is written**: no item, revision bump, event or receipt. An item id that belongs to another collection of the principal is still 409 `item_id_collection_conflict` (without `current`). A request that has both answers `item_id_collection_conflict`: an item whose membership conflicts is not written, so only the other items can raise it.
- **Create conflicts** write no event and no receipt. A create retried without an `Idempotency-Key` after a lost response gets `collection_exists` with its own collection in `current`.
- **Unchanged by the header:** `revision_conflict`, `item_id_collection_conflict`, `collection_not_found`, every 400 and 503, the two item delete routes (they have no membership) apart from `current` on key conflicts, and **restores**. A restore creates new collections with new ids and rejects a backup collection that repeats a membership (400), so its own rows can raise neither `membership_conflict` nor `collection_exists`. Between the chunks of a chunked restore, a restore item whose membership a client added meanwhile takes that item's id, as in 1.2.5, with or without the header. A restore's key conflicts carry `current: null` under the header.
- **Shelves** read the same header (§5.4).

**Client rules (K9).**
1. Send the header only when `capabilities.collections.contract` is `2`.
2. `membership_conflict`: re-point each local item in `conflicts` (and anything that references it) to its `existing_item_id`, then retry.
3. `idempotency_key_conflict`: another request already used the key and succeeded (or is an unfinished restore). Stop retrying under that key. Take `current`, matched by `id`, as the server's state of that collection; when it is `null`, refetch (the feed, or the snapshot §5.2a).
4. `collection_exists` / `collection_deleted`: if `current` is the client's own earlier create, adopt it; otherwise the id is taken.

### 5.4 Shelves (`shelves.py`)

- **`GET /api/shelves/changes`**, and the alias **`GET /api/shelves/snapshot`**, which behaves identically (198-219).
  - Parameters: `catalog_id` (required, 1–512 chars), `cursor` (int ≥ 0), `limit` (1–500, default 250).
  - Response: `{records:[{type: "member"|"order"|"evidence", id, value}…], cursor, hasMore}`.
  - The feed is compact: each record keeps only its latest value and seq, and tombstones are kept as `deletedAt`.
  - 400 for bad parameters.
  - **Ordering (1.3.0, P3-4b).** Every write allocates its record's seq while it holds its (principal, catalogue) scope row lock, and keeps the lock until commit, so within a scope seqs commit in order and a reader paging by `cursor` never skips a record that commits late (LUM-004). 1.2.5 broke this for the provider-identity rekey, which allocated seqs without the lock. The rekey now locks, in principal order, only the scopes it rewrites.
- **`POST /api/shelves/mutations?catalog_id=…`** (221-247). Body: `{id, operation: "add"|"remove"|"restore"|"order"|"evidence", …}`, validated by `validate_mutation` (47-102).
  - 200 `{records:[…]}`.
  - 409 `order_conflict` (with `order`) or `unknown_membership_period`.
  - 400 for validation errors. **From 1.11.0** NaN or Infinity anywhere in the body is 400 too (a 500 before).
  - **Idempotency:** the receipt is keyed by the body `id`, scoped to (principal, catalogue). In 1.2.5 a replay returns the stored response even if the rest of the body is different; there is no fingerprint check.
  - **Receipt fingerprints (1.3.0, P3-4b).** Each new receipt also stores `request_fingerprint`, the SHA-256 of the canonical body (keys sorted, no whitespace, UTF-8). A replay with the same body returns the stored response in both modes. Another body under the same `id` returns the stored response (200, as in 1.2.5) unless the request sends **`X-Lumae-Collections-Contract: 2`** (K9, §5.3): then it is **409 `{"error":"idempotency_key_conflict"}`**, without `current`, and nothing changes. Re-read the changes feed and send the new body under a new `id`. A receipt stored before 1.3.0 has no fingerprint and replays in both modes.

### 5.5 Saved Vibes (`vibes.py`, 1.4.0)

Gate: `capabilities.vibes` = `{schema_version: 1, enabled, scope, max_vibe_bytes: 65536}`. `enabled` is the collection-manager setting, as for shelves; `scope` follows the shelf rules (§2), so with `scope: null` both routes answer that caller 401. Routes answer 404 `collection_manager_disabled` when the setting is off. Data is scoped by (principal, `catalog_id`), exactly as shelves.

The app owns what a Vibe means. The plugin stores the `vibe` object as sent (unknown keys kept) and never interprets the recipe, so a new recipe field needs no plugin release.

- **Record:** `{id, revision, deletedAt, vibe}`.
  - `id` is the app's Vibe id: `palette:…`, `compass_preset:…` or `dna_vibe:…`, 1–512 chars.
  - `revision` is an integer ≥ 1.
  - `vibe` is `{kind: "palette"|"compass"|"dna", name, createdAt?, recipe: {…}}`, or `null` exactly when `deletedAt` (the client-supplied delete time, a number) is set. Tombstones are kept forever.
- **`GET /api/vibes/changes`.**
  - Parameters: `catalog_id` (required, 1–512 chars), `cursor` (int ≥ 0), `limit` (1–500, default 250).
  - Response: `{records:[…], cursor, hasMore}`, with `Cache-Control: private, no-store`.
  - Compact like the shelf feed: each Vibe keeps only its latest record and seq. Seqs are allocated under the scope row lock (as §5.4 Ordering), so paging by `cursor` never skips a late commit.
  - 400 for bad parameters.
- **`POST /api/vibes/mutations?catalog_id=…`.** Body `{id, operation: "put"|"delete", vibeId, baseRevision, vibe | at}`.
  - `id` (1–200 chars) is the receipt key.
  - `baseRevision` (int ≥ 0) is the revision the client last saw; 0 means "no record".
  - `put` needs `vibe`: `kind` must match the id prefix, `name` is 1–500 chars, `recipe` is an object, and the canonical `vibe` JSON is at most 65,536 bytes.
  - `delete` needs `at` (a finite number ≥ 0).
  - A request body over 131,072 bytes (`Content-Length`) is 400. **From 1.11.0** NaN or Infinity anywhere in the body is 400 (a 500 before).
  - **Revision check.** If the record's current revision (0 when absent) differs from `baseRevision`: **409 `{"error":"vibe_conflict","record":<current record or null>}`**, and nothing changes. Otherwise `put` writes the Vibe (this also restores a tombstone) and `delete` writes a tombstone. Either way the revision becomes current + 1, with a new seq.
  - 200 `{record}`.
  - **Receipts.** Keyed by `id` and scoped to (principal, catalogue), each with the SHA-256 fingerprint of the canonical body. A replay with the same body returns the stored 200 response. Another body under the same `id` is **409 `{"error":"idempotency_key_conflict"}`** in every mode (no contract header needed). Only 200 responses are stored. Receipts older than 30 days are deleted by the daily `collection_retention` task, after which a retried id is checked by revision instead.
- **Provider-identity rekey.** It rewrites exact old provider ids inside stored Vibes and receipts for the rekeyed catalogue (`rekey_vibes`, called next to `rekey_shelves` in `_rekey_plugin_owned_state`), under the scope lock.
  - A rewritten record gets a new seq, so clients receive it, but **keeps its revision**. Only the ids naming its songs changed, so a client's next write based on that revision still applies.
- **Client rules.**
  - Send deletes only for Vibes the user deleted, never for Vibes that are merely absent locally.
  - Treat a 409 whose `record` equals what was sent (or is a tombstone for a delete) as success.
  - Retry a lost response with the same `id` and the same body.

### 5.6 Custom covers (`covers.py`, 1.5.0)

Gate: `capabilities.covers` (§2). Data is scoped by (principal, `catalog_id`) and switched by the collection-manager setting, exactly as saved Vibes (§5.5); with `scope: null` every route answers that caller 401, and every route answers 404 `collection_manager_disabled` when the setting is off.

A cover is the person's choice of picture for a saved Vibe, a Living Collection or a provider playlist. It lives apart from the Vibe record on purpose: other clients rewrite Vibes with only their recipe, collections drop unknown fields, and the plugin keeps no playlist store.

- **Record:** `{id, revision, deletedAt, cover}`.
  - `id` names the target, 1–600 chars: `vibe:<Vibe id>` (the Vibe id has a `palette:`, `compass_preset:` or `dna_vibe:` prefix), `collection:<collection id>` or `playlist:<provider playlist id>`.
  - `cover` is an object with a `type` (1–32 chars), or `null` exactly when `deletedAt` is set. A tombstone means "back to the automatic cover"; tombstones are kept forever.
  - Known types are checked; any other type is stored as sent, so a new type needs no plugin release:
    - `{type:"album", itemId}`: the cover art of a catalogue album or track id (1–256 chars).
    - `{type:"color", color:"#RRGGBB"}`.
    - `{type:"photo", imageId, width?, height?}`: `imageId` is 64 lowercase hex characters naming an image in the same scope; `width` and `height`, when present, are integers 1–20,000.
  - The canonical cover JSON is at most 4,096 bytes.
- **`GET /api/covers/changes`** and **`POST /api/covers/mutations?catalog_id=…`** follow §5.5 exactly, with `coverId` for `vibeId`, `cover` for `vibe` and `cover_conflict` for `vibe_conflict`: a compact feed by seq (`{records, cursor, hasMore}`, `limit` 1–500), revision-checked `put` and `delete` (`baseRevision`, 409 with the current record), and receipts that replay a lost response, bind their body (409 `idempotency_key_conflict`) and expire after 30 days. A mutation body over 16,384 bytes (`Content-Length`) is 400, and from 1.11.0 so is NaN or Infinity anywhere in it (a 500 before).
  - **A photo needs its image first.** A `put` whose cover is a `photo` with an `imageId` the scope does not hold is **409 `{"error":"cover_image_missing","imageId":…}`**, checked under the scope lock, and nothing changes. No receipt is stored, so the same mutation applies once the image is uploaded.
- **`POST /api/covers/images?catalog_id=…`.** The body is the raw image; `Content-Type` is `image/jpeg`, `image/png` or `image/webp` and must match the bytes (else 415). At most 524,288 bytes, bounded on `Content-Length` and on the read itself (else 413); an empty body is 400. The id is the lowercase SHA-256 of the bytes, so uploading the same image again is idempotent (and restarts its retention grace). 200 `{imageId, contentType, bytes}`. A scope holds at most 2,000 images: a new one beyond that is 409 `cover_image_quota`.
- **`GET /api/covers/image?catalog_id=…&id=…`.** The image bytes with their stored type, `Cache-Control: private, max-age=31536000, immutable`, `ETag: "<id>"` (`If-None-Match` answers 304) and `X-Content-Type-Options: nosniff`. 400 for a malformed id, 404 `cover_image_not_found` when the scope holds no such image. The id is a query parameter so clients with fixed-path transports can fetch it.
- **Retention** (daily `collection_retention_task`): cover receipts expire after 30 days, and an image that no live cover in its scope names is deleted once it is 2 days old. A client whose queued write meets `cover_image_missing` uploads the image again and retries.
- **Provider-identity rekey** rewrites exact old provider ids inside stored covers and receipts (an `album` cover's `itemId`), with a new seq and the same revision, as §5.5.
- **Client rules.** Send a delete only when the person chose the automatic cover again. Treat a 409 whose `record` equals what was sent (or is a tombstone for a delete) as success. Retry a lost response with the same `id` and body.

### 5.7 Journeys (`journeys.py`, 1.9.0; Lumae JN.10)

Gate: `capabilities.journeys` = `{schema_version: 1, enabled, scope, max_journey_bytes: 1500000}`. Data is scoped by (principal, `catalog_id`) and switched by the collection-manager setting, exactly as saved Vibes (§5.5); with `scope: null` both routes answer that caller 401, and both answer 404 `collection_manager_disabled` when the setting is off.

A journey is the phone's own listening plan (an artist's albums in order, a collection, songs from anywhere), with every song's played state and the place to continue from. The phone owns it: the plugin stores what a phone sends, merges two writes, and never builds or edits a journey itself. Auralscape: `docs/journeys-sync-contract-2026-10-23.md`, `src/services/journeySync.ts`.

- **Record:** `{journeyId, revision, deleted, journey, credits}`.
  - `journeyId` is the app's id (1–200 chars, `jny_…` in practice). `revision` is the server's counter for that journey, from 1, raised by every accepted write.
  - `journey` is the phone's journey, or `null` exactly when `deleted`: `{version: 1, id, name, status: "in-progress"|"finished", builtFrom, place: {entryId, positionSeconds}, options, createdAt, updatedAt, lastPlayedAt, finishedAt, entries: [...]}`. Each entry carries `entryId` (unique in the journey), `state: "pending"|"played"`, `stateBy` and `stateAt` (the time of its last state change, ms, or `null` when it never changed), with the song, its chapter and its position. Unknown keys are stored as sent.
  - `credits` are `{occurrenceId, entryId, outcome: "ended"|"skipped"|"heard", heardSeconds}`: the receipts of journey plays. A tombstone has none. Tombstones are kept forever.
- **`GET /api/journeys/changes?catalog_id=…&cursor=N&limit=100`.** `{records, cursor, hasMore}`, `limit` 1–250 (default 100). Compact like the Vibe feed: each journey keeps only its latest record and seq, allocated under the scope row lock, so paging by `cursor` never skips a late commit. `Cache-Control: private, no-store`.
  - **From 1.11.0** a page also ends once its records' stored journeys and credits reach **8,000,000 bytes** (`MAX_CHANGES_PAGE_BYTES`): it holds the records up to that size, always at least one, with `hasMore: true` and the `cursor` of its last record, so a client pages on as it does at `limit`. Only the records sent are read.
- **`POST /api/journeys/mutations?catalog_id=…`.** Body `{id, journeyId, operation: "upsert", baseRevision, journey, credits}` or `{id, journeyId, operation: "delete", baseRevision, at}`.
  - `baseRevision` is the revision the phone last saw, or `null` for a journey new to the server (an integer ≥ 1 otherwise).
  - Validation (400 with a sentence): `journey.version` 1, `journey.id` equal to `journeyId`, a known `status`, a `place` with a non-negative `positionSeconds`, entries with unique ids, known states and numeric or `null` `stateAt`, credits with unique occurrence ids, known outcomes and non-negative `heardSeconds`; `at` a non-negative number. The canonical body is at most `max_journey_bytes` UTF-8 bytes, and a `Content-Length` over twice that is refused before reading. NaN or Infinity anywhere is 400.
  - **Revision check.** If the stored revision (none when absent) differs from `baseRevision`: **409 `{"error":"journey_conflict","record":<current record or null>}`**, and nothing changes. The phone takes that record's credits and sends once more over its revision.
  - **Merge on accept.** An upsert over a live record stores the incoming body with three exceptions, and answers the merged record (200 `{record}`):
    - credits are the union of the stored and incoming ones, keyed by `occurrenceId` (a stored credit is kept as it is);
    - for an entry whose stored and incoming states differ, the state changed last wins: the stored `state`, `stateBy` and `stateAt` are kept when the stored `stateAt` is later than the incoming one (no `stateAt` counts as oldest). A song played on one phone stays played when another phone that never saw the play writes, and a song marked not played stays so;
    - the stored `place` and `lastPlayedAt` are kept when the stored `lastPlayedAt` is later than the incoming one and the stored place's entry is still in the incoming entries.
    Everything else (name, status, order, entries added or removed, options) is the incoming body's. An upsert over a tombstone stores the incoming body as new (the journey comes back); a delete writes a tombstone and drops the credits.
  - **Receipts.** Keyed by (principal, `catalog_id`, `id`) and bound to the canonical body: a replay answers the stored response, the same `id` with another body is **409 `{"error":"idempotency_key_conflict"}`**, and a refused write stores no receipt. Receipts expire after 30 days (daily `collection_retention_task`). A delete carries the time it was queued, so its retry is byte-identical.
- **Provider-identity rekey** rewrites exact old provider ids inside stored journeys and receipts (song and album ids, `builtFrom` sources), with a new seq and the same revision, as §5.5. Phones rekey their own copies.
- **Client rules.** Send the outbox, then pull. After a successful write, take the returned record when it differs from what was sent: it may hold another phone's credits, newer song states or a place played later. A pulled record at the revision the phone already holds brings only credits. Keep the time of every state change in `stateAt`, also when a song is marked not played.

### 5.8 Undertone records (`undertone.py`, from 1.10.1; Lumae UT.7)

Gate: `capabilities.undertone` = `{schema_version: 1, enabled, scope, max_record_bytes: 32768, max_batch: 200, kinds: ["category","detail","field","group","item","preset"]}`. `enabled` and `scope` are the collection manager's, as for saved Vibes (§5.5): with `scope: null` every route answers that caller 401, and every route answers 404 `collection_manager_disabled` when the setting is off.

Undertone is an app inside Lumae with a library of its own (Auralscape `docs/undertone-plan-2026-11-02.md`). Its records are scoped by (principal, `source`), not by catalogue: `source` (1–128 chars) is the app's fingerprint of the server and library Undertone reads, which may not be the server AudioMuse analyses. A provider-identity rekey therefore never touches them. The phone owns every record; the plugin stores each as sent and never interprets it, so a new field or preset option needs no plugin release. Audio, server sign-ins, the playing session and the Home button's start times are never sent.

- **Record:** `{id, revision, deletedAt, record}`.
  - `id` (1–600 chars) starts with its kind's prefix and has something after it: `field:<id>`, `category:<id>`, `preset:<id>`, `group:<id>`, `detail:<track|album>:<owner id>:<field id>` (one value of one field on one track or album) or `item:<t|a>:<id>` (the light index of one track or album, so a page can list the music without the music server).
  - `record` is `{kind, body}`, `kind` matching the id's prefix and `body` an object, or `null` exactly when `deletedAt` (the client's delete time, a number) is set. The canonical record JSON is at most 32,768 bytes. Tombstones are kept forever.
- **`GET /api/undertone/changes?source=…&cursor=N&limit=500`.** `{records, cursor, hasMore}`, `limit` 1–1000 (default 500), `Cache-Control: private, no-store`. Compact like the Vibe feed: each record keeps only its latest revision and seq, allocated under the scope row lock, so paging by `cursor` never skips a late commit. 400 for bad parameters.
- **`POST /api/undertone/mutations?source=…`.** Body `{id, operation: "put"|"delete", recordId, baseRevision, record | at}`, as §5.5 with `recordId` for `vibeId` and `record` for `vibe`: `id` (1–200 chars) is the receipt key, `baseRevision` (int ≥ 0, 0 = no record) is the revision the client last saw, `delete` needs `at` (a finite number ≥ 0). A body over 65,536 bytes (`Content-Length`) is 400, and from 1.11.0 so is NaN or Infinity anywhere in it, here and in each mutation of a batch (a 500 before).
  - **Revision check.** A stale `baseRevision` is **409 `{"error":"undertone_conflict","record":<current record or null>}`** and nothing changes. Otherwise `put` writes the record (also over a tombstone) and `delete` writes a tombstone; the revision becomes current + 1 with a new seq. 200 `{record}`.
  - **Receipts** replay a lost response, bind their body (409 `idempotency_key_conflict`) and expire after 30 days (daily `collection_retention_task`, `undertone_mutations_deleted` in its result), exactly as §5.5. Only 200 responses are stored.
- **`POST /api/undertone/mutations/batch?source=…`.** Body `{mutations: [...]}`, 1–200 mutations with distinct ids, each shaped as the single route's body. All are checked first: one malformed mutation or a repeated id makes the whole batch 400 and nothing changes. Otherwise they apply in order in one transaction under one scope lock, and the answer is 200 `{results: [{status, …}]}`, one per mutation in order, each the single route's status (200 or 409) and body. A later mutation in the batch sees the earlier ones (two puts of one record on the same `baseRevision`: the second is 409).
- **`item:source`** is the library's own index entry, `{kind: "source", server: "primary"|"second", serverType, libraryName}`, so a page can name the library and write it into the Undertone file.
- **`GET /api/undertone/sources`.** This principal's sources, most recently changed first: `{sources: [{source, tracks, albums, presets, seq, library, serverType}], max_batch}` (live records only; `library` and `serverType` from `item:source`, null without one). `Cache-Control: private, no-store`.
- **`GET /undertone`** (Lumae UT.9) is the Undertone page, beside Living Collections in the Plugins menu and switched by the same setting. It reads a source through the changes feed and writes through `/mutations/batch` with the revisions it holds (a 409 is written once more over the server's revision: the page's edit is the newer one), with `updatedAt` set to the time of the edit. It exports and imports the phone's Undertone file (`lumae-undertone` version 1) and matches a file's music with the phone's ladder (the same source's ids, MusicBrainz id, path, then artist, album, title and track number with the length within 2 s).
- **Client rules.** Send the outbox, then pull. Send a delete only for a record the person deleted. Treat a 409 whose `record` equals what was sent (or is a tombstone for a delete) as success; otherwise merge the server's record with the local edit and send again over its revision. Retry a lost response with the same `id` and body.

### 5.9 Exclude from Keep playing (`pick_exclusions.py`, 1.11.0; Lumae KX.9)

Note: the Auralscape copy of this file numbers this section §5.8, because it has no Undertone section yet. In this file, the master, Undertone is §5.8 and this section is §5.9.

Gate: `capabilities.pick_exclusions` = `{schema_version: 1, enabled, scope, max_list_bytes: 262144, max_track_ids: 4096, max_resolved_ids: 100000, resolved_page: 5000}`. Data is scoped by (principal, `catalog_id`) and switched by the collection-manager setting, exactly as saved Vibes (§5.5); with `scope: null` every route answers that caller 401, and every route answers 404 `collection_manager_disabled` when the setting is off.

The list names the songs Lumae never picks on its own (Keep playing, vibes, The Pulse, radio stations); they still play when a person chooses them. The app owns what the list means. The plugin stores it as sent (unknown keys kept), never evaluates a rule, and never builds or edits a list itself. Auralscape: `docs/exclude-from-keep-playing-plan-2026-11-22.md`, `src/lib/pickExclusions.ts`, `src/services/pickExclusionSync.ts`.

There is one list per scope, so there is no id, no feed and no delete: an empty list is a list.

- **Record:** `{revision, list}`. `revision` is an integer ≥ 1, raised by every accepted write.
  - `list` is `{version: 1, matchMode: "any"|"all", rules: [...], addedTrackIds: [...], allowedTrackIds: [...], updatedAt}`.
  - `rules` holds at most 200 objects, the app's smart-playlist rules (`CuratorRule`), stored as sent.
  - `addedTrackIds` (songs excluded by hand) and `allowedTrackIds` (songs a rule matches that are let through) each hold at most `max_track_ids` distinct catalogue track ids, 1–256 chars.
  - `updatedAt` is a finite number ≥ 0 (ms). The canonical `list` JSON is at most `max_list_bytes` UTF-8 bytes.
- **Resolved set:** the track ids one client worked out from the list against its own library, for a client that cannot evaluate every rule (Lumae Radio). Summary `{listRevision, resolvedAt, count, digest}`: `listRevision` is the record revision it was worked out from, `resolvedAt` the client's time (ms), `digest` the lowercase SHA-256 of the ids sorted ascending by code point and joined with `\n`. The plugin stores the ids sorted that way.
- **`GET /api/pick_exclusions?catalog_id=…`.** 200 `{record: {revision, list} | null, resolved: <summary> | null}`, `Cache-Control: private, no-store`. 400 for a bad `catalog_id` (1–512 chars).
- **`POST /api/pick_exclusions/mutations?catalog_id=…`.** Body `{id, baseRevision, list}`.
  - `id` (1–200 chars) is the receipt key. `baseRevision` (int ≥ 0) is the revision the client last saw; 0 means "no record".
  - Validation as the record rules above, 400 with a sentence. NaN or Infinity anywhere is 400. A request body over twice `max_list_bytes` (`Content-Length`) is 400.
  - **Revision check.** If the record's current revision (0 when absent) differs from `baseRevision`: **409 `{"error":"pick_exclusions_conflict","record":<current record or null>}`**, and nothing changes. Otherwise the list is stored and the revision becomes current + 1. 200 `{record}`.
  - The stored resolved set is left as it is. Its `listRevision` no longer equals the record's, which is how a reader knows it is out of date.
  - **Receipts** as §5.5: keyed by `id` in the scope and bound to the canonical body; a replay answers the stored 200; another body under the same `id` is **409 `{"error":"idempotency_key_conflict"}`**; only 200 responses are stored; they expire after 30 days (daily `collection_retention_task`).
- **`POST /api/pick_exclusions/resolved?catalog_id=…`.** Body `{listRevision, resolvedAt, trackIds}`. It replaces the scope's resolved set as a whole, so a retry is idempotent and there is no receipt.
  - `trackIds` holds at most `max_resolved_ids` distinct ids, 1–256 chars. A request body over 4,194,304 bytes (`Content-Length`) is 400.
  - If `listRevision` differs from the record's current revision (or there is no record): **409 `{"error":"pick_exclusions_resolved_stale","revision":<current revision or 0>}`**, and nothing changes.
  - 200 `{resolved: <summary>}`.
- **`GET /api/pick_exclusions/resolved?catalog_id=…&offset=0&limit=5000`.** `limit` 1–`resolved_page` (default `resolved_page`), `offset` ≥ 0. 200 `{resolved: <summary> | null, trackIds: [...], offset, hasMore}`, the ids in stored order, `Cache-Control: private, no-store`. A reader that sees the `digest` change between pages starts again from offset 0.
- **Provider-identity rekey** rewrites exact old provider ids inside the stored list, the resolved set and receipts for the rekeyed catalogue, under the scope lock, as §5.5: the record keeps its revision. The resolved set is sorted again and its digest recomputed.
- **Client rules.**
  - Local-first: without the capability, with `enabled` false or `scope` null, a client keeps its own list and sends nothing.
  - A client that edits sends its list over the revision it last saw. Treat a 409 whose `record.list` equals what was sent as success.
  - On any other `pick_exclusions_conflict`, merge three ways against the list last synced (`mergePickExclusionLists`): hand-added and let-through ids merge as set changes; rules and `matchMode` take the side that changed. When both sides changed the rules differently the server's rules stand, the client's edit is kept on the device as a draft for the person to review, and nothing is sent for it.
  - A client that resolves the list (a phone, Lumae Web) uploads its resolved set after the record it resolved is acknowledged, and again when its own set changes. It does not upload merely because another client's upload differs from its own: a rating or last-played rule can resolve differently per device, and the last upload after a real change stands.
  - **Ratings in the resolved set (Lumae SX.1, 2026-12-11; no plugin or radio change).** A client's resolved set also holds the songs its account's own ratings keep out of every pick on that client: 1-star tracks and the tracks of 1-star albums (a track's own rating stands over its album's). They are not part of the list, so the list and its revision do not change for them; a rating that changes the set is "its own set changes" above, and the set is uploaded again for the same `listRevision` with its new digest. The ratings are the account's own, never a rating another account's sync left on the device.
  - **A record for ratings alone (Lumae SX.1).** A resolved set needs a record (409 `pick_exclusions_resolved_stale` without one), and a reader applies nothing while `record` is null. So a client with no list on either side and at least one rated-out song sends its own list as it is, empty, over `baseRevision: 0` to make the record, then uploads. On `pick_exclusions_conflict` it reads the record another client made and carries on as above. With no list and nothing rated out it sends nothing.
  - A client that only reads (Lumae Radio) applies the resolved set only while `resolved.listRevision` equals `record.revision`. Otherwise, or when the record is missing or unreadable, it keeps the set it last applied and reports why. It never writes.
  - Retry a lost mutation response with the same `id` and the same body.

### 5.10 Artist items (`collection_manager.py`, unreleased, for 1.12.0; Lumae CA.1)

Gate: `capabilities.collections.artist_items: true`. A collection can hold artists beside its albums and tracks. Auralscape: `docs/ui-review-plan-2026-12-11.md` (phase CA).

**Why they are not items.** Lumae before CA reads any item `kind` it does not know as `track` (`collectionsRepo.ts`), and its own table then refuses the row, which stops its collection sync. So an artist is never an item: it is not in `items` (detail, snapshot, item responses), the item routes still answer 400 for `kind: "artist"`, and no feed event has an artist as its entity. A client without the capability reads nothing new except a collection whose revision advanced.

- **Artist item:** `{id, collection_id, artist_id, artist_key, name, cover_item_id, position, added_at, updated_at, catalog_instance_id}`.
  - `artist_key` (required, 1–512 chars) is the client's own key for the artist; Lumae sends the name it browses by, folded to lower case. The plugin stores and compares it as sent.
  - `artist_id` (optional, ≤512 chars) is the provider's artist id. `name` (required, 1–512 chars) is the display name. `cover_item_id` (optional) as for items. `position` orders artists among themselves, from 0.
  - `catalog_instance_id` follows the K10 rules of §5.1 (absent: the stored one for a known id, else the install's only catalogue, else `null`).
- **Membership** is once per collection and catalogue: by `artist_id` when the item has one, otherwise by `artist_key` among the items without an id (unique indexes over `COALESCE(catalog_instance_id, '')`, as items).
- **Collection object.** A collection that has ever had an artist adds `artist_count` and `artist_revision` (an integer raised by one on every artist change, including the one that removes its last artist). A collection that never had one has neither key, so it is byte-for-byte what 1.11.0 answered; read an absent key as 0.
- **`GET /api/collections/<id>`** adds `artist_items` (ordered by `position`, `added_at`, `id`) when the collection object has `artist_revision`; absent means none.
- **`GET /api/collections/snapshot`** always adds `artist_items` (every active collection's, ordered by `collection_id`, `position`, `added_at`, `id`) and `artist_item_count`. `items` and `item_count` are unchanged.
- **`PUT /api/collections/<id>/artists/<item_id>`** (body: one artist item without `id`) and **`POST /api/collections/<id>/artists/batch`** (`{items: [1–500 artist items], base_revision?}`) write artist items; a batch with new positions is how a client reorders. Both follow §5.3: `If-Match` or `base_revision` checks the collection revision (409 `revision_conflict` with `current`), `Idempotency-Key` receipts, 404 `collection_not_found`, 400 with a sentence for a malformed item. With `X-Lumae-Collections-Contract: 2` an artist that is already a member under another id answers **409 `membership_conflict`** (`item_id`, `existing_item_id`, `conflicts`, `current`) and nothing is written; without the header the existing id is updated, as items in contract 1. 200 `{collection, artist_items}`.
- **`DELETE /api/collections/<id>/artists/<item_id>`** (body may carry `base_revision`). 200 `{deleted: bool, collection}`. Deleting an id that is not there changes nothing and appends no event.
- **Feed.** Every artist write or delete raises the collection's `revision` and `artist_revision` in the same transaction and appends one `collection` `upsert` event whose payload is the collection object. There is no `artist_item` entity kind.
- **Backup.** A collection with artists carries them in `artists` (the artist item objects). A backup that holds any is `version: 2`; one without is `version: 1` and byte-for-byte as before. Restore accepts both, at most 1,000 artists per collection (they count toward the item limit), and refuses one that names an artist twice. A restored collection's artists are written in the transaction that creates it. `backup_version` in health stays 1: it is the version a client may always send.
- **Provider-identity rekey** (§2.2) rewrites `artist_id` through the transition's artist mappings and `cover_item_id` through every mapping, under the same parent locks as items, for the rekeyed catalogue's artist items and unscoped ones. An artist whose new id is already a member is deleted as the duplicate. Each live collection whose artist items changed gets its revision bumps and one collection upsert event after its item events. A principal with a collision the merge rule cannot resolve is deferred as a whole, items included.
- **Client rules.**
  - Without the capability a client keeps artist items on the device and sends none; it must not send them through the item routes.
  - A client that knows artist items stores each collection's `artist_revision`. When a collection object (feed, snapshot, mutation response) carries a different one, it takes the snapshot's `artist_items` or reads the detail again and replaces its copy for that collection, unless it still has artist edits queued for it; then it reads again once they are acknowledged.
  - Treat an absent `artist_revision` as 0 and an absent `artist_items` as empty.
  - Lumae (CA.4, phones and Lumae Web) sends artist changes without a base revision, so the last write of each artist wins; a queued reorder names every artist it knew and can bring back one another device removed meanwhile. A 404 `collection_not_found` for a collection with artist changes queued is a conflict the listener settles, as for items.

---

## 6. Client rules already relied on

These rules hold against 1.2.5 and **must keep holding** for clients that do not opt in to anything.

1. **An upsert without a valid `edge_profile` deletes the local edge.** A profile upsert (bootstrap row, v2 snapshot row, `/changes` or catch-up `upsert` event, or direct fetch) that has no `edge_profile`, or has one that fails validation or digest verification, **removes** the client's stored edge for that track (Auralscape `publishedProfileRepo.ts:266, 351-388`; *verified in the 2026-09-24 audit*, `docs/audit/2026-09-24/LUMAE_AUDIT_2026-09-24.md`, not checkable from this repo). The server relies on this in three places:
   - **Waveform republish** (P1-1). The published 8-tuple (`sample_rate, duration_ms, ref_lufs, start_ramp, end_ramp, analyzer_ver, profile_schema_ver, media_signature`) is compared at stored precision (`ref_lufs` as float4). An identical completion is a no-op: no head change, no event, edge rows untouched. If the tuple differs and `media_signature` changed (or there was no published row), the server deletes the edge and its job and emits an upsert **without** an edge; the edge upgrade is then scheduled for the new media. If only the waveform changed on the same media, the edge and its job are kept and the upsert **embeds the current edge** (`serialize_profile(..., edge_profile=<edge_join>)`), so clients keep it. The analysis hook also skips admission when the published row is already current (same media fingerprint, analyzer and schema version, not failed).
   - **Rekey.** A provider-identity rekey emits `delete(old)` + `upsert(new)` without an edge (`profile_publication.py:462-503`).
   - **Edge publication** emits a new `upsert` carrying the waveform fields **and** the edge (`edge_profile_store.py:155`).

   K6 (1.3.0, §3.7) is the only exception, and only for clients that opt in: a waveform-only republish then carries `edge_profile_ref` instead of the edge, and the client keeps its matching edge (C-10). Since K6 the journal stores these events with a reference to the edge and the server embeds it again for every other client.
2. **`delete` removes the profile and its edge** (`profile_publication.py:64-77`). From P3-7 (unreleased, ships in 1.3.0) a `delete` can also come from the orphan withdrawal: a published profile whose track the current catalogue generation no longer has (the 1.2.5 upgrade seeded such profiles for tracks 1.2.5 had dropped), withdrawn at install, after each catalogue refresh or by the settings repair. The same repair republishes a current `ready` profile that had no published row with an `upsert` without an edge, like any first publication (rule 1). Both are ordinary events; no client change.
3. **Apply events in `seq` order and advance the cursor atomically with the local write.** An event payload is frozen when it is recorded. A later event for the same track supersedes it.
4. **Handoff between v2 and legacy.** After the v2 catch-up finishes, continue with `GET /api/profiles/changes?cursor=<final catch-up cursor>`.
5. **An edge is valid only for the waveform row's `media_revision` and `track_id`.** Verify `profile_digest` (§4.2) before storing an edge.
6. **Resync triggers.** For profiles, a 410 `bootstrap_required` from `/changes` or legacy bootstrap means bootstrap again. A 410 from v2 means the session is gone: create a new one or fall back to legacy. Treat a 400 "cursor ahead of head" on `/changes` as a resync too (the server lost state).
7. **Authentication** is handled as in §1.2: a 3xx or HTML response means `authentication_required`.
8. **Collections: after a successful write, adopt the item ids the server returns**, because it may have remapped them (§5.3). With contract 2 (K9) the server never remaps a request item; it answers 409 `membership_conflict` instead.

---

## 7. Planned changes (K1–K13)

Copied from plan §2 (K12 and K13 were added here later). **Every server change is additive or opt-in.** Each work package that ships one changes its **Status** to `shipped in <version>`, and updates §2–§6 in the same PR.

| ID | Change | Server WP | Client | Gate | Phase | Status |
|---|---|---|---|---|---|---|
| K1 | Gzip transport for JSON ≥1 KiB | P1-4 | Verify decoding; fix `Content-Length` guards (C-7) | HTTP `Accept-Encoding` (native stacks send it); informational `capabilities.transport.gzip` | 1 | shipped in 1.3.0 (unreleased) |
| K2 | v2 snapshots store an edge *reference* and resolve it at page read. Wire format unchanged, except a row whose edge was replaced after capture arrives without `edge_profile` (the catch-up re-supplies it). | P1-5 | None; already handled | None | 1 | shipped in 1.3.0 (unreleased): snapshot and catch-up rows store `edge_ref`; a row or event whose edge was replaced or withdrawn after capture arrives without `edge_profile`, and the replacing event re-supplies it (§3.5) |
| K3 | v2 sliding expiry: each page extends `expires_at` to at most `created+24h` | P1-6 | Send `expiry_mode:"sliding"`; accept a changing `expires_at` (C-6) | `capabilities.profile_bootstrap.sliding_expiry:true`; create body field | 1 | shipped in 1.3.0 (unreleased): each page or catch-up of a sliding session sets `expires_at` to `LEAST(now()+60 min, created_at+24 h)` and returns it; absolute mode unchanged (§3.5) |
| K4 | `Retry-After` on 429 and 503; truthful `available`; new `auth_enabled` field (the `auth` string is unchanged) | P1-6 | Back off and honour `Retry-After` (C-3) | Always additive (`capabilities.profile_bootstrap.auth_enabled`) | 1 | shipped in 1.3.0 (unreleased): `Retry-After` 1–300 on 429 and 5 on 503; create rate limit 6 per 10 min per (source, caller); release always deletes and answers 200; `available` is a cached probe; `auth_enabled`; UTC timestamps (§1.5, §1.6, §2, §3.5) |
| K5 | Optional create `client_request_id`; a duplicate unclaimed session is replaced, not leaked | P1-6 | Send a UUID per create attempt (C-3) | `capabilities.profile_bootstrap.idempotent_create:true` | 1 | shipped in 1.3.0 (unreleased): a create with the same `client_request_id` replaces the source's unexpired session with that id that has served no page yet, also while it is still capturing (§3.5) |
| K6 | **Edge references in events and pages:** with `edge_refs=1` (query) or `edge_refs:true` (v2 body), an upsert whose edge is unchanged carries `edge_profile_ref:{media_revision, profile_digest}` instead of the full edge. Without the opt-in, the server expands to the full edge exactly as today. | P3-2 | Keep the local edge when digest and revision match; fetch misses through `GET /api/profiles?ids=` (C-10) | `capabilities.profile_stream.edge_refs:true` (new `profile_stream` object) | 3; must ship before P3-1 regeneration | shipped in 1.3.0 (unreleased): `edge_refs=1` on `/profiles/changes` and `edge_refs: true` on v2 create (echoed); only a waveform-only republish that kept its edge is served as `edge_profile_ref`; edge publications, snapshot pages, the legacy bootstrap and `/api/profiles` always carry full edges; without the opt-in responses are byte-identical to pre-K6, except that a `/changes` event whose edge was replaced or removed later carries the edge current for its revision, or none (§3.7) |
| K7 | Compact edge transport (optional): with `edge_compact=1` the server omits the derivable `boundaries`, and the client rebuilds them (§4.4) **before** verifying the unchanged v2 digest | P3-3 | Rebuild, then verify (C-12) | `capabilities.edge_profiles.compact_transport:true` | 3, optional | planned |
| K8 | **Collections feed:** the response adds `epoch`, `head_seq` and `has_more`. 410 `collections_resync_required` is returned **only** when the request echoes `epoch` and it mismatches, or when the cursor is past head. A new snapshot endpoint, **planned path `GET /plugins/lumae_analysis/api/collections/snapshot`** (P3-4 implements exactly this path), returns all of the principal's collections, items and head in one REPEATABLE READ transaction. | P3-4 | Echo the epoch; resync on 410; page by `has_more`/`next_cursor` (C-13) | `capabilities.collections.feed_epoch:true` | 3 | shipped in 1.3.0 (unreleased, P3-4a): every feed 200 adds `epoch`, `head_seq`, `floor_seq` (the head at cutover) and `has_more`; 410 `collections_resync_required` with `reason` `epoch_mismatch` or `cursor_ahead`, **both only when the request echoes `epoch`** (without it a cursor past head stays the empty 200); `GET /api/collections/snapshot` on an owned read-only REPEATABLE READ connection, one at a time per worker; collection mutations bound lock waits to 3 s (503 `collection_busy`, `Retry-After: 5`) and write events as one seq block; restores commit in resumable chunks of at most 2,000 rows (§5.2, §5.2a, §5.3) |
| K9 | **Collections conflicts:** with header `X-Lumae-Collections-Contract: 2`, `idempotency_key_conflict` includes `current`, and a duplicate membership returns 409 `membership_conflict {existing_item_id}` instead of a silent id remap. Create with an existing id returns 409. | P3-4 | Handle both; freeze reorder bodies at enqueue (C-13) | `capabilities.collections.contract:2` | 3 | shipped in 1.3.0 (unreleased, P3-4b): opt-in header `X-Lumae-Collections-Contract: 2`; `idempotency_key_conflict` adds `current` (the collection the key's receipt applied to, as it is now, or `null` for a restore, a pre-1.3.0 receipt or a missing collection); a duplicate membership on item PUT or batch upsert is 409 `membership_conflict` `{item_id, existing_item_id, conflicts, current}` and writes nothing; a create with an existing or deleted id is 409 `collection_exists` / `collection_deleted` with `current`; restores are unchanged; with the header, a shelf mutation `id` reused with another body is 409 `idempotency_key_conflict` (§5.3, §5.4) |
| K10 | Collection items carry `catalog_instance_id` (LUM-013, additive); workbench routes take an explicit catalogue | P3-5 | Store and scope items (C-13) | `capabilities.collections.source_scoped_items:true` | 3 | shipped in 1.3.0 (unreleased, P3-5a): items carry `catalog_instance_id` (string or `null`) in routes, feed payloads, snapshot and backups; membership is unique per catalogue; workbench reads take `catalog_instance_id`, default to the only active source, and answer 400 `catalog_instance_required` with several (§5.1, §5.1a) |
| K12 | **Create adoption:** a create with a known `client_request_id` adopts the ready, never-paged capture of its own earlier create (or waits up to 5 s for that capture, then 503) instead of capturing again | 1.3.4 | Retry an unanswered create once with the same id; keep the id on 429/503; otherwise fall back to legacy (PS.1) | `capabilities.profile_bootstrap.create_adoption:true` | 4 | shipped in 1.3.4 |
| K11 | Profiles may carry `analyzer_ver:2` (BS.1770-4 `ref_lufs` and new ramps) | P3-1 | Accept v1 and v2; normalise by version (C-11) | `capabilities.lumae_analysis_profiles.analyzer_versions:[1,2]`, `loudness_method:"bs1770-4"` (**new health key**; see §9 item 1) | 3 | **superseded by K13** (Auralscape D11, 2026-10-14): no analyzer v2; `ref_lufs` and the ramps keep their v1 meaning and `analyzer_ver` stays 1 |
| K13 | **Loudness stream:** BS.1770-4 track and album loudness (integrated, true peak, sample peak, loudness range, maximum short-term and momentary) in a new stream with a keyset bootstrap and a change journal; never in catalogue entities, profile rows or edge payloads | LN.4 | Auralscape LN.5 (phone), Lumae Radio LN.R2 | `sync_contract.streams.loudness`; `capabilities.loudness` | — | planned for 1.8.0 (unreleased): contract §3.9 |

**Unchanged by design:**
- v2 `page_size` stays client-chosen (1–500). Byte-sized pages are a client choice: use `page_size` about 50 when edges are present.
- The legacy bootstrap `limit` (1–500) and the `/changes` `limit` (1–1000) also stay client-chosen.

---

## 8. Compatibility rules

1. **Additive or opt-in only.** An unchanged client keeps working against every new plugin, and a new client keeps working against 1.2.5 and 1.3.0. No field is removed or renamed, and no existing status code changes meaning for a request that has not opted in.
2. **Capability-gated.** A client enables new behaviour **only** when a health capability flag (§2, §7) is present and truthy, or when it sends an explicit request field or header. A missing key means "not supported".
3. **Opt-in signals are safe against old servers.** 1.2.5 ignores unknown query parameters (`edge_refs`, `edge_compact`, `epoch`, `edge_schema`), unknown body fields (`expiry_mode`, `client_request_id`, `edge_refs`, `edge_schema`) and unknown headers (`X-Lumae-Collections-Contract`) (§1.3). The one exception: **never send `page_size` on v2 page/catchup/release** (400). Even so, a client must not *assume* a behaviour because it sent the signal. It checks the capability first, and the response shape second.
4. **Default output is frozen.** Without an opt-in, a newer server emits byte-for-byte the same shape as today, apart from additive keys. This includes full `edge_profile` expansion, `boundaries`, and the collection feed shape. The one content difference is K2/K6's: an event or snapshot row whose edge was replaced or removed after it was recorded carries the current edge of its revision (`/profiles/changes`) or none (v2), and the replacing event follows (§3.5, §3.7).
5. **New keys and values.** Clients ignore unknown JSON keys, unknown capability keys and unknown `features` entries. Enum-like values (`operation`, `entity_kind`, error codes) may gain members only behind a gate.
6. **Versions.** `schema_version` or `protocol_version` changes only for a breaking change, and a breaking change needs a new route or a new gated protocol, never an in-place change. `analyzer_ver` can take new values only behind K11, which K13 superseded: it stays 1. A change to the loudness measurement bumps the loudness items' `version` (§3.9), never `analyzer_ver`.
7. **Every contract WP** updates this file (§2–§7 and the K status) in the same PR, with tests that pin the old default behaviour.

---

## 9. Code-versus-plan notes

The code wins. Each item names the WP expected to act on it.

1. **K11 gate location.** `lumae_analysis_profiles` exists only in `plugin.json` (manifest capabilities). **Health has no such key.** P3-1 must add a new `capabilities.lumae_analysis_profiles` object to `/api/health` (additive) for the gate in plan §2/H.3 to work. Until then the analyzer version is visible only as top-level `analyzer_version` and `sync_contract.streams.profiles.analyzer_version`. **Superseded (K13, 2026-10-14):** P3-1 will not ship, so no such key is added; loudness has its own stream and capability (§3.9).
2. **New capability objects.** `capabilities.transport` (K1) and `capabilities.profile_stream` (K6) do not exist in 1.2.5. They are new objects, not new fields on existing ones. P1-4 added `capabilities.transport: {gzip: true}` in 1.3.0 (unreleased); P3-2 added `capabilities.profile_stream: {edge_refs: true}` in 1.3.0 (unreleased).
3. **The v2 bootstrap has no 404 or 409.** The only statuses are 200/400/410/413/429/503 (§3.5). A 404 means the route is missing.
4. **The v2 session is absolute (60 minutes)**, hard-coded in SQL (`profile_bootstrap.py:245`); `SESSION_MINUTES` is unused. Release of an expired or stale session answers 410 and **leaves the row in place**, so it holds one of the 4 per-source slots until it expires (audit AUD-11). K5 alone does not fix this; P1-6 should. **Fixed in 1.3.0 (P1-6):** `SESSION_MINUTES` is the one lifetime constant for absolute and sliding (K3) sessions; release deletes expired and stale rows and answers 200; stale rows never count toward the slots (§3.5).
5. **`profile_bootstrap.available`** is `bool(DATABASE_URL)`, not a probe; `auth` is constant even when `AUTH_ENABLED=false` (K4). **Fixed in 1.3.0 (P1-6):** `available` is a cached probe of the migrated tables on the plugin's own connection, and `auth_enabled` reports the live setting; `auth` is unchanged (§2).
6. **Cursor ahead of head** on `/profiles/changes` is **400 `invalid_cursor`**, not 410. The collections feed returns an empty 200 in the same case. K8 makes collections answer 410 (`cursor_ahead`), but **only when the request echoes `epoch`** (1.3.0, P3-4a): the plan says "or when the cursor is past head" without the echo, which would change the status an unchanged client gets (§8 rule 1). Profiles are unchanged.
7. **The boundaries formula** in plan K7 (`source.sample_rate` + `source.decoded_frames`) and in C-12 (`origin_frame`/`covered_frames`) are equivalent. Both were verified against `edge_profiles.py:146-152` and the golden fixture. §4.4 is the exact statement. `rate` is the **source** rate, not the 48 kHz measurement rate.
8. **Payloads differ by path.**
   - Fixed for new events by P1-1: every path emits float4 `ref_lufs` and the same serializer (§3.4).
   - Events recorded by 1.2.5 and still in the journal carry float64 `ref_lufs` and went through the `catalog.canonical_json` sanitizer (NFC, trim, `""`→`null`).
   - Clients should keep comparing `ref_lufs` with a tolerance and treating `null` ramps like empty ramps, for 1.2.5 servers and old journal entries.
   - Rows published with a bare `media_fp` signature (no `catalog-media:` prefix) are not "current" for the analysis hook and compare as changed media, so after the upgrade each such row is re-analysed once and loses its edge once (the edge upgrade is then rescheduled for the prefixed signature).
9. **Profile journal retention** is a fixed 50,000 events per publication, but `max(1000, 2×count)` in maintenance compaction. At 94k profiles, publication-time compaction is the binding limit. P1-2 replaces both with one persisted limit of at least 50k and 2× the library (§3.4).
10. **`/api/profiles` silently truncates `ids` to 500.** K6 clients fetching misses must batch ≤500 ids and must not treat an unlisted id as "missing". The stock host's request-line limit (4,094 bytes, gunicorn's default) binds first with real ids: about 150 ids of 22 characters per request (§3.2, §3.7).
11. **Timestamps** mix zone-less (`analyzed_at`) and offset (`expires_at`, `created_at`) forms (§1.6). The audit's "`expires_at` is non-UTC on a non-UTC server" is confirmed. **1.3.0 (P1-6):** the profile and v2 `TIMESTAMPTZ` fields are always UTC with `Z`; `analyzed_at` stays zone-less by design, and collection timestamps are unchanged (§1.6).
12. **Collections today** (the baseline for K8/K9):
    - creating an existing id returns 201 with the existing (or `null`) collection and no event;
    - a duplicate membership silently remaps the item id;
    - `idempotency_key_conflict` has no `current`;
    - 1.3.0 K9 (P3-4b) changes the three items above, but only for requests that send `X-Lumae-Collections-Contract: 2` (§5.3);
    - the feed has no epoch in the response (an epoch exists internally in `collection_feed_state`; 1.3.0 K8 returns it, §5.2);
    - journal and receipts are never compacted; **1.3.0 (F2)** bounds the receipts and stale restore progress (§5.3), the journal still is not.
13. **Shelves idempotency** is keyed by mutation `id` only, with no body fingerprint. This is not covered by K1–K11; it is recorded here for completeness. **1.3.0 (P3-4b):** receipts bind the body fingerprint, and the plan puts the check behind the K9 header: with `X-Lumae-Collections-Contract: 2` another body under the same `id` is 409 `idempotency_key_conflict`; without it the 1.2.5 replay stays (§5.4).
