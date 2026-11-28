# TASKS — FrostGuard Cargo Security & Thermal Incident Pipeline

> Persistent task tracker. Status values: **NOT_STARTED** · **IN_PROGRESS** ·
> **IMPLEMENTED** (code written, not yet verified by a real run) ·
> **VERIFIED** (real command output captured) · **BLOCKED**.

Last updated: see git history.

---

## Phase 1 — Core streaming pipeline

| # | Task | Status | Notes |
|---|------|--------|-------|
| 1 | Environment config loader with fail-fast validation (`src/config.py`) | IMPLEMENTED | Cross-field rules: SASL, thermal thresholds, retry delays |
| 2 | Domain models & validation (`src/models.py`) | IMPLEMENTED | `TelemetryEvent.from_dict` raises `TelemetryError` |
| 3 | Deterministic rules engine (`src/rules.py`) | IMPLEMENTED | Pure functions; illustrative thermal exposure |
| 4 | In-memory state store (`src/state.py`) | IMPLEMENTED | RLock-guarded; not persisted (documented) |
| 5 | Event processor pipeline (`src/processor.py`) | IMPLEMENTED | at-least-once; DLQ routing |
| 6 | Custom Kafka connector (`src/connector.py`) | IMPLEMENTED | SASL_PLAINTEXT/SCRAM-SHA-512; retry + backoff |
| 7 | Entrypoint, health signal, SIGTERM (`src/main.py`) | IMPLEMENTED | Exit codes 0/2/3/4 |
| 8 | Synthetic fixtures (`fixtures/*.json`) | IMPLEMENTED | 9 scenarios |
| 9 | Environment contract (`env_variables.json`, `.env.example`) | IMPLEMENTED | 23 variables |
| 10 | Container build (`Dockerfile`) | IMPLEMENTED | Non-root UID 10001 |

## Phase 1 — Unit tests (this task)

| # | Task | Status | Notes |
|---|------|--------|-------|
| 11 | `tests/test_config.py` | IMPLEMENTED | Env loading + fail-fast + cross-field + type coercion |
| 12 | `tests/test_models.py` | IMPLEMENTED | Validation + enums + Incident + ProcessingResult |
| 13 | `tests/test_rules.py` | IMPLEMENTED | Signals, risk, exposure, combined, recovery |
| 14 | `tests/test_state.py` | IMPLEMENTED | Dedupe, ordering, merge, closure, threads |
| 15 | `tests/test_processor.py` | IMPLEMENTED | Fixture-driven end-to-end + parse + DLQ payloads |
| 16 | `tests/test_connector.py` | IMPLEMENTED | Config builders, retry policy, verify gate, mocked client |
| 17 | Run full suite & capture real output | VERIFIED | 183 passed / 0 failed, exit 0 (`verification-results.xml`) |
| 18 | Persist verification evidence (`VERIFICATION.md`) | VERIFIED | Real counts recorded in §4 |

## Project documentation

| # | Task | Status | Notes |
|---|------|--------|-------|
| 19 | `README.md` | IMPLEMENTED | Overview + contracts |
| 20 | `walkthrough.md` | IMPLEMENTED | Design walkthrough |
| 21 | `FILESYSTEM.md` | DONE | Refreshed: tests now present, not pending |
| 22 | `TASKS.md` | DONE | This file — persistent task tracker |
| 23 | `VERIFICATION.md` | VERIFIED | Real evidence only; counts captured |
| 24 | `AGENTS.md` | DONE | Agent-facing project guide |
| 25 | `PROJECT_CONTEXT.md` | DONE | Distilled context snapshot |

## Optional tooling

| # | Task | Status | Notes |
|---|------|--------|-------|
| 26 | Install / confirm Graphify | DONE | `.graphify-venv/bin/graphify 0.9.122` present |
| 27 | Refresh Graphify analysis of final tree | DONE | `--code-only`: 630 nodes, 1469 edges, 30 communities |

## Phase 2 — Missing-feature completion

| # | Task | Status | Notes |
|---|------|--------|-------|
| 28 | Cross-event security + thermal correlation (`src/rules.py`) | IMPLEMENTED | `build_correlated_incident` |
| 29 | Recovery cooldown & lifecycle (`src/state.py`, `src/processor.py`) | IMPLEMENTED | `INCIDENT_RECOVERY_COOLDOWN_SECONDS` now enforced |
| 30 | Separate state per vehicle **and** shipment (`src/state.py`, `src/models.py`) | IMPLEMENTED | `shipment_key` dimension |
| 31 | Continuous enriched status output incl. healthy vehicles (`src/processor.py`, `src/connector.py`) | IMPLEMENTED | New `KAFKA_STATUS_TOPIC` + `StatusRecord` |
| 32 | Kafka delivery confirmation before offset commit (`src/connector.py`, `src/main.py`) | IMPLEMENTED | delivery-report gate |
| 33 | Safe retry without incorrect dup suppression / skipped offsets (`src/state.py`, `src/processor.py`) | IMPLEMENTED | two-phase `defer`/`confirm`/`release` |
| 34 | New fixtures | IMPLEMENTED | healthy_status, shipment_separation, recovery_cooldown, cross_event_correlation |
| 35 | New/updated unit tests | IMPLEMENTED | state/processor/connector/models/config/rules |
| 36 | Env contract + docs sync | IMPLEMENTED | `KAFKA_STATUS_TOPIC`, `SHIPMENT_KEY_FIELD`; README/CONTEXT/AGENTS/CONTRACT |
| 37 | `tests/test_main.py` — commit gating & offset safety | VERIFIED | 20 tests; Kafka mocked |
| 38 | `tests/test_geofence.py` — Haversine + zone parsing/index | VERIFIED | 33 tests; pure |
| 39 | Simulator schema-compatibility tests (`test_models.py`) | VERIFIED | 4 tests |
| 40 | Full suite re-run (`compileall` + collect + verbose) | VERIFIED | 277 passed, exit 0 |
| 41 | Graphify code-only refresh | VERIFIED | 630 nodes, 1469 edges, 30 communities |
| 42 | Docs refresh (AGENTS/CONTEXT/TASKS/VERIFICATION) | VERIFIED | counts + module tables updated |

---

## Outstanding / blocked

- **Verification (tasks 17, 40) is VERIFIED** — the unit suite ran green
  (**277 passed, exit 0**) and the counts are recorded in `VERIFICATION.md` §4.
- **Kafka broker confirmation is NOT CONFIRMED.** The app's
  `verify_broker_and_topics()` gate has only been exercised against a mocked
  admin client. **Unit tests mock Kafka — they are NOT evidence of successful
  Kafka integration.** Supply real broker + SASL details to confirm.
- **Deployment is explicitly ON HOLD**: do not publish/deploy until the Kafka
  connection details are provided and verified.

## Next recommended action

1. Provide the verified Kafka connection details (bootstrap servers, SASL
   username/password, topic names) so `verify_broker_and_topics()` can be run
   against the real broker.
2. Optionally re-run Graphify with an LLM key to include the 9 doc files.
3. Once the broker is confirmed, proceed to deployment.
