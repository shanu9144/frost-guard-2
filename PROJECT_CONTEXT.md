# PROJECT_CONTEXT.md — Distilled context snapshot

A compact, self-contained brief so any agent or contributor can get productive
without re-reading the whole repo. Pair with `README.md` (overview),
`walkthrough.md` (design), and `VERIFICATION.md` (evidence).

---

## 1. Identity

| Field | Value |
|-------|-------|
| Project | FrostGuard — Cargo Security & Thermal Incident Pipeline |
| Phase | Phase 1 — core streaming pipeline + unit suite |
| Language | Python 3.11+ |
| Runtime dep | `confluent-kafka` |
| Test dep | `pytest` |
| Repo root | `/home/condense/workspace` |
| Entrypoint | `python -m src.main` |

---

## 2. Purpose

Consume container/vehicle telemetry from Kafka, apply deterministic rules to
classify **security** and **thermal** incidents, suppress duplicates, track
incidents in memory, and publish incidents + a dead-letter stream.

---

## 3. Component map

| File | Responsibility |
|------|----------------|
| `src/config.py` | Env → frozen `Settings`; fail-fast (all errors at once); cross-field rules |
| `src/models.py` | `TelemetryEvent` (+ `from_dict` validation, `shipment_key`), `Incident`, `StatusRecord`, `IncidentType`, `RiskLevel`, `ProcessingResult` |
| `src/rules.py` | Pure signal detection, risk classification, thermal exposure, incident building, cross-event correlation, recovery |
| `src/state.py` | Thread-safe in-memory store: two-phase dedupe, per-`vehicle:shipment` ordering, incident merge/close, recovery cooldown |
| `src/processor.py` | Per-event orchestration: parse → dedupe → order → rules → correlate → state → payloads + status |
| `src/connector.py` | Custom Kafka connector: configs, retry+backoff, delivery confirmation, broker/topic verify gate, commit |
| `src/geofence.py` | Haversine circular geofences: `parse_zones`, `GeofenceZone`, `GeofenceIndex` (pure) |
| `src/main.py` | Lifecycle: logging, config load, verify, poll loop, SIGTERM, health signal |
| `tests/` | 8 pytest modules, 277 tests, Kafka mocked |
| `fixtures/` | 13 JSON scenarios with `expected` blocks |

---

## 4. Behavioural contract

- **Incident types:** `UNAUTHORIZED_VEHICLE_MOVEMENT`, `SUSPICIOUS_CARGO_ACCESS`,
  `REFRIGERATION_FAILURE`, `COMBINED_CARGO_SECURITY_AND_THERMAL_INCIDENT`,
  `INCIDENT_RECOVERY`.
- **Risk order:** `LOW < MEDIUM < HIGH < CRITICAL` (highest wins, never downgraded).
- **Delivery semantics:** at-least-once with **confirmed publish** — offsets
  commit only after every incident/status record is acknowledged; a failed
  publish rolls back pending suppression and leaves the offset uncommitted.
- **Duplicate suppression:** two-phase (pending while in flight → committed on
  confirmation); scoped by `event_id`.
- **State:** separate per `vehicle_id` + `shipment_id` (falls back to
  `container_id`, then `__vehicle__:<id>`).
- **Recovery cooldown:** incidents close only after
  `INCIDENT_RECOVERY_COOLDOWN_SECONDS` of continuous nominal telemetry.
- **Cross-event correlation:** a security incident and a thermal incident open
  for the same shipment escalate to a combined CRITICAL incident.
- **Status output:** an enriched status record is emitted for **every** valid
  event (healthy vehicles included) to `KAFKA_STATUS_TOPIC`.
- **Invalid records:** never raise; routed to the DLQ with a truncated raw preview.
- **Out-of-order records:** flagged; contribute evidence but do not widen windows.
- **Exit codes:** `0` clean stop · `2` config error · `3` unverified broker/topics · `4` missing Kafka client.

---

## 5. Configuration contract

- Source of truth: `env_variables.json` (26 variables). Human copy: `.env.example`.
- Types allowed: `String` | `Integer` | `Float` | `Boolean` | `Password`.
- Names: UPPER_SNAKE_CASE. Secrets (SASL password) are `Password` type.
- Cross-field rules: SASL credentials required when SASL enabled; critical temp
  threshold > high threshold; retry max delay ≥ base delay.
- **Nothing is hardcoded** — broker, credentials and topics all come from env.
- Assigned topics: `x0-team_frostguard.telemetry.v2` (input),
  `x0-team_frostguard.status`, `x0-team_frostguard.incidents`,
  `x0-team_frostguard.dlq`; group `x0-team_frostguard-correlator`.

---

## 6. Verification state (as of 2026-11-28)

| Check | Status |
|-------|--------|
| Unit suite | **VERIFIED** — 277 passed, 0 failed, exit 0 (`verification-results.xml`) |
| Broker/topics confirmed | **NOT CONFIRMED** — awaiting real Kafka details |
| Deployment | **ON HOLD** |

Command: `.venv/bin/python -m pytest tests/ -v --tb=short --junitxml=verification-results.xml`
(bare `python` has no pytest in this environment — use the venv).

---

## 7. Known limitations (do not overstate capabilities)

- State is **in-memory / non-persistent** — lost on restart; no cross-replica coordination.
- `thermal_exposure` is **illustrative** degree-seconds, not a validated prediction.
- **At-least-once**, not exactly-once.
- Broker connectivity only ever exercised against a **mocked** admin client.
- Graphify doc extraction needs an LLM key; the code-only graph was refreshed.

---

## 8. Guardrails

- Do not publish/deploy until the user supplies verified Kafka connection details.
- Do not fabricate test results — `VERIFICATION.md` is real evidence only.
- Do not bypass the broker-verification gate or auto-create Kafka resources.
- Keep `rules.py` pure and `env_variables.json` in sync with any config change.
