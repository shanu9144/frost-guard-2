# Project Filesystem — Cargo Security & Thermal Incident Detection Pipeline

Phase 1 of a container-cargo security and cold-chain monitoring pipeline. It
consumes vehicle/container telemetry from Kafka, applies deterministic rules to
classify security and thermal incidents, suppresses duplicates, tracks incident
state in memory, and publishes incidents plus a dead-letter stream.

**Stack:** Python 3.11 · Kafka (confluent-kafka) · Docker
**Status:** Phase 1 — core streaming pipeline only. FastAPI, React and runtime
AI explanations are explicitly out of scope for this phase.

---

## 1. Directory tree

```
/home/condense/workspace/
├── .env.example                    # Template for local env vars (no secrets)
├── .gitignore                      # Python/editor/runtime ignore rules
├── Dockerfile                      # Container build + entrypoint
├── README.md                       # Project overview + contracts
├── walkthrough.md                  # Design walkthrough
├── AGENTS.md                       # Agent-facing guide
├── PROJECT_CONTEXT.md              # Distilled context snapshot
├── env_variables.json              # Documented environment-variable contract
├── requirements.txt                # Runtime + test dependencies
├── pytest.ini                      # Pytest config (markers, discovery)
├── verification-results.xml        # JUnit XML from the latest test run
│
├── src/                            # Application source
│   ├── __init__.py                 # Package marker, version
│   ├── config.py                   # Env loading + fail-fast validation
│   ├── models.py                   # Domain models & enums
│   ├── rules.py                    # Classification, risk scoring, exposure
│   ├── state.py                    # In-memory incident state + dedupe
│   ├── processor.py                # Per-event pipeline orchestration
│   ├── connector.py                # Custom Kafka connector (delivery-confirmed)
│   └── main.py                     # Entrypoint, health signal, SIGTERM
│
├── fixtures/                       # Reproducible synthetic test events
│   ├── normal_transit.json
│   ├── authorized_delivery.json
│   ├── unauthorized_movement.json
│   ├── suspicious_cargo_access.json
│   ├── refrigeration_failure.json
│   ├── combined_incident.json
│   ├── incident_recovery.json
│   ├── repeated_out_of_order.json
│   ├── invalid_telemetry.json
│   ├── healthy_status_emission.json
│   ├── shipment_separation.json
│   ├── recovery_cooldown.json
│   └── cross_event_correlation.json
│
└── tests/                          # Unit tests (Kafka mocked; 277 passing)
    ├── __init__.py
    ├── conftest.py                 # Shared fixtures + make_env/FakeMessage
    ├── test_config.py
    ├── test_models.py
    ├── test_rules.py
    ├── test_state.py
    ├── test_processor.py
    ├── test_connector.py
    ├── test_geofence.py
    └── test_main.py
```

---

## 2. Root-level files

| File | Purpose | Notes |
|---|---|---|
| `env_variables.json` | Authoritative environment-variable contract. Declares name, type, mandatory flag, default and description for every variable the code reads. | Enforced by the platform at deploy time. 23 variables declared. |
| `.env.example` | Human-readable companion to the above, for local runs and `docker run --env-file`. | Contains **no** real credentials. Empty values mean "mandatory, must be supplied". |
| `requirements.txt` | Dependency manifest. `confluent-kafka` (runtime) and `pytest` (tests). | Pinned to compatible minor ranges for reproducible container builds. |
| `Dockerfile` | Single-stage build on `python:3.11-slim`. Installs deps, copies `src/` and `fixtures/`, runs as non-root UID 10001. | No volumes, no local config files — config comes entirely from the environment. |
| `.gitignore` | Ignores bytecode, virtualenvs, `.env`, caches, logs. | Deliberately does **not** ignore `requirements.txt` — the project would not build without it. |

---

## 3. `src/` — application source

### `__init__.py`
Package marker. Holds `__version__` and documents the Phase 1 scope boundary.

### `config.py` — configuration
Loads and validates all settings from the environment and exposes a frozen
`Settings` dataclass. Raises `ConfigError` listing **every** missing or invalid
value at once, so a misconfigured pod fails fast with actionable output instead
of failing on the first variable.

Cross-field validation performed:
- SASL credentials required when the security protocol enables SASL.
- `THERMAL_CRITICAL_THRESHOLD_C` must exceed `THERMAL_HIGH_THRESHOLD_C`.
- `RETRY_MAX_DELAY_SECONDS` must be ≥ `RETRY_BASE_DELAY_SECONDS`.

### `models.py` — domain model
- `TelemetryEvent` — a validated telemetry reading, with `from_dict()`
  performing all structural and range validation (raises `TelemetryError`).
- `Incident` — a tracked incident: type, risk level, evidence tags, contributing
  event ids, illustrative thermal exposure, status (`OPEN` / `RECOVERED`).
- `IncidentType` enum — `UNAUTHORIZED_VEHICLE_MOVEMENT`,
  `SUSPICIOUS_CARGO_ACCESS`, `REFRIGERATION_FAILURE`,
  `COMBINED_CARGO_SECURITY_AND_THERMAL_INCIDENT`, `INCIDENT_RECOVERY`.
- `RiskLevel` enum — `LOW` → `MEDIUM` → `HIGH` → `CRITICAL`, ordered, with a
  `highest()` helper.
- `ProcessingResult` — outcome of processing one event (incidents, duplicate
  flag, out-of-order flag, error).

### `rules.py` — detection logic (pure functions)
No I/O, no clocks, no global state — fully unit-testable and reproducible from
fixtures.

- `detect_signals()` — derives unauthorized movement (unapproved movement, or
  movement outside every allowed geofence), cargo access (door open) and the
  matching evidence tags.
- `classify_risk()` — maps signals to a risk level: unauthorized movement +
  cargo access → `CRITICAL`; unauthorized movement alone → `HIGH`; cargo access
  alone → `MEDIUM`; temperature ≥ critical → `CRITICAL`; ≥ high → `HIGH`.
- `compute_thermal_exposure()` — accumulates `alpha × (temp − threshold) × Δt`
  while above the high threshold.
- `build_incidents()` — emits one or more incidents from a single event,
  including the combined cargo+thermal incident when both conditions hold.
- `is_recovery()` / `build_recovery_incident()` — detect a return to nominal
  operation and produce the recovery marker.

> ⚠️ `thermal_exposure` is an **illustrative** degree-seconds figure. It is not
> a validated cargo spoilage or cold-chain risk prediction.

### `state.py` — in-memory state store
Thread-safe (`RLock`) store holding:
- the duplicate-suppression window — an `OrderedDict` of seen `event_id`s with
  LRU eviction bounded by `DUPLICATE_WINDOW_SIZE`;
- per-vehicle sequence/timestamp watermarks used to detect out-of-order events;
- open and recovered incidents, keyed by `vehicle_id:incident_type`.

Merging an incident extends `last_seen`, unions evidence and event ids, keeps
the highest risk level, and never rewinds the exposure figure.

> ⚠️ **State is not persisted.** All open incidents, watermarks and the dedupe
> window are lost on restart, and there is no cross-replica coordination.

### `processor.py` — pipeline orchestration
Transport-agnostic. `EventProcessor.parse()` decodes bytes/str/dict into a
validated event; `process()` runs parse → duplicate check → ordering watermark →
rule evaluation → state upsert → recovery detection. Invalid records never
raise — they return a failed result so the caller can route them to the DLQ and
keep the stream moving.

Also builds the serialised incident payload and the DLQ payload (which includes
a truncated raw preview and the source topic).

**Delivery semantics: at-least-once.** Offsets commit only after processing
succeeds or the record is safely on the DLQ; redelivery is absorbed by the
duplicate window.

### `connector.py` — custom Kafka connector
Wraps a `confluent-kafka` `Consumer` and `Producer`.
- Builds client configs from `Settings` only — no hardcoded brokers, credentials
  or topics.
- SASL defaults to `SASL_PLAINTEXT` / `SCRAM-SHA-512`.
- `verify_broker_and_topics()` is a deliberate **gate**: it confirms broker
  reachability and that all three assigned topics exist. The pipeline refuses
  to start otherwise, so no Kafka resources are created against an unverified
  broker or topic prefix.
- `RetryPolicy` implements exponential backoff with a hard cap and is used for
  producer sends.
- `commit()` performs manual synchronous offset commit.

### `main.py` — entrypoint
- Configures structured JSON logging to stdout.
- Loads settings; exits `2` on config error.
- Verifies broker + topics; exits `3` if unverified.
- Builds the connector; exits `4` if the Kafka client is unavailable.
- Installs `SIGTERM`/`SIGINT` handlers, runs the poll loop, then clears the
  health file, flushes the producer and closes the consumer.
- `HealthSignal` touches `HEALTH_FILE_PATH` for Kubernetes liveness/readiness
  probes.

Exit codes: `0` clean stop · `2` config error · `3` unverified broker/topics ·
`4` missing Kafka client.

---

## 4. `fixtures/` — synthetic test data

Reproducible JSON fixtures, each with an `events` array and an `expected`
block that the tests assert against.

| Fixture | Scenario | Expected outcome |
|---|---|---|
| `normal_transit.json` | Authorized movement, cold chain nominal, doors closed | No incidents |
| `authorized_delivery.json` | Door open while stationary at an approved dock | `SUSPICIOUS_CARGO_ACCESS`, `MEDIUM` |
| `unauthorized_movement.json` | Movement with `movement_authorized=false` | `UNAUTHORIZED_VEHICLE_MOVEMENT`, `HIGH` |
| `suspicious_cargo_access.json` | Door open while moving unauthorized, outside geofence | `UNAUTHORIZED_VEHICLE_MOVEMENT` + `SUSPICIOUS_CARGO_ACCESS`, `CRITICAL` |
| `refrigeration_failure.json` | Temperature climbs 3.0 → 9.5 → 13.2 °C | `REFRIGERATION_FAILURE`, `CRITICAL`, positive exposure |
| `combined_incident.json` | Door open + unauthorized movement + 14.4 °C | All four types incl. `COMBINED_CARGO_SECURITY_AND_THERMAL_INCIDENT`, `CRITICAL` |
| `incident_recovery.json` | Incident followed by nominal telemetry | All open incidents closed, `INCIDENT_RECOVERY` marker |
| `repeated_out_of_order.json` | Duplicate event, then a regressed sequence | Duplicate suppressed, out-of-order flagged |
| `invalid_telemetry.json` | Malformed JSON, missing/negative fields, out-of-range temp, null payload | All rejected and routed to the DLQ |

---

## 5. `tests/` — unit tests

Six pytest modules, **183 tests, all passing** (Kafka mocked; no broker needed).
Verified with `.venv/bin/python -m pytest tests/ -v --tb=short --junitxml=verification-results.xml`
→ `183 passed`, exit code `0`. See `VERIFICATION.md` §4.

- `conftest.py` — shared fixtures: `settings`, `env_factory` (`make_env`),
  `fixture_loader`, `FakeMessage`. Every external dependency is mocked.
- `test_config.py` — env loading, fail-fast (all errors at once), type coercion,
  cross-field rules (SASL, thresholds, retry delays), frozen `Settings`.
- `test_models.py` — `TelemetryEvent.from_dict` validation, boundary/range
  checks, `RiskLevel` ordering, `Incident` serialisation, `ProcessingResult`.
- `test_rules.py` — thermal-exposure accumulation, risk classification per
  signal combination, signal detection, combined-incident emission, recovery.
- `test_state.py` — dedupe + LRU eviction, ordering watermarks, incident
  merge/close semantics, snapshot/reset, concurrent thread safety.
- `test_processor.py` — fixture-driven end-to-end runs, `parse()` variants,
  processor-level dedupe, incident/DLQ payload builders.
- `test_connector.py` — client config builders, `RetryPolicy` backoff,
  broker-verification gate, mocked `KafkaConnector` (publish/close idempotency).

Run with: `python -m pytest tests/ -v --tb=short --junitxml=verification-results.xml`

---

## 6. Not yet present (deliberately)

- `README.md` and `walkthrough.md` — to be written.
- No FastAPI, React or AI-explanation code — Phase 2+.
- No Kubernetes manifests, Helm charts or topic-provisioning resources —
  deployment configuration is handled by the platform, and Kafka resources must
  not be created until the broker connection and assigned topic prefix are
  verified.

---

## 7. Environment variables (summary)

23 variables, all declared in `env_variables.json`.

| Group | Variables |
|---|---|
| Kafka connection | `KAFKA_BOOTSTRAP_SERVERS`*, `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_USERNAME`*, `KAFKA_SASL_PASSWORD`*, `KAFKA_CLIENT_ID` |
| Topics & consumer | `KAFKA_INPUT_TOPIC`*, `KAFKA_INCIDENT_TOPIC`*, `KAFKA_DLQ_TOPIC`*, `KAFKA_CONSUMER_GROUP_ID`*, `KAFKA_AUTO_OFFSET_RESET`, `KAFKA_ENABLE_AUTO_COMMIT` |
| Reliability | `MAX_RETRIES`, `RETRY_BASE_DELAY_SECONDS`, `RETRY_MAX_DELAY_SECONDS`, `DUPLICATE_WINDOW_SIZE` |
| Detection thresholds | `THERMAL_HIGH_THRESHOLD_C`, `THERMAL_CRITICAL_THRESHOLD_C`, `THERMAL_EXPOSURE_ALPHA`, `ALLOWED_GEOFENCE_IDS` |
| Operational | `HEALTH_FILE_PATH`, `LOG_LEVEL`, `UNAUTHORIZED_MOVEMENT_GRACE_SECONDS`, `INCIDENT_RECOVERY_COOLDOWN_SECONDS` |

`*` = mandatory, no default.

---

## 8. Known limitations

1. **In-memory incident state is lost when the application restarts.** There is
   no persistence layer in Phase 1 — restarting the pod discards all open
   incidents, sequence watermarks and the duplicate-suppression window.
2. **Thermal exposure values are illustrative, not validated cargo spoilage
   predictions.** They integrate time-above-threshold temperature with an
   arbitrary weighting and must not be used for quality, regulatory or
   commercial decisions.
3. Delivery is **at-least-once**; downstream consumers must be idempotent.
4. `UNAUTHORIZED_MOVEMENT_GRACE_SECONDS` and
   `INCIDENT_RECOVERY_COOLDOWN_SECONDS` are declared in the contract but are not
   yet applied by the Phase 1 rules engine.
