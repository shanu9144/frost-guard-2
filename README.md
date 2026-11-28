# FrostGuard — Cargo Security & Thermal Incident Pipeline

Phase 1 of a container-cargo security and cold-chain monitoring pipeline. It
consumes vehicle/container telemetry from Kafka, applies deterministic rules to
classify **security** (unauthorized movement, cargo access) and **thermal**
(refrigeration failure) incidents, suppresses duplicates, tracks incident state
in memory, and publishes incidents plus a dead-letter stream.

**Stack:** Python 3.11+ · Kafka (`confluent-kafka`) · Docker
**Status:** Phase 1 — core streaming pipeline + unit suite. FastAPI, React and
runtime AI explanations are explicitly out of scope for this phase.

---

## 1. What it does

```
                 ┌──────────────────────────────────────────────────────────┐
   telemetry     │  EventProcessor                                          │
  ───────────►   │  parse ─► dedupe ─► ordering ─► rules ─► state ─► emit    │  ──► incidents topic
 (Kafka topic)   │      │                                                   │
                 │      └── invalid ─────────────────────────────────────────┼──► DLQ topic
                 └──────────────────────────────────────────────────────────┘
```

1. **Parse** — decode bytes/str/dict into a validated `TelemetryEvent`.
2. **Dedupe** — drop `event_id`s already seen within the suppression window
   (two-phase: pending while in flight, committed once delivery is confirmed).
3. **Ordering** — track a per-vehicle **and per-shipment** sequence/timestamp
   watermark; flag out-of-order events (they contribute evidence but never
   escalate windows).
4. **Rules** — pure functions derive signals, risk level and illustrative
   thermal exposure, then build one or more incidents. A cargo-security
   incident and a thermal incident open for the **same shipment** are
   correlated (even across separate events) into a combined CRITICAL incident.
5. **State** — upsert/merge into the in-memory incident store scoped by
   `vehicle_id` + `shipment_id`; close incidents on recovery **after the
   configured cooldown** of continuous nominal telemetry.
6. **Emit** — publish incidents **and** an enriched status record for *every*
   event (healthy vehicles included) to the status topic; route unprocessable
   records to the DLQ. The offset is committed **only after every output is
   delivery-confirmed**.

**Delivery semantics: at-least-once with confirmed publish.** Offsets commit
only after the broker acknowledges every incident/status record (or the record
is safely on the DLQ). If a publish is *not* confirmed, the pending duplicate
suppression is rolled back and the offset is left uncommitted so the record is
redelivered — never silently skipped.

---

## 2. Incident types & risk

| Incident type | Trigger | Baseline risk |
|---------------|---------|---------------|
| `UNAUTHORIZED_VEHICLE_MOVEMENT` | Movement not authorized, or movement outside every allowed geofence | HIGH |
| `SUSPICIOUS_CARGO_ACCESS` | Container door open | MEDIUM |
| `REFRIGERATION_FAILURE` | Temperature ≥ high threshold | HIGH (≥ critical → CRITICAL) |
| `COMBINED_CARGO_SECURITY_AND_THERMAL_INCIDENT` | Thermal breach **and** cargo access on the same event, **or** a security incident and a thermal incident open for the same shipment (cross-event correlation) | CRITICAL |
| `INCIDENT_RECOVERY` | Nominal telemetry after an incident, once the recovery cooldown has elapsed (marker) | LOW |

Risk levels are ordered `LOW < MEDIUM < HIGH < CRITICAL`; the highest observed
wins and is never downgraded by a later merge.

### Topics

| Variable | Topic | Contents |
|----------|-------|----------|
| `KAFKA_INPUT_TOPIC` | telemetry input | Raw telemetry records (JSON) |
| `KAFKA_INCIDENT_TOPIC` | incidents | Detected/updated incidents |
| `KAFKA_STATUS_TOPIC` | status | Enriched per-event status (incl. healthy) |
| `KAFKA_DLQ_TOPIC` | dead-letter | Unprocessable records with a reason + preview |

State is kept **separately per vehicle and per shipment** — a single vehicle
carrying two shipments tracks each shipment's incidents, watermarks and
recovery cooldowns independently.

---

## 3. Configuration

All configuration comes from the environment (Kubernetes-friendly; no broker
addresses, credentials or topics are hardcoded).

- **`env_variables.json`** — authoritative contract: name, type, mandatory flag,
  default and description for every variable (26 variables).
- **`.env.example`** — human-readable companion for local runs / `--env-file`.
  Contains no real credentials; empty values mean "mandatory, supply it".

A misconfigured pod **fails fast** (`ConfigError`, exit code `2`) listing **every**
missing/invalid value at once. Cross-field rules enforced:

- SASL credentials required when the security protocol enables SASL.
- `THERMAL_CRITICAL_THRESHOLD_C` must exceed `THERMAL_HIGH_THRESHOLD_C`.
- `RETRY_MAX_DELAY_SECONDS` must be ≥ `RETRY_BASE_DELAY_SECONDS`.

### Assigned Kafka resources

The deployment targets the following resources (all overridable via env):

```
KAFKA_TOPIC_PREFIX       = x0-team
KAFKA_INPUT_TOPIC        = x0-team_frostguard.telemetry.v2
KAFKA_STATUS_TOPIC       = x0-team_frostguard.status
KAFKA_INCIDENT_TOPIC     = x0-team_frostguard.incidents
KAFKA_DLQ_TOPIC          = x0-team_frostguard.dlq
KAFKA_CONSUMER_GROUP_ID  = x0-team_frostguard-correlator
KAFKA_SECURITY_PROTOCOL  = SASL_PLAINTEXT
KAFKA_SASL_MECHANISM     = SCRAM-SHA-512
```

Credentials (`KAFKA_SASL_USERNAME` / `KAFKA_SASL_PASSWORD`) are always supplied
from the environment and never hardcoded.

---

## 4. Running locally

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -i https://pypi.tuna.tsinghua.edu.cn/simple -r requirements.txt

# provide configuration (see .env.example) then:
python -m src.main
```

The app **refuses to start** unless `verify_broker_and_topics()` confirms the
broker is reachable and all three assigned topics exist — it will not create
Kafka resources against an unverified broker.

### Exit codes

| Code | Meaning |
|------|---------|
| `0` | Clean stop (SIGTERM/SIGINT handled) |
| `2` | Configuration error (fail-fast) |
| `3` | Broker and/or assigned topics could not be verified |
| `4` | Kafka client (`confluent-kafka`) unavailable |

### Container

```bash
docker build -t frostguard-pipeline .
docker run --env-file .env frostguard-pipeline
```

The image runs as non-root (UID 10001), is stateless (no volumes) and writes its
health signal to `HEALTH_FILE_PATH`.

---

## 5. Tests

The unit suite mocks Kafka entirely — **no broker or credentials required**.

```bash
cd /home/condense/workspace
python -m pytest tests/ -v --tb=short --junitxml=verification-results.xml
```

Latest verified run: see `VERIFICATION.md` §4. Test modules:

| Module | Scope |
|--------|-------|
| `tests/test_config.py` | Env loading, fail-fast, type coercion, cross-field rules |
| `tests/test_models.py` | Event validation, simulator schema compatibility, enums, `Incident`, `StatusRecord`, `ProcessingResult` |
| `tests/test_rules.py` | Signals, risk, exposure, combined incident, cross-event correlation, recovery |
| `tests/test_state.py` | Two-phase dedupe + eviction, per-shipment ordering, merge, cooldown, threads |
| `tests/test_processor.py` | Fixture-driven end-to-end, `parse()`, status records, DLQ payloads |
| `tests/test_connector.py` | Config builders, retry policy, delivery confirmation, verify gate (mocked) |
| `tests/test_geofence.py` | Haversine distance, zone containment, config parsing, spatial index |
| `tests/test_main.py` | Pipeline commit gating, offset safety on publish failure, health signal |

Latest run: **277 passed, 0 failed, exit 0** (see `VERIFICATION.md` §4).

---

## 6. State and durability

> ⚠️ **State is not persisted.** All open incidents, watermarks and the dedupe
> window live in process memory only. They are lost on restart, and there is no
> cross-replica coordination. This is a deliberate Phase 1 limitation.

> ⚠️ **`thermal_exposure` is illustrative.** It is a degree-seconds figure
> (α × excess × Δt), **not** a validated cargo-spoilage or cold-chain risk
> prediction, and must not be used for regulatory or quality decisions.

### Duplicate suppression & safe retry

Suppression is two-phase: an event id is recorded **pending** while its outputs
are in flight and only promoted to **seen** once delivery is confirmed. If a
publish is not confirmed, the pending marker is rolled back and the offset is
not committed, so the redelivered record is reprocessed rather than skipped.

---

## 7. Documentation map

| File | Purpose |
|------|---------|
| `README.md` | This overview + contracts |
| `walkthrough.md` | Design walkthrough (how the pieces fit, decisions made) |
| `FILESYSTEM.md` | File-by-file filesystem reference |
| `TASKS.md` | Persistent task tracker |
| `VERIFICATION.md` | Real verification evidence (no fabricated results) |
| `AGENTS.md` | Agent-facing guide for working in this repo |
| `PROJECT_CONTEXT.md` | Distilled context snapshot |
| `env_variables.json` / `.env.example` | Environment contract |
| `verification-results.xml` | JUnit XML from the latest test run |

---

## 8. Out of scope (Phase 1)

- Persistent/cross-replica incident state.
- REST API / UI (FastAPI, React).
- Runtime AI-generated incident explanations.
- Exactly-once semantics.

Deployment is **ON HOLD** until verified Kafka connection details are supplied.
