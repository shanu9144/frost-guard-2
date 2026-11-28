# AGENTS.md — Guide for AI agents working in this repository

Audience: automated coding agents (and humans) picking up this repo. Keep this
file accurate and concise — it is the first thing an agent should read.

---

## 1. Project at a glance

- **What:** Phase 1 Kafka pipeline that turns cargo/vehicle telemetry into
  security + thermal **incidents**, with duplicate suppression and a DLQ.
- **Language:** Python 3.11+ (targets the `python:3.11-slim` base image).
- **Runtime dependency:** `confluent-kafka`. Test dependency: `pytest`.
- **Entrypoint:** `python -m src.main` (see `src/main.py`).
- **Output dir / repo root:** `/home/condense/workspace`.

Read `README.md` for the overview and `walkthrough.md` for the design rationale.
`PROJECT_CONTEXT.md` is a distilled snapshot. `VERIFICATION.md` holds real
evidence only.

---

## 2. Layout

```
src/
  config.py      env → frozen Settings, fail-fast, cross-field rules
  models.py      TelemetryEvent, Incident, StatusRecord, enums, ProcessingResult
  rules.py       pure detection / risk / exposure / correlation functions (no I/O)
  state.py       thread-safe in-memory store (two-phase dedupe, per-shipment
                 ordering, incidents, recovery cooldown)
  processor.py   per-event orchestration (transport-agnostic)
  connector.py   custom Kafka connector (consume/produce/retry/verify/confirm/commit)
  geofence.py    Haversine circular geofences (pure; zone parsing + index)
  main.py        process lifecycle, health signal, SIGTERM handling
tests/           pytest unit suite (Kafka mocked; no broker needed)
fixtures/        JSON scenarios with an `expected` block
env_variables.json / .env.example   environment contract
Dockerfile       non-root, stateless container build
```

Key invariants to preserve:

- Offsets commit **only after** every output is delivery-confirmed; a failed
  publish rolls back pending suppression and leaves the offset uncommitted.
- Duplicate suppression is two-phase (`defer_suppression` → `confirm`/`release`).
- State is scoped by `vehicle_id` + `shipment_key`; recovery is gated by
  `INCIDENT_RECOVERY_COOLDOWN_SECONDS`.

---

## 3. Commands

```bash
# install (Tsinghua mirror)
python3 -m venv .venv && source .venv/bin/activate
pip install -i https://pypi.tuna.tsinghua.edu.cn/simple -r requirements.txt

# test
cd /home/condense/workspace
python -m pytest tests/ -v --tb=short --junitxml=verification-results.xml

# run
python -m src.main

# graph (code-only; no LLM key needed)
.graphify-venv/bin/graphify . --code-only
```

Latest test run: **277 passed, 0 failed, exit 0** (see `VERIFICATION.md` §4).

---

## 4. Conventions & invariants — do not break these

- **Never hardcode** broker addresses, credentials or topic names. Everything
  comes from `Settings` (environment). New config → add to `env_variables.json`
  (types: `String`/`Integer`/`Float`/`Boolean`/`Password`; UPPER_SNAKE_CASE) and
  `.env.example`.
- **`rules.py` stays pure.** No clocks, no globals, no I/O. Time enters only via
  explicit `previous_timestamp`/`delta_seconds`.
- **Invalid records never raise** out of `EventProcessor.process`. They return a
  failed `ProcessingResult` so the caller can DLQ them.
- **Delivery semantics are at-least-once.** Commit after processing/DLQ; rely on
  the dedupe window for redelivery.
- **State is in-memory and non-persistent** — a documented Phase 1 limitation.
  Do not claim durability.
- **`thermal_exposure` is illustrative**, not a validated risk prediction. Keep
  the `illustrative_degree_seconds` labelling intact.
- **The broker-verification gate is intentional.** Do not bypass
  `verify_broker_and_topics()` or auto-create Kafka resources.
- **Never fabricate test results.** `VERIFICATION.md` records real command
  output only; unrun checks stay marked unverified.

---

## 5. Workflow when making changes

1. Change the smallest module that owns the behaviour (see §1 mapping).
2. Update or add tests in `tests/` — the suite is the contract.
3. Run the full suite; it must stay green.
4. If you touched config, sync `env_variables.json` and `.env.example`.
5. Update `TASKS.md` / `VERIFICATION.md` with real status; never invent counts.
6. Do **not** publish or deploy — deployment is ON HOLD until verified Kafka
   connection details are supplied by the user.
