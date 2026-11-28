# Walkthrough — FrostGuard Cargo Security & Thermal Incident Pipeline

A guided tour of how the Phase 1 pipeline is put together, the decisions behind
it, and how a telemetry event becomes an incident. Read this after `README.md`.

---

## 1. The shape of the problem

Telemetry arrives as a stream of JSON readings. Each reading can indicate a
**security** problem (unauthorized movement, cargo door opened), a **thermal**
problem (refrigeration failure), both, or neither. We need to:

- turn noisy per-reading signals into stable, deduplicated **incidents**;
- keep the stream moving even when individual records are malformed;
- do all of this statelessly enough to run as a lightweight, containerised
  "custom transform" with a bounded memory footprint.

The design separates **pure logic** (easy to test) from **I/O** (Kafka, files)
so the interesting behaviour can be verified without a broker.

---

## 2. Layered architecture

```
main.py        ← process lifecycle: config, signals, poll loop, health
   │
   ├── config.py     ← environment → frozen Settings, fail-fast validation
   ├── connector.py  ← Kafka I/O: consume, produce, retry, verify, commit
   └── processor.py  ← per-event orchestration (transport-agnostic)
          │
          ├── models.py  ← validated domain types (TelemetryEvent, Incident…)
          ├── rules.py   ← pure detection/classification/exposure functions
          └── state.py   ← thread-safe in-memory incident + dedupe store
```

The dependency arrows only point "downwards": `rules.py` and `state.py` know
nothing about Kafka or the environment, which is exactly why they are trivial to
unit-test.

---

## 3. Event lifecycle, step by step

Take the `suspicious_cargo_access.json` fixture: a vehicle moving without
authorization, outside its geofence, with the door open.

1. **`main.Pipeline._handle_message`** receives a Kafka message and calls
   `processor.process(raw)`.

2. **`EventProcessor.parse`** decodes the bytes to JSON and calls
   `TelemetryEvent.from_dict`. Validation is strict: required fields, numeric
   ranges (`temperature_c` within −100..200), boolean flags. Anything wrong
   raises `TelemetryError` — which `process` turns into a failed
   `ProcessingResult` rather than an exception.

3. **Dedupe (two-phase)** — `state.is_duplicate(event_id)` honours both pending
   and committed ids. On first sight the event is marked **pending**
   (`defer_suppression`), not committed. A redelivered event short-circuits with
   `duplicate=True` and emits only a status record.

4. **Ordering** — `state.observe_sequence(vehicle_id, sequence, timestamp,
   shipment_key)` returns whether this reading is out of order. Watermarks are
   kept **per `vehicle:shipment`**, so two shipments on one vehicle do not
   interfere. Out-of-order readings still contribute evidence, but the processor
   will not let them widen an incident's `first_seen`/`last_seen` window.

5. **Rules** — `rules.build_incidents(event, settings, …)`:
   - `detect_signals` flags unauthorized movement (unapproved movement, or
     movement outside every allowed geofence) and cargo access (door open), and
     attaches stable evidence tags.
   - `classify_risk` maps the signal combination to a risk level.
   - `compute_thermal_exposure` accumulates `α × (temp − threshold) × Δt`.
   - One or more `Incident`s are built, including the combined cargo+thermal
     incident when both hold on the same event.

6. **Cross-event correlation** — after the per-event incidents are upserted,
   `rules.build_correlated_incident(event, open_types)` checks whether a
   security incident and a thermal incident are now open for the **same
   shipment** (even if raised by different events). If so, it emits a combined
   CRITICAL incident tagged `cross_event_security_thermal_correlation`.

7. **State upsert** — each incident is merged into the store keyed by
   `vehicle_id:shipment:incident_type`: extend `last_seen`, union evidence/event
   ids, keep the highest risk, never rewind exposure.

8. **Recovery cooldown** — when a reading is nominal, the processor records the
   start of the nominal streak (`note_nominal`) and only closes the shipment's
   open incidents once `INCIDENT_RECOVERY_COOLDOWN_SECONDS` has elapsed
   (`cooldown_elapsed`). A breach inside the cooldown resets the streak. A
   `RECOVERY` marker incident is emitted with the closed types and the cooldown.

9. **Status output** — an enriched `StatusRecord` is built for **every** valid
   event (healthy vehicles included) and published to the status topic.

10. **Confirmed emit** — `Pipeline` publishes each incident payload and the
    status payload, requiring the broker's **delivery report** to confirm each
    send. Only when *all* outputs are confirmed does it promote the event's
    suppression to committed and **commit the offset**. If any publish is
    unconfirmed, it rolls back the pending suppression and leaves the offset
    uncommitted, so the record is redelivered and reprocessed — never skipped.

If step 2 fails, the record is published to the **DLQ** with a truncated raw
preview and the source topic, and the offset is still committed so the stream
does not stall.

---

## 4. Key decisions & trade-offs

### 4.1 At-least-once, not exactly-once
Offsets commit **after** every output is delivery-confirmed. A crash between
processing and commit causes redelivery; the two-phase duplicate-suppression
window absorbs it. This is simpler and more robust than an exactly-once
transaction for Phase 1, at the cost of needing idempotent handling — which the
dedupe window provides.

### 4.2 In-memory, non-persistent state
The store is deliberately small (`OrderedDict` dedupe window + two dicts of
watermarks + a dict of incidents) to stay within a bounded per-slot memory
budget. The trade-off is that a restart loses all open incidents and watermarks.
This is documented prominently; persistence is a later-phase concern.

### 4.3 Pure rules module
No clocks, no globals, no I/O. Given the same event and settings, `rules.py`
always returns the same result, so fixtures can assert exact incident types,
risk levels and evidence tags. Time only enters via explicit
`previous_timestamp`/`delta_seconds` parameters.

### 4.4 A hard broker-verification gate
`verify_broker_and_topics()` must succeed before any Kafka resource is used.
The pipeline will not create topics or write to an unverified broker — it exits
with code `3` instead. This prevents "successfully" running against the wrong
cluster or a typo'd topic prefix.

### 4.5 Illustrative thermal exposure
Real cold-chain risk modelling needs product-specific data we do not have in
Phase 1. Rather than pretend, `thermal_exposure` is explicitly labelled
`illustrative_degree_seconds` everywhere (model default, payload note, docs).

### 4.6 Fail-fast, fail-complete configuration
`load_settings` collects **all** errors and raises once, so a misconfigured pod
shows every problem in one log line rather than one-at-a-time restarts.

### 4.7 Two-phase duplicate suppression (safe retry)
Suppression cannot be a single `mark_seen` before publishing: if the publish
then fails and the offset is committed anyway, the event is lost forever. So an
event is marked **pending** while its outputs are in flight, and promoted to
**seen** only after the broker confirms delivery. On failure the pending marker
is rolled back and the offset is left uncommitted — the record is redelivered
and reprocessed, never skipped. `is_duplicate` treats pending and seen ids
identically, so a redelivery within the same poll cycle is still suppressed.

### 4.8 Delivery-confirmed publishing
`KafkaConnector.publish` installs an `on_delivery` callback and only reports
success when the delivery report shows no error and the producer queue drained.
`main.Pipeline` gates both `confirm()` and `commit()` on that signal, so the
offset always trails a confirmed write.

### 4.9 Per-shipment state
State (watermarks, incidents, nominal streaks) is keyed by
`vehicle_id` + `shipment_key`. `shipment_key` comes from the telemetry
`shipment_id`, falling back to `container_id`, then `__vehicle__:<id>`. This lets
one vehicle carry multiple shipments whose incidents never contaminate each
other.

### 4.10 Recovery cooldown
Closing an incident the moment a single nominal reading arrives causes flapping.
Instead the processor tracks a continuous-nominal streak and only closes the
shipment's incidents once `INCIDENT_RECOVERY_COOLDOWN_SECONDS` has elapsed; any
breach resets the streak.

---

## 5. Concurrency & lifecycle

- The state store is guarded by a single `RLock`; merge/dedupe operations are
  small and allocation-light, so lock contention stays low.
- `main` installs `SIGTERM`/`SIGINT` handlers that set a stop event. The poll
  loop checks it each iteration, then the `finally` block clears the health
  file, flushes the producer and closes the consumer — a clean shutdown suitable
  for Kubernetes.
- `HealthSignal` touches `HEALTH_FILE_PATH` for liveness/readiness probes.

---

## 6. Testing strategy

- **Pure units first.** `rules.py` and `state.py` are tested directly with no
  mocking — they are deterministic by construction.
- **Config via explicit mappings.** `load_settings(env)` takes an env dict, so
  tests never touch the real environment; `conftest.make_env()` builds a valid
  baseline and overrides individual variables.
- **Kafka mocked at the boundary.** `connector.py` is tested by monkeypatching
  `Consumer`, `Producer` and `AdminClient`, so no broker is needed. When the
  client is genuinely absent, the connector raises a clear `RuntimeError`.
- **Fixture-driven end-to-end.** `test_processor.py` replays every JSON scenario
  in `fixtures/` through `EventProcessor` and asserts the incident types, risk
  levels and evidence tags declared in each fixture's `expected` block. Phase 2
  adds fixtures for status emission, shipment separation, recovery cooldown and
  cross-event correlation.

Result: see `VERIFICATION.md` §4 for the recorded count and exit code.

---

## 7. Where to look next

- To change detection behaviour → `src/rules.py`.
- To change how incidents merge/close → `src/state.py`.
- To change Kafka behaviour (retries, commits, verification) → `src/connector.py`.
- To change process lifecycle/health → `src/main.py`.
- To add a new scenario → drop a JSON file in `fixtures/` and add a case to
  `tests/test_processor.py`.

---

## 8. Build & publish as a Custom Transform

The pipeline is published to Condense as a **Custom Transform** connector.

- **Connector:** `frostguard-correlator` — type `TRANSFORM`, version `1.0.0`,
  image `frostguard-correlator`, connector ID `128`.
- **Build:** Docker build of `Dockerfile` (python:3.11-slim, non-root `appuser`,
  `confluent-kafka` installed from the Tsinghua mirror) — `Build completed`.
- **Publish:** `Publish completed` → `{'code': 200, 'status': 'OK', 'remarks':
  'Build and publish completed successfully', 'data': {'customConnectorId': 128}}`.
- **Env schema:** pushed to Condense via `updateBuildUserConfigs` (status
  `success`). See `env_variables.json` / `.env.example`.

### Topic env var mapping

The requested runtime config uses `KAFKA_TOPIC_PREFIX` and `KAFKA_OUTPUT_TOPIC`,
which the code does **not** read. The code consumes fully-qualified topic names
and emits to three distinct output topics:

- `KAFKA_INPUT_TOPIC` → consumed telemetry
- `KAFKA_STATUS_TOPIC` → per-event enriched status
- `KAFKA_INCIDENT_TOPIC` → detected incidents
- `KAFKA_DLQ_TOPIC` → dead-letter records

`KAFKA_TOPIC_PREFIX` and `KAFKA_OUTPUT_TOPIC` are present in the schema (so the
deployed connector expects them) but are currently unused by the application.
