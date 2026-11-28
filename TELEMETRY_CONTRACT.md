# TELEMETRY_CONTRACT.md — FrostGuard telemetry input contract

**Purpose:** define the *exact* input schema that the FrostGuard pipeline
(`src/models.py` → `TelemetryEvent.from_dict`) accepts, so a separate
**frostguard-simulator** application can generate byte-compatible records.

**Source of truth:** `src/models.py` (`TelemetryEvent.from_dict`),
`src/rules.py`, `src/config.py`, `env_variables.json`, and the synthetic
fixtures in `fixtures/*.json`. This document is descriptive only — no business
logic was changed to produce it.

**Schema version:** `1.0`

**Encoding:** one JSON object per Kafka message, UTF-8 encoded. The processor
also accepts a JSON string or an already-decoded dict, but the wire format is
UTF-8 JSON bytes.

---

## 1. Field reference

`event_id`, `vehicle_id`, `sequence` and `timestamp` are **required**. Every
other field is optional and falls back to a default when absent or `null`.

| Field | JSON type | Required | Default | Validation rules | Notes |
|-------|-----------|----------|---------|------------------|-------|
| `event_id` | string | **Yes** | — | Must be non-empty after `strip()`. Non-string values are coerced with `str()`, then stripped and rejected if empty. Must be **unique per event** — it is the duplicate-suppression key. | Dedupe key (`DUPLICATE_WINDOW_SIZE`, default 1000). |
| `vehicle_id` | string | **Yes** | — | Non-empty after `strip()`. Coerced with `str()`. Identifies the vehicle; per-vehicle sequence/timestamp watermarks are kept. | Incident dedupe key = `vehicle_id` + incident type. |
| `sequence` | number (integer) | **Yes** | — | Must be numeric (int/float). Booleans are **rejected**. Converted with `int()`. Must be `>= 0`. | Monotonic per vehicle in normal operation. See §3. |
| `timestamp` | number (float, epoch seconds) | **Yes** | — | Must be numeric. Booleans are **rejected**. Converted with `float()`. Must be `> 0`. | Epoch seconds (UTC), fractional allowed. See §3. |
| `container_id` | string | No | `null` | Any non-empty value is coerced with `str()` and stripped; empty/`null` → `null`. | Free-form container identifier. |
| `shipment_id` | string | No | `null` | Non-empty value coerced with `str()` and stripped; empty/`null` → `null`. | **State dimension.** Incidents, watermarks and recovery cooldowns are tracked per `vehicle_id` + `shipment_id`. When absent it falls back to `container_id`, then to `__vehicle__:<vehicle_id>`. || `temperature_c` | number (float) | No | `null` | Must be numeric. Booleans are **rejected**. Must satisfy `-100.0 <= temperature_c <= 200.0`. `null`/absent means "no reading". | Degrees Celsius. Drives thermal rules. |
| `door_open` | boolean | No | `false` | If present and non-`null`, must be a real boolean. Strings like `"yes"` are **rejected**. | Container door state. `true` ⇒ cargo access. |
| `movement` | boolean | No | `false` | Same boolean rule as above. | Vehicle is moving. |
| `movement_authorized` | boolean | No | `true` | Same boolean rule as above. | **Default is `true`** — omitting it means movement is treated as authorized. |
| `geofence_id` | string | No | `null` | Non-empty value coerced with `str()` and stripped; empty/`null` → `null`. | Must match an entry in `ALLOWED_GEOFENCE_IDS` to count as "inside an allowed geofence". |
| `event_type` | string | No | `"telemetry"` | Coerced with `str()`. **Not validated or used by any rule** — carried for downstream consumers. | Convention: `"telemetry"`. |
| `raw` | object | No | `{}` | Not read from the payload — populated internally with the full original dict. | Do **not** send; ignored by the simulator's contract. |

### 1.1 Field classification summary

- **Required (4):** `event_id`, `vehicle_id`, `sequence`, `timestamp`
- **Optional, rule-affecting (5):** `temperature_c`, `door_open`, `movement`,
  `movement_authorized`, `geofence_id`
- **Optional, descriptive (3):** `container_id`, `shipment_id`, `event_type`

### 1.2 Unknown / extra fields

Extra fields are **ignored** by validation and preserved only in `raw`. Sending
them will not cause a DLQ, but they must not replace or shadow the fields above.

---

## 2. Accepted enum values (pipeline output, not input)

These are **not** input fields — the simulator only needs to produce input that
*provokes* them. They are listed so generated scenarios can assert on expected
results.

### 2.1 `IncidentType`

| Value | Trigger |
|-------|---------|
| `UNAUTHORIZED_VEHICLE_MOVEMENT` | Movement not authorized, **or** movement outside every allowed geofence |
| `SUSPICIOUS_CARGO_ACCESS` | Container door open |
| `REFRIGERATION_FAILURE` | Temperature ≥ high threshold |
| `COMBINED_CARGO_SECURITY_AND_THERMAL_INCIDENT` | Thermal breach **and** cargo access in the same event |
| `INCIDENT_RECOVERY` | Nominal telemetry after an open incident (marker, `status = CLOSED`) |

### 2.2 `RiskLevel` (ordered)

`LOW` < `MEDIUM` < `HIGH` < `CRITICAL` — the highest observed wins and is never
downgraded by a later merge.

### 2.3 Evidence tags (stable strings, emitted in incident payloads)

| Tag | Meaning |
|-----|---------|
| `movement_without_authorization` | `movement=true` and `movement_authorized=false` |
| `movement_outside_allowed_geofence` | `movement=true`, geofence list configured, and `geofence_id` missing/not in the allowed list |
| `door_open` | `door_open=true` |
| `door_open_while_moving` | `door_open=true` and `movement=true` |
| `door_open_without_authorization` | `door_open=true` and `movement_authorized=false` |
| `temperature_above_high_threshold` | `temperature_c >= THERMAL_HIGH_THRESHOLD_C` (below critical) |
| `temperature_above_critical_threshold` | `temperature_c >= THERMAL_CRITICAL_THRESHOLD_C` |
| `thermal_breach_with_concurrent_cargo_access` | Thermal breach and cargo access together (combined incident) |
| `out_of_order_event` | Added by the processor when the event is out of order |
| `telemetry_back_within_nominal_bounds` | Recovery marker evidence |

### 2.4 Incident `status`

`OPEN` (active) · `RECOVERED` (closed by recovery) · `CLOSED` (recovery marker
incident).

---

## 3. Timestamp format and sequence requirements

### 3.1 Timestamp

- **Format:** numeric **epoch seconds** (UTC), float or int on the wire.
  Example: `1700000000.0` = 2023-11-14T22:13:20Z. Fractional seconds allowed.
- **NOT accepted:** ISO-8601 strings, `"1700000000"` (string), `null`, `0`,
  negative values, or booleans. Any of these ⇒ DLQ.
- **Validation:** must be `> 0` after `float()` conversion.
- **Semantics:** used for incident `first_seen`/`last_seen`, thermal exposure
  accumulation (Δt between consecutive readings of the same vehicle), and the
  per-vehicle timestamp watermark.

### 3.2 Sequence

- **Type:** integer, `>= 0`. `5.0` is accepted and truncated to `5`; `-3`,
  `"5"`, `true`, `null` are all rejected.
- **Semantics:** a per-vehicle monotonic counter. The store keeps the highest
  sequence seen per `vehicle_id`.
- **Out-of-order definition** (event is flagged, still processed):
  - `sequence <= highest sequence already seen for that vehicle`, **or**
  - `timestamp < highest timestamp already seen for that vehicle`.
- **Watermarks only move forward.** Out-of-order events contribute evidence and
  append `out_of_order_event`, but never widen an incident's
  `first_seen`/`last_seen` window and never move the watermark backwards.
- **Recovery/dedupe interplay:** a repeated `event_id` is dropped as a duplicate
  before ordering is evaluated, and does not advance any watermark.

### 3.3 Duplicate rules

- Duplicate identity is `event_id` alone (not vehicle + sequence).
- The window is the last `DUPLICATE_WINDOW_SIZE` (default 1000) distinct
  `event_id`s, LRU-evicted.
- Duplicates produce no incidents and are not DLQ'd — they are silently
  suppressed (delivery is at-least-once, so redelivery is expected).

---

## 4. Complete valid JSON example

A single valid record — normal transit, cold chain nominal, authorized movement:

```json
{
  "event_id": "evt-normal-001",
  "vehicle_id": "VEH-1001",
  "container_id": "CNT-A01",
  "sequence": 1,
  "timestamp": 1700000000.0,
  "temperature_c": 2.5,
  "door_open": false,
  "movement": true,
  "movement_authorized": true,
  "geofence_id": "GF-DEPOT",
  "event_type": "telemetry"
}
```

A **minimum** valid record (only the four required fields; all optional values
take their defaults — authorized movement, no door, no temperature, no
geofence):

```json
{
  "event_id": "evt-minimal-001",
  "vehicle_id": "VEH-9001",
  "sequence": 0,
  "timestamp": 1700009000.0
}
```

A **maximum-severity** record (produces all four incident types, risk
`CRITICAL`):

```json
{
  "event_id": "evt-combined-001",
  "vehicle_id": "VEH-5001",
  "container_id": "CNT-F06",
  "sequence": 1,
  "timestamp": 1700005000.0,
  "temperature_c": 14.4,
  "door_open": true,
  "movement": true,
  "movement_authorized": false,
  "geofence_id": "GF-UNKNOWN",
  "event_type": "telemetry"
}
```

> Each record is published as **one Kafka message**. The `fixtures/*.json` files
> wrap multiple events in an `events` array with an `expected` block for testing;
> that wrapper is a *fixture format*, **not** the wire format. Send the inner
> event objects only.

### 4.1 Records that MUST be rejected (DLQ)

| Case | Example | Reason |
|------|---------|--------|
| Not JSON | `{ this is not json` | Undecodable payload |
| Missing required field | `{"vehicle_id":"V","sequence":1,"timestamp":1700000000.0}` | `missing required field: event_id` |
| Negative sequence | `"sequence": -3` | `sequence must be >= 0` |
| Out-of-range temperature | `"temperature_c": 9999.0` | `temperature_c out of plausible range (-100..200)` |
| Wrong flag type | `"door_open": "yes"` | `door_open must be a boolean` |
| Null payload | `null` | `empty record` |
| Zero timestamp | `"timestamp": 0` | `timestamp must be > 0` |

Rejected records **never crash the pipeline** — they are routed to the DLQ with
a truncated raw preview (max 2048 chars).

---

## 5. Geofence configuration

- **Variable:** `ALLOWED_GEOFENCE_IDS` — a **comma-separated string** of geofence
  identifiers (not JSON). Example: `GF-DEPOT,GF-CORRIDOR,GF-DELIVERY-DOCK`.
- Parsed into a list; blank entries dropped; empty/unset ⇒ **empty list**.
- **Rule:** movement is unauthorized if
  `movement == true` **AND** the allowed list is non-empty **AND**
  (`geofence_id` is `null` **OR** `geofence_id` is not in the list).
- **Important:** if `ALLOWED_GEOFENCE_IDS` is **unset/empty**, geofence-based
  detection is **disabled entirely** — no event can be flagged for being outside
  a geofence, regardless of `geofence_id`.
- `geofence_id` on an event should be `null` when the vehicle is outside all
  known geofences (fixtures use `GF-UNKNOWN`, which is simply not in the allowed
  list — the value itself is arbitrary).

### 5.1 Geofence IDs used by the fixtures

| ID | Role |
|----|------|
| `GF-DEPOT` | Allowed (depot yard) |
| `GF-CORRIDOR` | Allowed (transit corridor) |
| `GF-DELIVERY-DOCK` | Allowed (delivery dock) |
| `GF-UNKNOWN` | **Not** allowed — used to represent "outside all geofences" |

Recommended simulator default: `ALLOWED_GEOFENCE_IDS=GF-DEPOT,GF-CORRIDOR,GF-DELIVERY-DOCK`.

---

## 6. Detection thresholds and required scenario durations

### 6.1 Thresholds (all env-driven, defaults shown)

| Variable | Type | Default | Role |
|----------|------|---------|------|
| `THERMAL_HIGH_THRESHOLD_C` | Float | `8.0` | `temperature_c >= this` ⇒ `temperature_above_high_threshold`, `REFRIGERATION_FAILURE`, risk ≥ `HIGH` |
| `THERMAL_CRITICAL_THRESHOLD_C` | Float | `12.0` | `temperature_c >= this` ⇒ `temperature_above_critical_threshold`, risk `CRITICAL` |
| `THERMAL_EXPOSURE_ALPHA` | Float | `0.01` | Weight in the illustrative exposure formula |
| `UNAUTHORIZED_MOVEMENT_GRACE_SECONDS` | Integer | `60` | Grace period for unauthorized movement |
| `INCIDENT_RECOVERY_COOLDOWN_SECONDS` | Integer | `120` | Cooldown before a recovered incident may reopen |
| `DUPLICATE_WINDOW_SIZE` | Integer | `1000` | Number of distinct `event_id`s retained for dedupe |

Cross-field rule: `THERMAL_CRITICAL_THRESHOLD_C` **must be greater than**
`THERMAL_HIGH_THRESHOLD_C`, otherwise the app fails fast at startup.

### 6.2 Thermal exposure formula (illustrative)

```
if temperature_c is None or temperature_c <= THERMAL_HIGH_THRESHOLD_C:
    exposure unchanged
else:
    delta_seconds = timestamp - previous_timestamp   # 0 if unknown or non-increasing
    exposure += THERMAL_EXPOSURE_ALPHA * (temperature_c - THERMAL_HIGH_THRESHOLD_C) * delta_seconds
```

- Exposure never decreases on its own; recovery is represented by the incident
  closing, not by rewinding the figure.
- `delta_seconds` is `0` for the **first** reading of a vehicle, for
  out-of-order readings, and when `timestamp <= previous_timestamp` — so a
  single hot event yields no accumulated exposure.
- With the default α = 0.01, a reading at 14.4 °C (6.4 °C excess) held for 60 s
  contributes `0.01 × 6.4 × 60 = 3.84` degree-seconds.
- **Unit is `illustrative_degree_seconds`** — not a validated spoilage model.

### 6.3 Risk classification

| Signals present | Risk |
|-----------------|------|
| Unauthorized movement **and** cargo access | `CRITICAL` |
| Unauthorized movement only | `HIGH` |
| Cargo access only | `MEDIUM` |
| None of the above | `LOW` |
| Temperature ≥ critical (any other signals) | `CRITICAL` (highest wins) |
| Temperature ≥ high but < critical | `HIGH` (highest wins) |

### 6.4 Required scenario durations

Scenario duration = span from the first to the last event of a vehicle's series
(`last_timestamp - first_timestamp`). The default fixture cadence is **60 s**
between consecutive events.

| Scenario | Duration | Cadence | How to generate |
|----------|----------|---------|-----------------|
| `normal_transit` | ≥ 60 s (2 events) | 60 s | All readings nominal, `movement_authorized=true`, geofence in the allowed list. |
| `authorized_delivery` | single event (0 s) | — | `door_open=true`, `movement=false`, `movement_authorized=true`, geofence `GF-DELIVERY-DOCK`. Expect `SUSPICIOUS_CARGO_ACCESS` @ `MEDIUM`. |
| `unauthorized_movement` | single event (0 s) | — | `movement=true`, `movement_authorized=false`. Expect `UNAUTHORIZED_VEHICLE_MOVEMENT` @ `HIGH`. |
| `suspicious_cargo_access` | single event (0 s) | — | `door_open=true`, `movement=true`, `movement_authorized=false`, geofence `GF-UNKNOWN`. Expect movement + cargo access @ `CRITICAL`. |
| `refrigeration_failure` | ≥ 120 s (3 events) | 60 s | 3.0 → 9.5 → 13.2 °C. Crosses high at event 2, critical at event 3. |
| `combined_incident` | single event (0 s) | — | `temperature_c=14.4`, `door_open=true`, `movement=true`, `movement_authorized=false`. All four incident types. |
| `incident_recovery` | ≥ 200 s (2 events) | 200 s | Event 1 severe (13.0 °C, door open, unauthorized movement), event 2 fully nominal (3.5 °C, door closed, stationary, authorized). Expect recovery marker on event 2. |
| `repeated_out_of_order` | ≥ 60 s (3 events) | 60 s | `seq 5` → duplicate of `seq 5` (same `event_id`) → `seq 4` (regression, earlier timestamp). Expect 1 duplicate + 1 out-of-order. |
| `invalid_telemetry` | n/a | — | Emit the malformed cases from §4.1; all must be DLQ'd. |

**Minimum duration to observe a thermal escalation:** at least **2 readings
≥ 60 s apart** are required for any exposure accumulation, and **3 readings**
(≥ 120 s) to demonstrate high → critical escalation.

### 6.5 Reference vehicle/container IDs (from the fixtures)

Using these IDs keeps generated scenarios diff-comparable with the existing
fixtures:

| Scenario | vehicle_id | container_id |
|----------|-----------|--------------|
| Normal transit | `VEH-1001` | `CNT-A01` |
| Authorized delivery | `VEH-1002` | `CNT-B02` |
| Unauthorized movement | `VEH-2001` | `CNT-C03` |
| Suspicious cargo access | `VEH-3001` | `CNT-D04` |
| Refrigeration failure | `VEH-4001` | `CNT-E05` |
| Combined incident | `VEH-5001` | `CNT-F06` |
| Incident recovery | `VEH-6001` | `CNT-G07` |
| Repeated / out-of-order | `VEH-7001` | `CNT-H08` |
| Invalid telemetry | `VEH-8001` | — |

Base epoch used by the fixtures: `1700000000.0`, incremented by `1000` per
scenario (`normal=1700000000`, `delivery=1700001000`, … `invalid=1700008000`).

---

## 7. Simulator checklist

1. Publish **one UTF-8 JSON object per Kafka message** to the input topic.
2. Always include `event_id`, `vehicle_id`, `sequence`, `timestamp`; keep
   `event_id` globally unique and `sequence` monotonic per vehicle.
3. Use epoch-seconds floats for `timestamp` (`> 0`).
4. Keep `temperature_c` within `-100..200`.
5. Send real JSON booleans for `door_open` / `movement` / `movement_authorized`.
6. Remember `movement_authorized` defaults to **`true`** — set it explicitly to
   `false` for unauthorized-movement scenarios.
7. Configure `ALLOWED_GEOFENCE_IDS` and use a non-listed value (e.g.
   `GF-UNKNOWN`) to trigger outside-geofence detection.
8. Use the default thresholds (high `8.0`, critical `12.0`) unless a scenario
   deliberately overrides them.
9. Space thermal-escalation events ≥ 60 s apart so exposure accumulates.

---

*No business logic was modified to produce this document. It is derived purely
from `src/models.py`, `src/rules.py`, `src/config.py`, `env_variables.json` and
`fixtures/*.json`.*
