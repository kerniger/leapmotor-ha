# Upstream review, 19 December 2026

Reviewed the public main branches of markoceri/leapmotor-api (0.6.0),
ProtossBlaster/MATE-API and ProtossBlaster/leapmotor-mate (5.11.0).
No cloud sessions, vehicle commands, OTA downloads or private captures were used.

## Adopted

MATE-API #9 and Mate 4.19.0 document B10/B05 fan levels above seven, backed by
`funcConfig.valid: true` and `HVAC.fan.min/max` in the vehicle list. The integration
now preserves that per-vehicle declaration and allows extra levels up to nine
for climate, climate schedules and prepare-car commands. Missing or malformed
metadata retains the existing seven-level limit. It does not expand temperature
ranges. The normalized vehicle metadata and diagnostics expose
`climate_fan_speed_max`. Implementation is local; no AGPL source was copied.

Sources:
- https://github.com/ProtossBlaster/MATE-API/pull/9
- https://github.com/ProtossBlaster/leapmotor-mate/blob/main/CHANGELOG.md

## Already present

Marco's model-specific T03 A/C-off payload, vehicle status fallback and mileage /
consumption sources overlap existing integration behavior. Per-vehicle PINs,
GPS sign protection and preserving charge-plan fields are already implemented.
The direct integration's location tracker uses Home Assistant's native platform;
Mate's MQTT zone-state correction does not apply to it.

## Useful follow-up candidates

- Marco 0.5.0 / 0.6.0 adds installed software and pending OTA metadata, and package
  download helpers. Read-only version/update information could fit HA; package
  downloading and firmware installation are outside this maintenance change.
- MATE-API has bounded, paginated cloud mileage/charge-history reads. Mate stages
  source records and reconciles duplicate/changed trips rather than pretending
  that locally recorded and cloud trips are interchangeable. Its cloud trip rows
  use `routeStartTs`, `routeEndTs`, `totalMileage`, `totalEnergy` and `maxSpeed`.
  This is a promising separate source for #67, but not evidence that B10's
  `accumulatedEnergyConsume` has become reliable. Import, completeness, units,
  rate limits and HA storage/recorder size need their own implementation review.
- Mate 5.6.0 distinguishes cloud command acceptance from state observed on the
  vehicle. Our existing follow-up refreshes remain in place; a timeout alone
  must not be turned into a failed command or retried automatically.
- Mate's public/home charging prices, trip cost accounting, parked-drain charts,
  maintenance log and notifications belong to its local history/application
  layer. They are not added to this integration's telemetry in this release.
- Mate's AC-port signal may stay latched after physical unplugging. PR #88's B10
  idle exception is therefore a report-based inference, not a universal cable
  guarantee; real B10/PV-window confirmation is still useful.

Sources:
- https://github.com/markoceri/leapmotor-api/blob/main/CHANGELOG.md
- https://github.com/ProtossBlaster/MATE-API/blob/main/leapmotor_cloud/history.py
- https://github.com/ProtossBlaster/leapmotor-mate/blob/main/poller/mate_api_runtime/migrate_cloud_trips.py
- https://github.com/ProtossBlaster/leapmotor-mate/releases/tag/v5.6.0
- https://github.com/ProtossBlaster/leapmotor-mate/releases/tag/v5.11.0
