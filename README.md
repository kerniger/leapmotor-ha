# leapmotor-ha

[![HACS Custom](https://img.shields.io/badge/HACS-Custom-orange.svg)](https://hacs.xyz/)
[![Open your Home Assistant instance and add this repository to HACS](https://my.home-assistant.io/badges/hacs_repository.svg)](https://my.home-assistant.io/redirect/hacs_repository/?owner=kerniger&repository=leapmotor-ha&category=integration)

Unofficial Home Assistant integration for Leapmotor vehicles.

This repository is the cleaned public version of the project. It does not
contain client certificates, private keys, captured tokens, account data,
research logs, or reverse-engineering workfiles.

## China support: 0.8.0b5 prerelease

**[Download the EU/CN beta 0.8.0b5](https://github.com/kerniger/leapmotor-ha/releases/tag/v0.8.0b5)**

The beta adds **China / Rest of the World** to setup within the existing
Leapmotor integration. Existing EU entries retain their configuration and entity
identities. **0.7.6 is the stable release; CN support is experimental.**

| Region | Available in the beta |
| --- | --- |
| Rest of the World (EU backend) | Existing telemetry, remote controls and integrations described below |
| China | Read-only telemetry and binary sensors, manual refresh, phone/SMS setup or expert session import, optional per-entry proxy |

China does not yet support vehicle controls, lock status, windows, climate
control, navigation, location tracking, history, ABRP, EVCC or vehicle images.
Entities depend on the signals returned by each vehicle. B05/T03 behavior has
synthetic test coverage; live CN validation of this combined release is still
outstanding. A previous standalone CN gateway connection failure remains
unresolved, so successful cloud connectivity is not guaranteed.

**Install:** Back up Home Assistant, open Leapmotor in HACS, choose
**Redownload**, enable prerelease versions if needed, select **0.8.0b5**, and
restart Home Assistant. Alternatively, use the release asset `leapmotor-ha.zip`.
The standalone `leapmotor_cn` beta is not migrated automatically; disable its
entry before setting up the same CN account in the shared integration.

Read the [CN setup, limitations and rollback guide](https://github.com/kerniger/leapmotor-ha/blob/v0.8.0b5/docs/cn/README.md).
For feedback, include model/year, HA version and the failing step or missing
entities. Never post session JSON, credentials, VINs or raw locations.

## December maintenance fixes

[Stable 0.7.6](https://github.com/kerniger/leapmotor-ha/releases/tag/v0.7.6) and
[EU/CN beta 0.8.0b5](https://github.com/kerniger/leapmotor-ha/releases/tag/v0.8.0b5)
restore parked charging with READY on when a cable is explicitly connected,
and recognize the reported B10 idle AC-cable combination for EVCC B.
A vehicle PIN can be supplied for one action without storing it in integration
configuration; existing stored-PIN behavior remains available. The lock dialog
prompts for a code when none is stored. Controls that cannot prompt explain the
matching action to use. A literal PIN in an automation or script is stored by HA.
Climate commands accept fan levels 8/9 only with a valid per-vehicle cloud
declaration. See the [upstream review](docs/upstream-review-20261219.md) for
Marco/Mate findings, adopted behavior and remaining candidates.

## October 22 follow-up

[Stable 0.7.5](https://github.com/kerniger/leapmotor-ha/releases/tag/v0.7.5) and
[EU/CN beta 0.8.0b4](https://github.com/kerniger/leapmotor-ha/releases/tag/v0.8.0b4)
correct A10 steering-wheel heating state for levels 1/2 and remote mode 3.
Other models keep their existing mapping; unknown A10 modes remain unknown.
B10 daily energy is withheld as `unreliable_source`, with raw values, mileage
and dates preserved. Daily energy scope is unconfirmed; today's and last week's
breakdowns are unchanged. CI now tests the declared HA minimum 2025.3.0 and
the newest release installable on Python 3.14, printing the resolved version.
Thanks to Mikado8231 for the heating fix and HA test-matrix contributions.

## October maintenance fixes

[Stable 0.7.4](https://github.com/kerniger/leapmotor-ha/releases/tag/v0.7.4) and
[EU/CN beta 0.8.0b3](https://github.com/kerniger/leapmotor-ha/releases/tag/v0.8.0b3)
add password recovery/reconfiguration, HA-local history dates, T03 daily Wh-to-kWh
conversion, and connected-idle/EVCC B for the observed T03 wallbox pause.
T03 charge-limit provenance and raw diagnostics help investigate remaining
limit/SOC inconsistencies. T03 charging-plan writes and the exact daily-energy
scope remain unverified. See the release notes for validation and limitations.

## September maintenance fixes

See the [0.7.3 / 0.8.0b2 changes and remaining investigations](docs/issue-fixes-20260923.md),
including T03 charge-control restrictions, daily-energy metadata and
raw diagnostic sensor defaults.

## Features — EU / Rest of the World

- Vehicle state, battery, range, odometer, charging, doors, windows, lock, GPS
  tracker, tire pressure, diagnostics, and mileage/energy history.
- Last-seven-days mileage and energy sensors expose normalized daily details and
  mark energy unavailable when the cloud returns an incomplete daily series.
  The window includes today and the preceding six calendar days. `energy_complete`
  validates field and mileage coverage only, not physical energy accuracy.
  B10 daily `accumulatedEnergyConsume` is demonstrably unreliable (#67):
  a day with 2.0 kWh driving consumption can report 0, and an aligned week
  reports 19 kWh versus 32.3 kWh driving. B10 daily `energy_kwh` and
  `driving_energy_kwh`, and the rolling energy total, therefore remain unknown
  with `energy_unavailable_reason: unreliable_source`. Original `energy_raw`,
  dates, mileage and coverage information remain available. `energy_complete`
  may still be true: coverage does not establish reliability. No scaling or
  replacement of historical statistics is applied. The `today_*` and weekly
  breakdown sources are unchanged; they are not substituted for missing days.
  The energy scope remains unconfirmed (`energy_scope: unconfirmed`).
  Other models retain their existing daily energy behavior. T03 daily energy
  uses Wh and is converted to kWh; `daily_detail.energy_raw` retains the source
  value and `energy_source_unit` describes its unit; `energy_unit` remains kWh.
  This conversion follows aligned daily/today readings and does not confirm scope.
  Daily `date` labels and history request windows use the Home Assistant timezone;
  the cloud's original day label remains in `daily_detail.source_date`.
- Vehicle READY/ON3 diagnostic based on signal `1258`.
- Native Home Assistant entities for sensors, binary sensors, lock, buttons,
  number, switch, image, and device tracker.
- Remote-control services for supported actions such as lock/unlock, charger
  unlock, climate, windows, trunk, sunshade, charge limit, and send destination
  to navigation.
- Charging schedule switch for enabling/disabling the existing schedule while
  preserving start time, end time, recurrence, and charge limit. Charge-limit
  and charging-schedule writes are not supported for T03 by this integration;
  use the vehicle or official app controls. Owners report that T03 app controls
  appear during active charging; that write path still needs a verified capture.
  Read-only T03 charge-limit values can be stale or defaults even while charging;
  their `reliability` attribute is `unverified` and `source` identifies the plan field.
- T03 wallbox pauses with the observed idle signal combination are reported as
  connected (`plugged_in`, EVCC `B`). Signal 1197 alone cannot identify DC on T03:
  its DC cable entity is unknown when that ambiguous flag is set. Before the
  first charging session, a connected cable may remain undetectable from cloud data.
- Invalid account credentials start Home Assistant reauthentication. The account
  menu also offers Reconfigure to replace the password proactively. Successful
  validation reloads the existing entry while preserving vehicles and settings.
  Certificate failures remain separate: repair app material in integration options.
- One-touch vehicle preparation services for immediate and scheduled climate,
  front-seat comfort, steering-wheel heat, mirror heat, and optional navigation
  sync on supported vehicles.
- Comfort controls for supported vehicles: steering wheel heating and mirror
  heating as switches, plus driver/passenger seat heating and ventilation as
  `0-3` level controls.
- Native climate on/off switch on vehicles that expose the climate state.
- Optional ABRP Generic Telemetry push and EVCC helper sensors.
- VIN-scoped multi-vehicle support for main-account and shared vehicles,
  including separate vehicle PIN and ABRP settings.
- Redacted diagnostics export for support, including account identifiers and
  remote-control secrets.
- Native HA unit metadata for standard measurements; EV consumption is exposed
  as `kWh/100 km` plus optional `mi/kWh` when the API provides it.
- HACS-ready release ZIP, translations, and brand assets.

## Important

- This is an unofficial project and is not affiliated with or endorsed by
  Leapmotor.
- Use at your own risk. No liability is accepted for account restrictions, API
  changes, failed commands, vehicle side effects, or any other consequence.
- Remote-control actions should only be used deliberately and in a safe vehicle
  state.
- Leapmotor can change the API at any time.

## Requirements — EU / Rest of the World

CN setup uses the separate phone/SMS or session-import flow described above.
The EU login path requires Leapmotor app client certificate material:

- `/config/leapmotor/app_cert.pem`
- `/config/leapmotor/app_key.pem`

These files are not included in this repository. Upload/paste them during setup
or place them in `/config/leapmotor` before setup. Uploaded/pasted files are
stored outside `custom_components`, so HACS updates do not remove them.

The certificate files are app/client-level material, not user-specific account
credentials. Your normal Leapmotor username/password are still required. A
Vehicle PIN is optional. Leave it empty to enter the PIN when you use a
control, or store it for one-tap controls.

Recommended account setup: create a second Leapmotor account, share the vehicle
to it in the official app, and use that shared account in Home Assistant. Using
the same account in Home Assistant and the mobile app can log the app out.

## Installation

Version 0.7 requires Home Assistant 2025.3 or newer because vehicle
configuration uses Home Assistant config subentries.

### HACS

Fast path:

[![Open your Home Assistant instance and add this repository to HACS](https://my.home-assistant.io/badges/hacs_repository.svg)](https://my.home-assistant.io/redirect/hacs_repository/?owner=kerniger&repository=leapmotor-ha&category=integration)

Manual path:

1. Open HACS in Home Assistant.
2. Open `Custom repositories`.
3. Add `https://github.com/kerniger/leapmotor-ha` as type `Integration`.
4. Install `Leapmotor`.
5. Restart Home Assistant.
6. Add the `Leapmotor` integration from `Settings -> Devices & services`.
7. Upload/paste `app_cert.pem` and `app_key.pem`, or place them in
   `/config/leapmotor` before setup.

### Manual

Copy `custom_components/leapmotor` to
`/config/custom_components/leapmotor`, restart Home Assistant, then add the
integration from `Settings -> Devices & services`.

## Configuration

- Email/password are required.
- App certificate/private key are required.
- Vehicle PIN is optional and configured per vehicle below the Leapmotor
  account entry. Leave it empty to keep the PIN out of Home Assistant config:
  the lock asks for it when you lock or unlock, and other controls accept it
  on the matching `leapmotor` action. A stored PIN keeps the previous one-tap
  behavior. Read-only data never needs a PIN. The integration does not save or
  log a PIN entered for a single action.
- ABRP live data is optional and configured separately per vehicle using that
  vehicle's ABRP Generic Token.
- Update intervals are configured in minutes. Runtime diagnostics expose the
  resulting interval in seconds, so a configured value of `60` appears as
  `3600` seconds. Use `1` for one-minute polling.
- Optional eco polling can slow cloud polling when every vehicle is clearly
  locked, parked, and unplugged. Its minimum interval is `5` minutes; disable
  eco polling if the normal one-minute interval should also apply while parked.
- If multiple vehicles are available, entities are created per VIN and services
  can target a vehicle by `vin` or a Leapmotor `entity_id`.
- Existing single-vehicle settings migrate automatically. On an existing
  multi-vehicle account, the previous account-wide ABRP token is not copied to
  every car; configure ABRP on the intended vehicle entries after upgrading.

## Notes

- The backend is polled, not streamed. Values can lag behind the real vehicle
  state; use the `Last refresh` sensor and diagnostic age attributes for
  automation decisions.
- Entity IDs are intentionally stable English slugs. Display names follow the
  Home Assistant language where translations are available.
- Existing unavailable entities from older versions are not removed
  automatically. Remove/re-add the integration if you want a clean entity set.
- GPS sign issues are corrected only when the mirrored coordinate is clearly
  closer to the configured Home Assistant home location. This covers known
  southern-latitude and western-longitude backend sign issues.
- Optional eco polling never wakes or controls the vehicle. It only changes how
  often the cloud backend is polled while the current vehicle state is clearly
  quiet.

## Services

The integration exposes actions under `leapmotor.*`. Vehicle-targeted actions
accept either `vin` or an existing Leapmotor `entity_id`. Actions that
physically control the vehicle need a Vehicle PIN. When a PIN is stored, omit
`pin` and the action behaves as before. When no PIN is stored, pass `pin` for
that call only; it is not written to the integration config or logged by this
integration. The lock entity also accepts the PIN from the Home Assistant lock
dialog (`code` on `lock.lock` / `lock.unlock`). Button, switch, and number
cards cannot ask for a PIN, so use the matching `leapmotor` action when no PIN
is stored. Availability can still depend on model, vehicle state, account
rights, and shared-car permissions.

A PIN typed into an automation or script is saved with that automation, and
Home Assistant can keep it in a trace. Use the lock dialog for interactive
lock and unlock when the PIN should not be stored.

| Service | PIN required | Purpose |
|---|---:|---|
| `leapmotor.lock` / `leapmotor.unlock` | yes | Lock or unlock vehicle |
| `leapmotor.unlock_charger` | yes | Unlock the charging connector before unplugging |
| `leapmotor.trunk_open` / `leapmotor.trunk_close` | yes | Open or close trunk |
| `leapmotor.find_car` | yes | Find vehicle |
| `leapmotor.windows_open` / `leapmotor.windows_close` | yes | Open or close windows |
| `leapmotor.sunshade_open` / `leapmotor.sunshade_close` | yes | Open or close sunshade |
| `leapmotor.ac_off` | yes | Climate off |
| `leapmotor.set_climate` | yes | Parameterised climate command |
| `leapmotor.set_climate_schedule` / `leapmotor.cancel_climate_schedule` | yes | Climate pre-conditioning schedule |
| `leapmotor.prepare_car` | yes | One-touch vehicle preparation |
| `leapmotor.set_prepare_car_schedule` / `leapmotor.cancel_prepare_car_schedule` | yes | Scheduled vehicle preparation |
| `leapmotor.quick_cool` / `leapmotor.quick_heat` | yes | Climate quick profiles |
| `leapmotor.windshield_defrost` | yes | Windshield defrost |
| `leapmotor.set_charge_limit` | yes | Set charge limit |
| `leapmotor.set_charging_schedule` | yes | Enable or disable the current charging schedule |
| `leapmotor.set_battery_preheat` | yes | Turn battery preheating on or off |
| `leapmotor.set_steering_wheel_heat` | yes | Turn steering-wheel heating on or off |
| `leapmotor.set_mirror_heat` | yes | Turn mirror heating on or off |
| `leapmotor.set_seat_comfort` | yes | Set seat heating or ventilation |
| `leapmotor.send_destination` | no | Send destination to navigation |
| `leapmotor.export_diagnostics` | no | Write redacted support JSON |

`windows_open` / `windows_close` accept optional `value` from `0` to `100`.
`sunshade_open` / `sunshade_close` accept optional `value` from `0` to `10`.
`set_climate` requires `mode` (`cold`, `hot`, `wind`, or `nohotcold`) and accepts optional
`temperature` (`18` to `32`), `fan_speed` (`1` to `7`, or up to `9` when declared by the vehicle), `recirculate`, and
`windshield_defrost`.
`set_climate_schedule` replaces all climate pre-conditioning schedules with one
entry. `start_time` must be in the future in the vehicle/app local time; `days`
uses the app mapping `0=Sunday` through `6=Saturday` and an empty list means a
one-time schedule.
`prepare_car` and `set_prepare_car_schedule` use the B10-verified one-touch
vehicle preparation command. They can combine climate, front-seat heating or
ventilation, steering-wheel heating, mirror heating, and an optional navigation
destination. Schedule writes replace all prepare-car schedules with one entry;
`cancel_prepare_car_schedule` sends an empty schedule list.
Battery preheating, steering-wheel heat, mirror heat, seat comfort, and the
charging schedule remain stateful entities. When no PIN is stored, change them
with `leapmotor.set_battery_preheat`, `leapmotor.set_steering_wheel_heat`,
`leapmotor.set_mirror_heat`, `leapmotor.set_seat_comfort`, or
`leapmotor.set_charging_schedule`.
`set_charge_limit` requires `charge_limit_percent`. `set_charging_schedule`,
`set_battery_preheat`, `set_steering_wheel_heat`, and `set_mirror_heat` require
`enabled`. `set_seat_comfort` requires `position` (`driver` or `passenger`),
`mode` (`heat` or `ventilation`), and `level` (`0` to `3`). `send_destination` requires
`name`, `latitude`, and `longitude`; `address` is optional.

Disable the charging schedule when a PIN is stored:

```yaml
action: switch.turn_off
target:
  entity_id: switch.c10_charging_schedule
```

Disable it when no PIN is stored:

```yaml
action: leapmotor.set_charging_schedule
data:
  entity_id: switch.c10_charging_schedule
  enabled: false
  pin: "1234"
```

Unlock the charging connector without a stored PIN:

```yaml
action: leapmotor.unlock_charger
data:
  entity_id: sensor.c10_battery
  pin: "1234"
```

Heat the cabin to 26°C:

```yaml
action: leapmotor.set_climate
data:
  entity_id: sensor.c10_battery
  mode: hot
  temperature: 26
  fan_speed: 4
  recirculate: true
```

Schedule cabin pre-conditioning for Monday morning:

```yaml
action: leapmotor.set_climate_schedule
data:
  entity_id: sensor.c10_battery
  start_time: "2026-06-09 07:30:00"
  mode: hot
  temperature: 26
  fan_speed: 4
  days: [1]
```

Prepare the car immediately with cooling and seat ventilation:

```yaml
action: leapmotor.prepare_car
data:
  entity_id: sensor.c10_battery
  mode: cold
  temperature: 18
  fan_speed: 7
  recirculate: true
  driver_seat: ventilation
  driver_seat_level: 3
  passenger_seat: ventilation
  passenger_seat_level: 3
```

Send a destination:

```yaml
action: leapmotor.send_destination
data:
  entity_id: device_tracker.c10_location
  name: Bern Bahnhof
  address: Bahnhofplatz, Bern, Schweiz
  latitude: 46.94809
  longitude: 7.43914
```

## ABRP And EVCC

ABRP telemetry is optional and disabled by default. Open the configuration for
the intended vehicle below the Leapmotor account, enable `ABRP live data`, and
enter that car's ABRP Generic Token. Users do not need to request or enter an
ABRP API key. Each token is kept VIN-scoped so telemetry from another vehicle
cannot be sent to it.

EVCC can consume the Leapmotor data through Home Assistant entities. Useful
entities include SOC, range, plug state, active charging, `evcc_status`,
charging power/current/voltage, odometer, and `charging_finish_time`.

## Troubleshooting

- HACS install issues: add this repository as type `Integration`, then restart
  Home Assistant.
- Certificate/login issues: upload/paste both PEM files or place them as
  `/config/leapmotor/app_cert.pem` and `/config/leapmotor/app_key.pem`.
- Login `code 21` / incorrect account or password: if the same credentials work
  in the official app, log out fully and change/reset the password once in the
  official Leapmotor app, then retry Home Assistant.
- App logout issues: use a second Leapmotor account with shared vehicle access.
- Stale or wrong values: press `Refresh data`, check `Last refresh`, then run
  `leapmotor.export_diagnostics`.
- Remote-control issues: enter the Vehicle PIN in the lock dialog or on the
  leapmotor action, or store it for one-tap controls, and check
  account/shared-car permissions.

### Debug Logging

For troubleshooting, enable Home Assistant debug logging for the integration:

```yaml
logger:
  default: info
  logs:
    custom_components.leapmotor: debug
```

Restart Home Assistant after changing `configuration.yaml`. Debug logs are
intended to show sanitized API status codes, polling mode changes, update
reasons, and integration flow details. Do not publish full Home Assistant logs
without checking them for account data, VINs, locations, tokens, or certificate
material first. For public issues, prefer `leapmotor.export_diagnostics`.

## Screenshots

Installation screenshots are stored in `docs/screenshots`.

## Related Projects

- [leapmotor-mate](https://github.com/ProtossBlaster/leapmotor-mate) is a
  self-hosted companion with trip tracking, charge logging, pricing, exports,
  schedules, and its own web UI. It is a good fit when you want TeslaMate-style
  history alongside Home Assistant. This integration stays focused on native
  Home Assistant entities and services.

## Special Thanks

Special thanks to [sbstn-0x2a](https://github.com/sbstn-0x2a) for validating and
sharing additional Leapmotor raw-signal mappings across charging, doors,
climate, heating, seating, range, and diagnostics.

Special thanks to [markoceri](https://github.com/markoceri) for the public
Leapmotor API and certificate research that helped cross-check this integration.

## Legal

See [LEGAL.md](LEGAL.md) and [SECURITY.md](SECURITY.md) before publishing logs,
diagnostics, or modified builds.

## License

MIT. See [LICENSE](LICENSE).
