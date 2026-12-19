"""Offline HA regressions for diagnostics, entity defaults and service boundaries.

Run separately from unit tests: python tools/ha_issue_runtime.py -v
CI runs it against homeassistant 2025.3.0 (minimum) and the latest release;
all vehicle data is synthetic.
"""
import asyncio
from copy import deepcopy
import json
from pathlib import Path
import shutil
import sys
import tempfile
import types
import unittest
from unittest.mock import AsyncMock, Mock, patch

from homeassistant import auth, config_entries, loader
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import area_registry, device_registry, entity_registry, frame
from homeassistant.setup import async_setup_component

ROOT = Path(__file__).resolve().parents[1]
VIN = "SYNTHETIC-VIN-123456"


class IssueRuntimeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.directory = tempfile.TemporaryDirectory(prefix="leapmotor-issues-")
        self.addCleanup(self.directory.cleanup)
        target = Path(self.directory.name) / "custom_components" / "leapmotor"
        shutil.copytree(ROOT / "custom_components/leapmotor", target,
                        ignore=shutil.ignore_patterns("__pycache__"))
        package = types.ModuleType("custom_components")
        package.__path__ = [str(target.parent)]
        for name in list(sys.modules):
            if name == "custom_components" or name.startswith("custom_components."):
                del sys.modules[name]
        sys.modules["custom_components"] = package
        self.hass = HomeAssistant(self.directory.name)
        self.hass.config.skip_pip = True
        loader.async_setup(self.hass)
        self.hass.config_entries = config_entries.ConfigEntries(self.hass, {})
        await self.hass.config_entries.async_initialize()
        # Newer Home Assistant releases set these helpers up before loading registries.
        for helper in (frame, device_registry):
            if hasattr(helper, "async_setup"):
                helper.async_setup(self.hass)
        await asyncio.gather(area_registry.async_load(self.hass),
                             device_registry.async_load(self.hass),
                             entity_registry.async_load(self.hass))
        self.hass.auth = await auth.auth_manager_from_config(self.hass, [], [])
        await async_setup_component(self.hass, "persistent_notification", {})
        # No cloud/network access is needed by this regression suite.
        self.network = patch("socket.socket.connect", side_effect=AssertionError("Unexpected network access"))
        self.network.start()
        self.addCleanup(self.network.stop)
        from custom_components.leapmotor import api
        self.api = api
        self.client = api.LeapmotorApiClient(username="synthetic", password="synthetic")
        self.addCleanup(self.client.close)
        self.client._remote_control_raw = Mock(return_value={"code": 0})
        self.client._find_vehicle_by_vin = Mock(return_value=api.Vehicle(VIN, None, "T03", "Private Owner", False))
        self.client.get_vehicle_status = Mock()
        self.client.last_api_results = {"remote_control": {"remote_ctl_id": "private-remote-session"}}
        self.client.user_id = "private-user-123456"
        self.client.fetch_data = Mock()
        self.factory = patch("custom_components.leapmotor.LeapmotorApiClient", return_value=self.client)
        self.factory.start()
        self.addCleanup(self.factory.stop)

    async def asyncTearDown(self):
        await self.hass.async_stop(force=True)

    async def load_entry(self, model="T03", pin="1234"):
        vehicle = self.api.Vehicle(VIN, "private-car-123456", model, "Private Owner", False)
        self.client._find_vehicle_by_vin.return_value = vehicle
        result = self.api.normalize_vehicle(vehicle, {"data": {
            "signal": {"1204": 75, "1939": 0, **({"1816": 0} if model == "A10" else {})}, "ptcState": 2,
            "chargesocSetting": 95, "chargeTimeSetting": "00:00"}}, None)
        result["diagnostics"].update(available_energy_kwh=36.13, climate_air_direction=0)
        self.client.fetch_data.return_value = {"vehicles": {VIN: result}}
        entry = config_entries.ConfigEntry(
            domain="leapmotor", title="Private Account Title", version=1, minor_version=1,
            data={"username": "synthetic", "password": "private-password", "device_id": "synthetic",
                  "operation_password": pin}, options={}, unique_id="synthetic",
            source="user", discovery_keys=types.MappingProxyType({}), subentries_data=None,
        )
        await self.hass.config_entries.async_add(entry)
        await self.hass.async_block_till_done()
        self.assertEqual(entry.state, config_entries.ConfigEntryState.LOADED)
        return entry

    def assert_private_values_absent(self, result):
        encoded = json.dumps(result)
        for value in (VIN, "Private Owner", "Private Account Title", "private-remote-session",
                      "private-password", "private-car-123456", "private-user-123456"):
            self.assertNotIn(value, encoded)
        self.assertIn("***123456", encoded)

    async def test_both_diagnostics_exports_redact_nested_values_without_mutation(self):
        entry = await self.load_entry()
        from custom_components.leapmotor.diagnostics import async_get_config_entry_diagnostics
        coordinator = self.hass.data["leapmotor"][entry.entry_id]
        nested = {"items": [{"VIN": VIN, "nickname": "Private Owner",
                             "remoteCtlId": "private-remote-session"}]}
        coordinator.data["vehicles"][VIN]["history"]["nested"] = nested
        coordinator.client.last_api_results["nested"] = nested
        before = deepcopy(coordinator.data)
        result = await async_get_config_entry_diagnostics(self.hass, entry)
        self.assert_private_values_absent(result)
        self.assertEqual(result["entry"]["vehicle_subentries"][0]["title"], "**REDACTED**")
        self.assertEqual(result["entry"]["vehicle_subentries"][0]["data"]["vin"], "***123456")
        await self.hass.services.async_call("leapmotor", "export_diagnostics",
                                          {"filename": "issue-regression.json"}, blocking=True)
        exported = json.loads((Path(self.directory.name) / "leapmotor/issue-regression.json").read_text())
        self.assert_private_values_absent(exported)
        self.assertEqual(coordinator.data, before)

    async def test_t03_controls_absent_and_service_rejected(self):
        entry = await self.load_entry()
        registry = entity_registry.async_get(self.hass)
        self.assertIsNone(registry.async_get_entity_id("number", "leapmotor", f"{VIN}_charge_limit_setting"))
        self.assertIsNone(registry.async_get_entity_id("switch", "leapmotor", f"{VIN}_charging_schedule"))
        limit_id = registry.async_get_entity_id("sensor", "leapmotor", f"{VIN}_charge_limit_percent")
        self.assertEqual(self.hass.states.get(limit_id).state, "95")
        with self.assertRaisesRegex(HomeAssistantError, "not supported.*T03"):
            await self.hass.services.async_call("leapmotor", "set_charge_limit",
                {"vin": VIN, "charge_limit_percent": 80}, blocking=True)
        self.client.get_vehicle_status.assert_not_called()
        self.client._remote_control_raw.assert_not_called()

    async def test_other_models_keep_controls(self):
        await self.load_entry("B10")
        registry = entity_registry.async_get(self.hass)
        self.assertIsNotNone(registry.async_get_entity_id("number", "leapmotor", f"{VIN}_charge_limit_setting"))
        self.assertIsNotNone(registry.async_get_entity_id("switch", "leapmotor", f"{VIN}_charging_schedule"))

    async def test_ready_dc_charge_and_b10_pause_reach_entities(self):
        entry = await self.load_entry("A10")
        coordinator = self.hass.data["leapmotor"][entry.entry_id]
        registry = entity_registry.async_get(self.hass)
        for model, signals, expected in (
            ("A10", {"1010": 0, "1319": 0, "1258": 1, "1149": 1,
                     "1197": 1, "1178": -100, "1177": 598, "1200": 45}, ("C", "on", "on", "59.8")),
            ("A10", {"1010": 3, "1258": 1, "1149": 1, "1178": -100, "1177": 598}, ("A", "off", "off", "0.0")),
            ("B10", {"1149": 0, "47": 1, "1197": 0, "1178": 0, "1177": 400}, ("B", "on", "off", "0.0")),
            ("B10", {"1149": 0, "47": 0, "1197": 0, "1178": 0.4, "1177": 400}, ("A", "off", "off", "0.0")),
        ):
            vehicle = self.api.Vehicle(VIN, None, model, None, False)
            data = self.api.normalize_vehicle(vehicle, {"data": {"signal": signals}}, None)
            self.client.fetch_data.return_value = {"vehicles": {VIN: data}}
            await coordinator.async_refresh()
            await self.hass.async_block_till_done()
            for domain, key, state in zip(
                ("sensor", "binary_sensor", "binary_sensor", "sensor"),
                ("evcc_status", "is_plugged_in", "is_charging", "charging_power_kw"), expected,
            ):
                entity_id = registry.async_get_entity_id(domain, "leapmotor", f"{VIN}_{key}")
                self.assertEqual(self.hass.states.get(entity_id).state, state)

    async def test_optional_pin_service_and_lock_dialog_do_not_save_pin(self):
        entry = await self.load_entry("C10", pin="")
        self.client.token = "synthetic-token"
        self.client._ensure_account_cert_files = Mock()
        coordinator = self.hass.data["leapmotor"][entry.entry_id]
        seen = []
        def remote(**kwargs):
            seen.append((kwargs["vin"], self.client.operation_password_for_vin(kwargs["vin"])))
            return {"code": 0, "message": "ok"}
        self.client._remote_control_raw.side_effect = remote
        with patch.object(coordinator, "remote_action_cooldown_remaining", return_value=0):
            with self.assertRaisesRegex(HomeAssistantError, "PIN is required"):
                await self.hass.services.async_call("leapmotor", "unlock", {"vin": VIN}, blocking=True)
            self.assertEqual(seen, [])
            await self.hass.services.async_call("leapmotor", "unlock",
                {"vin": VIN, "pin": "135790"}, blocking=True)
            registry = entity_registry.async_get(self.hass)
            lock_id = registry.async_get_entity_id("lock", "leapmotor", f"{VIN}_vehicle_lock")
            self.assertIsNotNone(lock_id)
            await self.hass.services.async_call("lock", "lock",
                {"entity_id": lock_id, "code": "246801"}, blocking=True)
            for service in ("set_battery_preheat", "set_steering_wheel_heat", "set_mirror_heat"):
                await self.hass.services.async_call("leapmotor", service,
                    {"vin": VIN, "pin": "135790", "enabled": True}, blocking=True)
            await self.hass.services.async_call("leapmotor", "set_seat_comfort",
                {"vin": VIN, "pin": "135790", "position": "driver", "mode": "heat", "level": 2}, blocking=True)
        self.assertEqual(seen[:2], [(VIN, "135790"), (VIN, "246801")])
        self.assertEqual(len(seen), 6)
        self.assertIsNone(self.client.operation_password_for_vin(VIN))
        from custom_components.leapmotor.diagnostics import async_get_config_entry_diagnostics
        diagnostics = await async_get_config_entry_diagnostics(self.hass, entry)
        for secret in ("135790", "246801"):
            self.assertNotIn(secret, json.dumps(diagnostics))
            self.assertNotIn(secret, repr(entry.data))
            self.assertNotIn(secret, repr(entry.subentries))

    async def test_pin_in_transport_error_is_not_in_ha_error_or_diagnostics(self):
        entry = await self.load_entry("C10", pin="")
        self.client.token = "synthetic-token"
        self.client._ensure_account_cert_files = Mock()
        self.client._remote_control_raw.side_effect = RuntimeError("transport echoed 135790")
        with self.assertRaises(HomeAssistantError) as raised:
            await self.hass.services.async_call("leapmotor", "unlock",
                {"vin": VIN, "pin": "135790"}, blocking=True)
        self.assertNotIn("135790", str(raised.exception))
        self.assertTrue(raised.exception.__suppress_context__)
        coordinator = self.hass.data["leapmotor"][entry.entry_id]
        self.assertNotIn("135790", repr(coordinator.data))
        self.assertIsNone(self.client.operation_password_for_vin(VIN))

    async def test_a10_heating_state_reaches_switch_and_binary_sensor(self):
        entry = await self.load_entry("A10")
        coordinator = self.hass.data["leapmotor"][entry.entry_id]
        registry = entity_registry.async_get(self.hass)
        vehicle = self.api.Vehicle(VIN, None, "A10", None, False)
        for value, expected in ((3, "on"), (0, "off"), (1, "on"), (2, "on"), (255, "unknown")):
            data = self.api.normalize_vehicle(vehicle, {"data": {"signal": {"1816": value}}}, None)
            self.client.fetch_data.return_value = {"vehicles": {VIN: data}}
            await coordinator.async_refresh()
            await self.hass.async_block_till_done()
            for domain, key in (("switch", "steering_wheel_heat"), ("binary_sensor", "steering_wheel_heating")):
                entity_id = registry.async_get_entity_id(domain, "leapmotor", f"{VIN}_{key}")
                self.assertIsNotNone(entity_id)
                self.assertEqual(self.hass.states.get(entity_id).state, expected)

    async def test_b10_unreliable_energy_reaches_entities_with_raw_detail(self):
        entry = await self.load_entry("B10")
        coordinator = self.hass.data["leapmotor"][entry.entry_id]
        registry = entity_registry.async_get(self.hass)
        vehicle = self.api.Vehicle(VIN, None, "B10", None, False)
        data = self.api.normalize_vehicle(vehicle, {"data": {}}, None, mileage_json={"data": {
            "totalAccumulatedMileage": 17,
            "detail": [{"accumulatedMileage": 17, "accumulatedEnergyConsume": 0}]}})
        self.client.fetch_data.return_value = {"vehicles": {VIN: data}}
        await coordinator.async_refresh()
        await self.hass.async_block_till_done()
        for key, expected in (("last_7_days_energy_kwh", "unknown"), ("last_7_days_mileage_km", "17")):
            entity_id = registry.async_get_entity_id("sensor", "leapmotor", f"{VIN}_{key}")
            state = self.hass.states.get(entity_id)
            self.assertEqual(state.state, expected)
            self.assertEqual(state.attributes["energy_unavailable_reason"], "unreliable_source")
            self.assertTrue(state.attributes["energy_complete"])
            self.assertEqual(state.attributes["energy_scope"], "unconfirmed")
            self.assertEqual(state.attributes["daily_detail"][0]["energy_raw"], 0)

    async def test_t03_wallbox_pause_reaches_evcc_and_cable_entities(self):
        entry = await self.load_entry()
        coordinator = self.hass.data["leapmotor"][entry.entry_id]
        registry = entity_registry.async_get(self.hass)
        vehicle = self.api.Vehicle(VIN, None, "T03", None, False)
        for signals, expected in (
            ({"1149": 2, "1178": -8, "1197": 0, "1200": 120}, ("C", "on", "off")),
            ({"1149": 0, "1178": 0, "1197": 1, "1200": 0}, ("B", "on", "unknown")),
            ({"1149": 2, "1178": -8, "1197": 0, "1200": 60}, ("C", "on", "off")),
            ({"1149": 0, "1178": 0, "1197": 0, "1200": 0}, ("A", "off", "off")),
        ):
            data = self.api.normalize_vehicle(vehicle, {"data": {"signal": signals}}, None)
            self.client.fetch_data.return_value = {"vehicles": {VIN: data}}
            await coordinator.async_refresh()
            await self.hass.async_block_till_done()
            for domain, key, state in zip(
                ("sensor", "binary_sensor", "binary_sensor"),
                ("evcc_status", "is_plugged_in", "dc_cable_connected"), expected,
            ):
                entity_id = registry.async_get_entity_id(domain, "leapmotor", f"{VIN}_{key}")
                self.assertEqual(self.hass.states.get(entity_id).state, state)

    async def test_rejected_credentials_start_reauth_and_preserve_entry_on_success(self):
        entry = await self.load_entry()
        coordinator = self.hass.data["leapmotor"][entry.entry_id]
        before_data, before_options = dict(entry.data), dict(entry.options)
        before_subentries = dict(entry.subentries)
        self.client.fetch_data.side_effect = self.api.LeapmotorAuthError("Leapmotor login failed: Incorrect account or password")
        await coordinator.async_refresh()
        await self.hass.async_block_till_done()
        self.assertFalse(coordinator.last_update_success)
        self.assertEqual(coordinator.integration_status["last_update_error_code"], "invalid_auth")
        flows = self.hass.config_entries.flow.async_progress()
        self.assertEqual(len(flows), 1)
        flow_id = flows[0]["flow_id"]
        self.assertEqual(flows[0]["step_id"], "reauth_confirm")
        with patch("custom_components.leapmotor.config_flow.validate_input",
                   side_effect=self.api.LeapmotorAuthError("incorrect password")):
            failed = await self.hass.config_entries.flow.async_configure(flow_id, {"password": "bad"})
        self.assertEqual(failed["errors"], {"base": "invalid_auth"})
        self.assertEqual(dict(entry.data), before_data)
        self.client.fetch_data.side_effect = None
        with patch("custom_components.leapmotor.config_flow.validate_input", new=AsyncMock(return_value={})) as validate:
            result = await self.hass.config_entries.flow.async_configure(flow_id, {"password": "replacement"})
        self.assertEqual(result["reason"], "reauth_successful")
        await self.hass.async_block_till_done()
        self.assertEqual(dict(entry.data), {**before_data, "password": "replacement"})
        self.assertEqual(dict(entry.options), before_options)
        self.assertEqual(dict(entry.subentries), before_subentries)
        self.assertEqual(validate.call_args.args[1]["username"], before_data["username"])
        self.assertEqual(validate.call_args.args[1]["device_id"], before_data["device_id"])
        self.assertEqual(entry.state, config_entries.ConfigEntryState.LOADED)

    async def test_certificate_and_transient_failures_do_not_start_password_reauth(self):
        entry = await self.load_entry()
        coordinator = self.hass.data["leapmotor"][entry.entry_id]
        for error in (self.api.LeapmotorMissingAppCertError("missing app certificate"),
                      self.api.LeapmotorAccountCertError("account certificate failed"),
                      self.api.LeapmotorApiError("service unavailable")):
            with self.subTest(error=type(error).__name__):
                self.client.fetch_data.side_effect = error
                await coordinator.async_refresh()
                await self.hass.async_block_till_done()
                self.assertFalse(coordinator.last_update_success)
                self.assertEqual(self.hass.config_entries.flow.async_progress(), [])

    async def test_account_reconfigure_updates_password_and_rejects_certificate_failure(self):
        entry = await self.load_entry()
        result = await self.hass.config_entries.flow.async_init(
            "leapmotor", context={"source": "reconfigure", "entry_id": entry.entry_id})
        self.assertEqual(result["step_id"], "reconfigure")
        flow_id = result["flow_id"]
        for error, expected in ((self.api.LeapmotorMissingAppCertError("missing"), "missing_app_cert"),
                                (self.api.LeapmotorAccountCertError("bad certificate"), "account_cert_error"),
                                (self.api.LeapmotorApiError("offline"), "api_refresh_failed")):
            with patch("custom_components.leapmotor.config_flow.validate_input", side_effect=error):
                result = await self.hass.config_entries.flow.async_configure(flow_id, {"password": "replacement"})
            self.assertEqual(result["errors"], {"base": expected})
            self.assertEqual(entry.data["password"], "private-password")
        with patch("custom_components.leapmotor.config_flow.validate_input", new=AsyncMock(return_value={})):
            result = await self.hass.config_entries.flow.async_configure(flow_id, {"password": "replacement"})
        self.assertEqual(result["reason"], "reconfigure_successful")
        await self.hass.async_block_till_done()
        self.assertEqual(entry.data["password"], "replacement")
        self.assertEqual(entry.state, config_entries.ConfigEntryState.LOADED)

    async def test_sensor_classes_raw_defaults_and_user_override_survive_reload(self):
        entry = await self.load_entry()
        from homeassistant.components.sensor.const import DEVICE_CLASS_STATE_CLASSES, SensorDeviceClass, SensorStateClass
        self.assertIn(SensorStateClass.MEASUREMENT, DEVICE_CLASS_STATE_CLASSES[SensorDeviceClass.ENERGY_STORAGE])
        registry = entity_registry.async_get(self.hass)
        energy_id = registry.async_get_entity_id("sensor", "leapmotor", f"{VIN}_available_energy_kwh")
        energy = self.hass.states.get(energy_id)
        self.assertEqual(energy.state, "36.13")
        self.assertEqual(energy.attributes["device_class"], "energy_storage")
        self.assertEqual(energy.attributes["state_class"], "measurement")
        for suffix in ("ptc_state", "climate_air_direction"):
            entity_id = registry.async_get_entity_id("sensor", "leapmotor", f"{VIN}_{suffix}")
            self.assertEqual(registry.async_get(entity_id).disabled_by, entity_registry.RegistryEntryDisabler.INTEGRATION)
            self.assertIsNone(self.hass.states.get(entity_id))
        ptc_id = registry.async_get_entity_id("sensor", "leapmotor", f"{VIN}_ptc_state")
        registry.async_update_entity(ptc_id, disabled_by=None)
        await self.hass.config_entries.async_reload(entry.entry_id)
        await self.hass.async_block_till_done()
        self.assertIsNone(registry.async_get(ptc_id).disabled_by)
        self.assertEqual(self.hass.states.get(ptc_id).state, "2")
        mode_id = registry.async_get_entity_id("sensor", "leapmotor", f"{VIN}_ac_operation_mode")
        mode = self.hass.states.get(mode_id)
        self.assertEqual(mode.state, "auto")
        self.assertEqual(mode.attributes["device_class"], "enum")
        self.assertEqual(mode.attributes["options"], ["auto", "manual"])


if __name__ == "__main__":
    unittest.main()
