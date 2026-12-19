"""Offline regressions for December charging, per-call PINs and fan metadata."""
from concurrent.futures import ThreadPoolExecutor
import json
from threading import Barrier
import unittest
from unittest.mock import Mock

from test_status_path_fallback import api


class ReadyChargingTests(unittest.TestCase):
    def normalize(self, model="A10", **changes):
        signals = {"1010": 0, "1319": 0, "1258": 1, "1149": 1,
                   "1197": 1, "1178": -100, "1177": 598, "1200": 45}
        signals.update(changes)
        return api.normalize_vehicle(api.Vehicle("SYNTHETIC", None, model, None, False),
                                     {"data": {"signal": signals}}, None)["charging"]

    def test_dc_charging_with_ready_on_keeps_cable_power_and_time(self):
        for ready in (0, 1, "1"):
            result = self.normalize(**{"1258": ready})
            self.assertTrue(result["is_charging"])
            self.assertTrue(result["is_plugged_in"])
            self.assertEqual(result["charging_power_kw"], 59.8)
            self.assertEqual(result["remaining_charge_minutes"], 45)
            self.assertEqual(result["connection_state"], "charging")

    def test_motion_and_disconnected_frames_still_cannot_charge(self):
        for changed in ({"1010": 1}, {"1010": 2}, {"1010": 3}, {"1319": 1},
                        {"1149": 0, "47": 1}, {"1149": 5},
                        {"1149": None, "47": 1}):
            with self.subTest(changed=changed):
                result = self.normalize(**changed)
                self.assertFalse(result["is_charging"])
                self.assertFalse(result["is_plugged_in"])
                self.assertEqual(result["charging_power_kw"], 0)

    def test_ready_connected_idle_does_not_invent_charging(self):
        for connection in (1, 2, 3, 4):
            result = self.normalize(**{"1149": connection, "1178": 0, "1200": 0})
            self.assertTrue(result["is_plugged_in"])
            self.assertFalse(result["is_charging"])


class DeclaredFanTests(unittest.TestCase):
    def config(self, top="9", **extra):
        return {"valid": True, "HVAC": {"fan": {"min": "1", "max": top}}, **extra}

    def test_only_valid_whole_declared_ranges_expand_the_limit(self):
        for config, expected in ((None, 7), ({}, 7), (self.config(), 9),
                                 (self.config("8"), 8), (self.config("5"), 7),
                                 (self.config("100"), 9), (self.config("9.5"), 7),
                                 (self.config(True), 7), (self.config(valid="true"), 7),
                                 (self.config(valid=False), 7), (self.config("9"*5000), 7),
                                 ({"valid": True, "HVAC": []}, 7)):
            with self.subTest(expected=expected):
                self.assertEqual(api.climate_fan_speed_max(config), expected)

    def test_fan_limit_reaches_all_existing_climate_commands(self):
        client = api.LeapmotorApiClient(username="synthetic", password="synthetic")
        self.addCleanup(client.close)
        vehicle = api.Vehicle("SYNTHETIC", None, "B10", None, False, func_config=self.config())
        client._find_vehicle_by_vin = Mock(return_value=vehicle)
        client._remote_control = Mock(return_value={"code": 0})
        client._remote_control_raw = Mock(return_value={"code": 0})
        commands = (
            (client.ac_on, {"windlevel": 9}),
            (client.set_climate, {"mode": "cold", "fan_speed": 9}),
            (client.set_climate_schedule, {"start_time": "2030-01-01 12:00:00", "mode": "cold", "fan_speed": 9}),
            (client.prepare_car, {"fan_speed": 9}),
            (client.set_prepare_car_schedule, {"start_time": "2030-01-01 12:00:00", "fan_speed": 9}),
        )
        for command, kwargs in commands:
            with self.subTest(command=command.__name__):
                command(vehicle.vin, **kwargs)
                vehicle.func_config = None
                with self.assertRaises((ValueError, api.LeapmotorApiError)):
                    command(vehicle.vin, **kwargs)
                vehicle.func_config = self.config()
        normalized = api.normalize_vehicle(vehicle, {"data": {}}, None)
        self.assertEqual(normalized["vehicle"]["climate_fan_speed_max"], 9)


class PinIsolationTests(unittest.TestCase):
    def test_parallel_executor_calls_do_not_share_pin_context(self):
        client = api.LeapmotorApiClient(username="synthetic", password="synthetic")
        self.addCleanup(client.close)
        client.set_vehicle_operation_passwords({"SYNTHETIC-A": "1111", "SYNTHETIC-B": "2222"})
        barrier = Barrier(2)
        def invoke(vin, pin):
            def action():
                barrier.wait(timeout=5)
                return client.operation_password_for_vin(vin)
            result = api.call_with_operation_password(action, pin)
            return result, client.operation_password_for_vin(vin)
        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(invoke, "SYNTHETIC-A", "135790")
            second = pool.submit(invoke, "SYNTHETIC-B", "246801")
            self.assertEqual(first.result(), ("135790", "1111"))
            self.assertEqual(second.result(), ("246801", "2222"))
        self.assertIsNone(api._ONESHOT_OPERATION_PASSWORD.get())

    def test_remote_error_echoes_are_redacted_without_altering_opaque_ids(self):
        client = api.LeapmotorApiClient(username="synthetic", password="synthetic")
        self.addCleanup(client.close)
        body = json.dumps({"code": 0, "message": "ok 135790", "data": {
            "remoteCtlId": "job-135790-opaque", "error": "135790", "pin": "135790"}})
        result = api.call_with_operation_password(client._parse_api_body, "135790", 200, body, "remote test")
        self.assertEqual(result["message"], "ok ***")
        self.assertEqual(result["data"]["remoteCtlId"], "job-135790-opaque")
        self.assertEqual(result["data"]["error"], "***")
        self.assertEqual(result["data"]["pin"], "***")
        self.assertNotIn("135790", repr(client.last_api_results))
