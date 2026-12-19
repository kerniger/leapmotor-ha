"""Tests for one-shot vehicle PINs that must not be stored or logged."""

from __future__ import annotations

import importlib
import json
import logging
from pathlib import Path
import sys
import tempfile
import types
import unittest

ROOT = Path(__file__).parents[1]
if "custom_components" not in sys.modules:
    custom_components = types.ModuleType("custom_components")
    custom_components.__path__ = [str(ROOT / "custom_components")]
    sys.modules["custom_components"] = custom_components
if "custom_components.leapmotor" not in sys.modules:
    leapmotor = types.ModuleType("custom_components.leapmotor")
    leapmotor.__path__ = [str(ROOT / "custom_components" / "leapmotor")]
    sys.modules["custom_components.leapmotor"] = leapmotor

api = importlib.import_module("custom_components.leapmotor.api")

SENTINEL = "PIN-NOT-LOGGED-9f3a"


class _LogCapture(logging.Handler):
    def __init__(self) -> None:
        super().__init__(level=logging.DEBUG)
        self.messages: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.messages.append(record.getMessage())


class OneshotPinTests(unittest.TestCase):
    """A PIN supplied for one action must not stick around or appear in logs."""

    def test_blank_pin_is_not_a_one_shot_value(self) -> None:
        self.assertIsNone(api.oneshot_operation_password(None))
        self.assertIsNone(api.oneshot_operation_password("   "))
        self.assertEqual(api.oneshot_operation_password(" 1234 "), "1234")

    def test_redact_secrets_removes_supplied_values(self) -> None:
        message = f"remote failed for {SENTINEL} and code 0"
        self.assertEqual(
            api.redact_secrets(message, (SENTINEL, "12", None)),
            "remote failed for *** and code 0",
        )
        self.assertEqual("code ***", api.redact_secrets("code 0", ("0",)))

    def test_oneshot_pin_is_used_then_forgotten_and_not_logged(self) -> None:
        client, bodies = self._client()
        logger = logging.getLogger("custom_components.leapmotor")
        capture = _LogCapture()
        logger.addHandler(capture)
        logger.setLevel(logging.DEBUG)
        self.addCleanup(logger.removeHandler, capture)

        result = api.call_with_operation_password(client.lock_vehicle, f"  {SENTINEL}  ", "VIN-A")

        self.assertEqual(result["message"], "ok")
        self.assertTrue(bodies)
        self.assertNotIn(SENTINEL, "\n".join(bodies))
        self.assertIsNone(client.operation_password)
        self.assertIsNone(client.operation_password_for_vin("VIN-A"))
        self.assertEqual(client.operation_password_for_vin("VIN-OTHER"), "2222")
        self.assertIsNone(api._ONESHOT_OPERATION_PASSWORD.get())
        self.assertNotIn(SENTINEL, "\n".join(capture.messages))
        self.assertNotIn(SENTINEL, repr(client.last_api_results))
        self.assertNotIn(SENTINEL, repr(client.__dict__))

    def test_server_echo_of_oneshot_pin_is_redacted(self) -> None:
        client, _bodies = self._client(message=f"bad pin {SENTINEL}", code=7)
        with self.assertRaises(api.LeapmotorAuthError) as raised:
            api.call_with_operation_password(client.lock_vehicle, SENTINEL, "VIN-A")
        self.assertNotIn(SENTINEL, str(raised.exception))
        self.assertNotIn(SENTINEL, repr(client.last_api_results))
        self.assertIsNone(client.operation_password_for_vin("VIN-A"))
        self.assertEqual(client.operation_password_for_vin("VIN-OTHER"), "2222")

    def test_exception_clears_oneshot_pin(self) -> None:
        client, _bodies = self._client()

        def explode(**_kwargs):
            self.assertEqual(client.operation_password_for_vin("VIN-A"), SENTINEL)
            raise RuntimeError("network down")

        client.transport.post = explode
        with self.assertRaises(RuntimeError):
            api.call_with_operation_password(client.lock_vehicle, SENTINEL, "VIN-A")
        self.assertIsNone(api._ONESHOT_OPERATION_PASSWORD.get())
        self.assertIsNone(client.operation_password_for_vin("VIN-A"))
        self.assertNotIn(SENTINEL, repr(client.__dict__))

    def test_oneshot_pin_overrides_stored_pin_without_replacing_it(self) -> None:
        client, bodies = self._client()
        client.set_vehicle_operation_passwords({"VIN-A": "1111", "VIN-OTHER": "2222"})
        seen: dict[str, str | None] = {}
        original = client._remote_control_raw

        def raw(**kwargs):
            seen["pin"] = client.operation_password_for_vin("VIN-A")
            return original(**kwargs)

        client._remote_control_raw = raw
        api.call_with_operation_password(client.lock_vehicle, SENTINEL, "VIN-A")
        self.assertEqual(seen["pin"], SENTINEL)
        self.assertEqual(client.operation_password_for_vin("VIN-A"), "1111")
        self.assertEqual(client.operation_password_for_vin("VIN-OTHER"), "2222")
        self.assertNotIn(SENTINEL, "\n".join(bodies))
        self.assertNotIn("1111", "\n".join(bodies))

    def test_stored_pin_still_works_without_a_one_shot_value(self) -> None:
        client, bodies = self._client()
        client.set_vehicle_operation_passwords({"VIN-A": "1111", "VIN-OTHER": "2222"})
        client.lock_vehicle("VIN-A")
        self.assertNotIn("1111", "\n".join(bodies))
        self.assertEqual(client.operation_password_for_vin("VIN-A"), "1111")
        self.assertEqual(client.operation_password_for_vin("VIN-OTHER"), "2222")

    def test_missing_pin_does_not_report_an_old_value(self) -> None:
        client, _bodies = self._client()
        client.set_vehicle_operation_passwords({"VIN-A": None, "VIN-OTHER": "2222"})
        with self.assertRaises(api.LeapmotorAuthError) as raised:
            client.lock_vehicle("VIN-A")
        self.assertNotIn("2222", str(raised.exception))
        self.assertNotIn(SENTINEL, str(raised.exception))

    def _client(self, message: str = "ok", code: int = 0):
        client = api.LeapmotorApiClient(username="test", password="test")
        self.addCleanup(client.close)
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        cert = Path(directory.name) / "cert.pem"
        key = Path(directory.name) / "key.pem"
        cert.write_text("cert", encoding="utf-8")
        key.write_text("key", encoding="utf-8")
        client.account_cert_file = str(cert)
        client.account_key_file = str(key)
        client.token = "t" * 80
        client.user_id = "user"
        client.sign_ikm = "ikm"
        client.sign_salt = "salt"
        client.sign_info = "info"
        client.remote_cert_synced = True
        client.set_vehicle_operation_passwords({"VIN-OTHER": "2222"})
        client._find_vehicle_by_vin = lambda vin: api.Vehicle(vin, "car", "C10", None, False)
        bodies: list[str] = []

        def post(*, path, headers, data, cert):
            del path, headers, cert
            bodies.append(data)
            return {
                "status_code": 200,
                "body": json.dumps({"code": code, "message": message, "data": {}}),
            }

        client.transport.post = post
        return client, bodies


if __name__ == "__main__":
    unittest.main()
