"""Load the integration against a real Home Assistant package when one is installed."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
import importlib
from pathlib import Path
import sys
import shutil
import tempfile
import unittest
from types import MappingProxyType

ROOT = Path(__file__).parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

try:
    import homeassistant
    from homeassistant.auth import auth_manager_from_config
    from homeassistant.bootstrap import async_load_base_functionality
    from homeassistant.config_entries import (
        ConfigEntries,
        ConfigEntry,
        ConfigEntryState,
    )
    from homeassistant.const import ATTR_CODE_FORMAT
    from homeassistant.core import HomeAssistant
    from homeassistant.loader import async_get_custom_components
    from homeassistant.loader import async_setup as loader_async_setup
except ImportError:
    homeassistant = None


def _vehicle_payload(vin: str) -> dict:
    return {
        "vehicles": {
            vin: {
                "vehicle": {
                    "vin": vin,
                    "car_id": "car-1",
                    "car_type": "C10",
                    "nickname": "Test",
                    "is_shared": False,
                    "abilities": [],
                },
                "status": {"is_locked": True},
                "charging": {},
                "diagnostics": {},
                "history": {},
                "location": {},
            }
        }
    }


class RealHomeAssistantLoadTests(unittest.TestCase):
    """Import every integration module and set up its platforms in Home Assistant."""

    def test_modules_import_and_platforms_load(self) -> None:
        asyncio.run(self._async_load())

    async def _async_load(self) -> None:
        component_dir = ROOT / "custom_components" / "leapmotor"
        modules = [
            "custom_components.leapmotor",
            *(
                f"custom_components.leapmotor.{path.stem}"
                for path in sorted(component_dir.glob("*.py"))
                if path.name != "__init__.py"
            ),
            "custom_components.leapmotor.leap_api",
        ]
        for name in modules:
            importlib.import_module(name)

        from custom_components.leapmotor.api import LeapmotorApiClient

        original_fetch = LeapmotorApiClient.fetch_data
        payloads: dict[str, dict] = {}

        def fetch_data(client: LeapmotorApiClient) -> dict:
            username = client.username
            return payloads[username]

        LeapmotorApiClient.fetch_data = fetch_data  # type: ignore[method-assign]
        config_dir = Path(tempfile.mkdtemp(prefix="ha-leap-"))
        custom_components = config_dir / "custom_components"
        custom_components.mkdir()
        (custom_components / "leapmotor").symlink_to(component_dir, target_is_directory=True)
        self.addCleanup(shutil.rmtree, config_dir, True)
        hass = HomeAssistant(str(config_dir))
        hass.config.skip_pip = True
        loader_async_setup(hass)
        hass.config_entries = ConfigEntries(hass, {})
        if hass.config.time_zone is None:
            hass.config.time_zone = "UTC"
        try:
            discovered = await asyncio.wait_for(async_get_custom_components(hass), 20)
            self.assertIn("leapmotor", discovered)
            loaded = await asyncio.wait_for(async_load_base_functionality(hass), 20)
            self.assertIsNot(loaded, False)
            hass.auth = await auth_manager_from_config(
                hass, [{"type": "homeassistant"}], []
            )
            await asyncio.wait_for(
                self._setup_entry(hass, payloads, "synthetic-no-pin", "VIN-NO-PIN", ""),
                30,
            )
            await asyncio.wait_for(
                self._setup_entry(hass, payloads, "synthetic-stored", "VIN-STORED", "1111"),
                30,
            )
            await asyncio.wait_for(hass.async_block_till_done(), 20)

            locks = [
                state
                for state in hass.states.async_all("lock")
                if state.attributes.get("vin") in {"VIN-NO-PIN", "VIN-STORED"}
            ]
            self.assertEqual(
                {state.attributes["vin"] for state in locks},
                {"VIN-NO-PIN", "VIN-STORED"},
            )
            by_vin = {state.attributes["vin"]: state for state in locks}
            self.assertEqual(by_vin["VIN-NO-PIN"].attributes.get(ATTR_CODE_FORMAT), r"^\d+$")
            self.assertNotIn(ATTR_CODE_FORMAT, by_vin["VIN-STORED"].attributes)
            domains = {state.domain for state in hass.states.async_all()}
            for domain in (
                "binary_sensor",
                "button",
                "device_tracker",
                "image",
                "lock",
                "number",
                "sensor",
                "switch",
            ):
                self.assertIn(domain, domains)
            no_pin_buttons = [
                state
                for state in hass.states.async_all("button")
                if state.attributes.get("vin") == "VIN-NO-PIN"
            ]
            self.assertTrue(no_pin_buttons)
            self.assertTrue(all(state.state != "unavailable" for state in no_pin_buttons))
            self.assertTrue(hass.services.has_service("leapmotor", "set_seat_comfort"))
        finally:
            LeapmotorApiClient.fetch_data = original_fetch  # type: ignore[method-assign]
            await asyncio.wait_for(hass.async_stop(), 20)

    async def _setup_entry(
        self,
        hass: HomeAssistant,
        payloads: dict[str, dict],
        username: str,
        vin: str,
        pin: str,
    ) -> None:
        payloads[username] = _vehicle_payload(vin)
        entry = ConfigEntry(
            created_at=datetime.now(UTC),
            data={
                "username": username,
                "password": "secret",
                "device_id": f"device-{vin}",
            },
            discovery_keys=MappingProxyType({}),
            domain="leapmotor",
            minor_version=1,
            modified_at=datetime.now(UTC),
            options={},
            source="user",
            state=ConfigEntryState.NOT_LOADED,
            subentries_data=[
                {
                    "data": {
                        "vin": vin,
                        "operation_password": pin,
                        "abrp_enabled": False,
                        "abrp_token": "",
                    },
                    "subentry_type": "vehicle",
                    "title": vin,
                    "unique_id": vin,
                }
            ],
            title="Leapmotor",
            unique_id=username,
            version=1,
        )
        await hass.config_entries.async_add(entry)
        self.assertEqual(entry.state, ConfigEntryState.LOADED)


RealHomeAssistantLoadTests = unittest.skipUnless(
    homeassistant is not None, "homeassistant is not installed"
)(RealHomeAssistantLoadTests)


if __name__ == "__main__":
    unittest.main()
