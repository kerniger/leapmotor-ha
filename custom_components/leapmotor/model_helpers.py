"""Model-specific command behavior confirmed on real vehicles."""

from __future__ import annotations

T03_AC_OFF_PAYLOAD = {
    "circle": "out",
    "mode": "wind",
    "operate": "off",
    "position": "all",
    "temperature": "26",
    "windlevel": "3",
    "wshld": "0",
}

WINDOW_OPEN_PERCENT = 20
WINDOW_POSITION_SCALE = {
    "B05": 10,
    "B10": 10,
    "C10": 10,
}


def climate_fan_speed_max(func_config: object) -> int:
    """Allow measured extra levels only with a valid per-vehicle declaration.

    B10/B05 observations in MATE-API#9 establish levels up to nine.
    Keep the existing seven-level contract when metadata is missing or invalid.
    """
    if not isinstance(func_config, dict) or func_config.get("valid") is not True:
        return 7
    hvac = func_config.get("HVAC")
    fan = hvac.get("fan") if isinstance(hvac, dict) else None
    if not isinstance(fan, dict):
        return 7
    bounds = []
    for key in ("min", "max"):
        value = fan.get(key)
        if isinstance(value, bool) or not isinstance(value, (str, int)):
            return 7
        text = str(value)
        if not text.isascii() or not text.isdecimal() or len(text) > 9:
            return 7
        bounds.append(int(text))
    low, high = bounds
    return min(9, max(7, high)) if 0 < low <= high else 7


class VehicleStatusPathResolver:
    """Remember the working model-specific status path for each VIN."""

    def __init__(self) -> None:
        self._proven_paths: dict[str, str] = {}
        self._fallback_attempted: set[str] = set()

    def path_for(self, vin: str, car_type: object) -> str:
        """Return a proven path, or the best path derived from the model."""
        return self._proven_paths.get(vin, vehicle_status_path(car_type))

    def remember(self, vin: str, path: str) -> None:
        """Remember a path after a successful status response."""
        self._proven_paths[vin] = path

    def should_try_c10_fallback(
        self,
        vin: str,
        current_path: str,
        http_status: object,
    ) -> bool:
        """Allow one C10 fallback per VIN for an unsupported status path."""
        if current_path == "c10" or http_status != 404 or vin in self._fallback_attempted:
            return False
        self._fallback_attempted.add(vin)
        return True


def vehicle_status_path(car_type: object) -> str:
    """Return the backend status path segment for a vehicle model."""
    normalized = str(car_type or "C10").strip().lower()
    if normalized in {"b05", "b10", "b11"}:
        return "c10"
    return normalized or "c10"


def climate_off_payload(car_type: object) -> dict[str, str] | None:
    """Return the full T03 A/C-off body, or None for the standard command."""
    if str(car_type or "").strip().upper() != "T03":
        return None
    return dict(T03_AC_OFF_PAYLOAD)


def native_window_position(car_type: object, position_percent: int) -> int:
    """Convert a percentage to the model's native window command scale."""
    normalized_car_type = str(car_type or "").strip().upper()
    full_open_value = WINDOW_POSITION_SCALE.get(normalized_car_type, 100)
    return round(position_percent / 100.0 * full_open_value)


def native_window_open_position(
    car_type: object,
    position_percent: int | None,
) -> int:
    """Return the native open position, defaulting to a 20 percent vent gap."""
    requested_percent = (
        WINDOW_OPEN_PERCENT if position_percent is None else position_percent
    )
    return native_window_position(car_type, requested_percent)


def charging_plan_control_supported(car_type: object) -> bool:
    """Allow the existing command 190 path except the unverified T03 path.

    T03 reports confirm charge-limit writes have no effect even while awake.
    This is a restriction of our command path, not a hardware capability claim.
    """
    return str(car_type or "").strip().upper() != "T03"
