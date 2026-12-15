"""Helpers for Leapmotor remote-control actions and service resolution."""

from __future__ import annotations

from dataclasses import dataclass
from functools import partial
from typing import Any

from homeassistant.exceptions import HomeAssistantError

from .api import (
    call_with_operation_password,
    oneshot_operation_password,
    redact_secrets,
)
from .coordinator import LeapmotorDataUpdateCoordinator
from .leap_api import LeapmotorApiError, LeapmotorMissingAppCertError
from .vehicle_config import operation_password_for_vehicle


@dataclass(frozen=True, slots=True)
class RemoteActionSpec:
    """Description of one exposed remote-control action."""

    action: str
    translation_key: str
    icon: str
    method_name: str
    service_name: str
    followup_refresh_delay: float | None = 4.0


def resolve_target_vin(
    coordinator: LeapmotorDataUpdateCoordinator,
    vin: str | None = None,
) -> str:
    """Resolve a single target VIN from service input."""
    vehicles = coordinator.data.get("vehicles") or {}
    if vin:
        if vin not in vehicles:
            raise HomeAssistantError(f"Unknown VIN for this account: {vin}")
        return vin

    if len(vehicles) == 1:
        return next(iter(vehicles))

    raise HomeAssistantError(
        "Multiple vehicles are available. Specify a VIN when calling this service."
    )


def format_remote_error(exc: Exception, *secrets: str | None) -> str:
    """Translate raw API errors into clearer Home Assistant error text."""
    message = str(exc).strip() or exc.__class__.__name__
    lowered = message.lower()

    if isinstance(exc, LeapmotorMissingAppCertError):
        return (
            "App certificate or private key is missing. "
            "Login requires both app_cert.pem and app_key.pem."
        )
    if "betriebspasswort" in lowered or "operatepassword" in lowered:
        return (
            "Vehicle PIN verification failed. Check the PIN used for this action; "
            "read-only data can still work without a stored PIN."
        )
    if "account_cert_error" in lowered or "konto-zertifikat" in lowered:
        return "The Leapmotor account certificate could not be opened for this login."
    if "missing local app certificate material" in lowered:
        return (
            "Local app certificate material is missing. "
            "Upload the app certificate and app key in the integration options."
        )
    if "anmeldung fehlgeschlagen" in lowered or "login" in lowered and "failed" in lowered:
        return "Leapmotor login failed. Check username, password and certificate material."
    if "shared" in lowered and "right" in lowered:
        return "This shared-car account does not have the required right for this action."
    return redact_secrets(message, secrets)


def pin_required_message(service_name: str | None = None) -> str:
    """Explain how to supply a PIN without asking the user to store one."""
    target = f"leapmotor.{service_name}" if service_name else "the leapmotor action"
    return (
        "A vehicle PIN is required for this action and none is stored. "
        f"Pass pin to {target}. "
        "Lock and unlock also accept the PIN from the Home Assistant lock dialog. "
        "The PIN is used only for that call and is not saved."
    )


def _oneshot_pin_or_raise(
    coordinator: LeapmotorDataUpdateCoordinator,
    vin: str,
    provided: str | None,
    service_name: str | None,
) -> str | None:
    """Resolve a one-shot PIN. None means the stored PIN should be used."""
    oneshot = oneshot_operation_password(provided)
    if oneshot is None and not coordinator.operation_password_configured(vin):
        raise HomeAssistantError(pin_required_message(service_name))
    return oneshot


def _pin_secrets(
    coordinator: LeapmotorDataUpdateCoordinator,
    vin: str,
    provided: str | None,
) -> tuple[str | None, ...]:
    """Return PIN values that may be redacted from an error. Do not log them."""
    return (
        oneshot_operation_password(provided),
        operation_password_for_vehicle(coordinator.config_entry, vin),
    )


async def async_invoke_client_method(
    coordinator: LeapmotorDataUpdateCoordinator,
    vin: str,
    method: Any,
    args: tuple[Any, ...],
    *,
    operation_password: str | None = None,
    service_name: str | None = None,
) -> Any:
    """Run a client method with a one-shot PIN that is not stored."""
    oneshot = _oneshot_pin_or_raise(
        coordinator,
        vin,
        operation_password,
        service_name,
    )
    if oneshot:
        callable_ = partial(call_with_operation_password, method, oneshot, *args)
    else:
        callable_ = partial(method, *args)
    return await coordinator.hass.async_add_executor_job(callable_)


async def async_execute_remote_action(
    coordinator: LeapmotorDataUpdateCoordinator,
    vin: str,
    spec: RemoteActionSpec,
    kwargs: dict[str, Any] | None = None,
    *,
    operation_password: str | None = None,
) -> dict[str, Any]:
    """Execute one remote action with shared cooldown, error and refresh handling."""
    cooldown = coordinator.remote_action_cooldown_remaining(vin)
    if cooldown:
        raise HomeAssistantError(
            f"Remote action cooldown active. Try again in {cooldown} seconds."
        )
    oneshot = _oneshot_pin_or_raise(
        coordinator,
        vin,
        operation_password,
        spec.service_name,
    )

    method = getattr(coordinator.client, spec.method_name)
    method_kwargs = kwargs or {}
    if oneshot:
        callable_ = partial(
            call_with_operation_password,
            method,
            oneshot,
            vin,
            **method_kwargs,
        )
    else:
        callable_ = partial(method, vin, **method_kwargs) if method_kwargs else partial(method, vin)
    try:
        result = await coordinator.hass.async_add_executor_job(callable_)
    except LeapmotorApiError as exc:
        message = format_remote_error(exc, *_pin_secrets(coordinator, vin, operation_password))
        coordinator.record_remote_action(
            vin,
            spec.action,
            success=False,
            error=message,
        )
        raise HomeAssistantError(message) from exc

    coordinator.record_remote_action(
        vin,
        spec.action,
        success=True,
        result=result,
    )
    if spec.action == "lock":
        coordinator.set_lock_state_override(vin, True, ttl_seconds=15)
    elif spec.action == "unlock":
        coordinator.set_lock_state_override(vin, False, ttl_seconds=15)
    await coordinator.async_request_refresh()
    if spec.followup_refresh_delay is not None:
        coordinator.schedule_remote_followup_refresh(
            vin,
            delay_seconds=spec.followup_refresh_delay,
        )
    return result
