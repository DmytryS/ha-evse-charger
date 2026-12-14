"""Coordinator for EVSE Charger."""

import asyncio
import logging
from datetime import timedelta
from typing import Any

import aiohttp
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed
from homeassistant.util import slugify

from .const import CONF_DEVICE_NAME, DEFAULT_SCAN_INTERVAL, DOMAIN

LOGGER = logging.getLogger(__name__)

REQUEST_TIMEOUT = 5  # seconds per request


class EVSECoordinator(DataUpdateCoordinator):
    """EVSE Coordinator."""

    def __init__(
        self,
        hass: HomeAssistant,
        host: str,
        entry: ConfigEntry,
    ) -> None:
        """Initialize."""
        update_rate = entry.options.get("update_rate", DEFAULT_SCAN_INTERVAL)
        super().__init__(
            hass,
            LOGGER,
            name=f"{DOMAIN} Coordinator",
            update_interval=timedelta(seconds=update_rate),
        )
        self.hass = hass
        self.host = host
        self.entry = entry

        self.device_name = entry.options.get(
            CONF_DEVICE_NAME, entry.data.get(CONF_DEVICE_NAME, "Eveus Pro")
        )

        self.device_name_slug = slugify(self.device_name)

    async def _post(
        self,
        session: aiohttp.ClientSession,
        path: str,
        payload: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """POST to the charger and return its JSON body."""
        url = f"http://{self.host}{path}"
        LOGGER.debug("EVSECoordinator → POST %s", url)
        async with session.post(url, json=payload) as resp:
            content_type = resp.headers.get("Content-Type", "")
            if resp.status != 200 or "application/json" not in content_type:
                msg = (
                    f"{path} invalid response: status={resp.status}, "
                    f"content_type={content_type}"
                )
                raise UpdateFailed(msg)
            data = await resp.json()
        LOGGER.debug("EVSECoordinator → data from %s: %s", path, data)
        return data

    async def _async_update_data(self) -> dict[str, Any]:
        """
        Fetch /init and /main from the charger.

        Failures are reported only through UpdateFailed: the coordinator logs
        the first failure as an error and the recovery once, instead of a
        traceback on every poll while the charger is offline.
        """
        session = async_get_clientsession(self.hass)
        data: dict[str, Any] = {}
        errors: list[str] = []

        for path, payload in (("/init", None), ("/main", {"getState": True})):
            try:
                async with asyncio.timeout(REQUEST_TIMEOUT):
                    data.update(await self._post(session, path, payload))
            except (TimeoutError, aiohttp.ClientConnectionError) as err:
                # Charger unreachable: the other request would only time out too.
                msg = f"{self.host} unreachable ({path}): {err or type(err).__name__}"
                raise UpdateFailed(msg) from err
            except (UpdateFailed, aiohttp.ClientError, ValueError) as err:
                errors.append(f"{path}: {err}")
                LOGGER.debug("EVSECoordinator → %s failed: %s", path, err)

        if not data:
            msg = "no data returned: " + ("; ".join(errors) or "no details")
            raise UpdateFailed(msg)

        return data
