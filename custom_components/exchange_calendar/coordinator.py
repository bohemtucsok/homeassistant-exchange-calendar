"""DataUpdateCoordinator for Exchange Calendar."""
from __future__ import annotations

import logging
from datetime import datetime, timedelta
from typing import Any

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import ConfigEntryAuthFailed
from homeassistant.helpers.update_coordinator import (
    DataUpdateCoordinator,
    UpdateFailed,
)
from homeassistant.util import dt as dt_util

from .const import (
    DOMAIN,
    CONF_DAYS_TO_FETCH,
    CONF_MAX_EVENTS,
    CONF_UPDATE_INTERVAL,
    CONF_CALENDARS,
    DEFAULT_DAYS_TO_FETCH,
    DEFAULT_MAX_EVENTS,
    DEFAULT_UPDATE_INTERVAL,
    DEFAULT_CALENDAR_KEY,
    PAST_SEGMENT_REFRESH,
)
from .event_utils import cache_window
from .exchange_client import ExchangeClient, ExchangeConnectionError, ExchangeAuthError

_LOGGER = logging.getLogger(__name__)


class ExchangeCalendarCoordinator(
    DataUpdateCoordinator[dict[str, list[dict[str, Any]]]]
):
    """Coordinator for periodic Exchange calendar event fetching.

    Fetches one or more calendars per refresh. ``data`` is keyed by calendar
    key (``DEFAULT_CALENDAR_KEY`` for the primary calendar, otherwise the
    backend calendar id), each holding that calendar's list of event dicts.
    """

    config_entry: ConfigEntry

    def __init__(
        self,
        hass: HomeAssistant,
        config_entry: ConfigEntry,
        client: ExchangeClient,
    ) -> None:
        """Initialize the coordinator."""
        self.client = client
        # Discovered calendars (populated lazily on first refresh).
        self.available_calendars: list[dict[str, Any]] = []
        # Calendar key -> display name, for entity naming.
        self.calendar_names: dict[str, str] = {}
        self._discovered = False
        # Cached window after the last successful refresh, all tz-aware.
        # ``data`` holds the forward segment [window_split, window_end) per
        # calendar; ``past_events`` holds the past segment
        # [window_start, window_split), i.e. the earlier days of the current
        # month view. ``truncated`` / ``past_truncated`` tell whether a
        # segment hit the ``max_events`` cap: it may then be incomplete and
        # is not used to answer range queries.
        self.window_start: datetime | None = None
        self.window_split: datetime | None = None
        self.window_end: datetime | None = None
        self.truncated: dict[str, bool] = {}
        self.past_events: dict[str, list[dict[str, Any]]] = {}
        self.past_truncated: dict[str, bool] = {}
        self._past_range: dict[str, tuple[datetime, datetime]] = {}
        self._past_fetched_at: dict[str, datetime] = {}
        interval = config_entry.options.get(
            CONF_UPDATE_INTERVAL, DEFAULT_UPDATE_INTERVAL
        )
        super().__init__(
            hass,
            _LOGGER,
            name=f"{DOMAIN}_{config_entry.entry_id}",
            update_interval=timedelta(minutes=interval),
            config_entry=config_entry,
        )

    def _selected_calendar_keys(self) -> list[str]:
        """Return the calendar keys selected in options (default: primary)."""
        selected = self.config_entry.options.get(CONF_CALENDARS)
        if not selected:
            return [DEFAULT_CALENDAR_KEY]
        return list(selected)

    async def _async_discover_calendars(self) -> None:
        """Discover the mailbox's calendars once and cache id->name mapping."""
        if self._discovered:
            return
        try:
            calendars = await self.hass.async_add_executor_job(
                self.client.list_calendars
            )
        except (ExchangeAuthError, ExchangeConnectionError) as err:
            # Non-fatal: fall back to just the default calendar.
            _LOGGER.debug("Calendar discovery failed: %s", err)
            return

        self.available_calendars = calendars
        names: dict[str, str] = {}
        for cal in calendars:
            key = DEFAULT_CALENDAR_KEY if cal.get("is_default") else cal["id"]
            names[key] = cal.get("name") or "Calendar"
        self.calendar_names = names
        self._discovered = True

    def mark_past_stale(self) -> None:
        """Make the next refresh re-fetch the past segment of every calendar.

        Called after an event was created, updated or deleted from Home
        Assistant, because the change may concern an earlier day of the month.
        The current past data stays usable until it has been re-fetched.
        """
        self._past_fetched_at.clear()

    def _warn_if_newly_truncated(
        self,
        key: str,
        segment: str,
        was_truncated: bool,
        is_truncated: bool,
        max_events: int,
    ) -> None:
        """Log once when a cached segment starts hitting the event cap."""
        if is_truncated and not was_truncated:
            name = self.calendar_names.get(key) or (
                "default" if key == DEFAULT_CALENDAR_KEY else key
            )
            _LOGGER.warning(
                "Calendar '%s' has at least %d events in the cached %s, so "
                "calendar views covering it will query the server live. Raise "
                "'Maximum number of events' in the integration options to "
                "serve them from the cache",
                name,
                max_events,
                segment,
            )

    async def _async_update_data(self) -> dict[str, list[dict[str, Any]]]:
        """Fetch events for each selected calendar.

        The cache is kept in two segments per calendar, so that the frontend's
        month view (which starts before today) can be served without a live
        query:

        - forward segment [today 00:00, window_end): fetched on every refresh.
          This is ``data`` and drives the entity state.
        - past segment [window_start, today 00:00): the earlier days of the
          current month view. Fetched separately with its own cap, and only
          every ``PAST_SEGMENT_REFRESH``, when the day changes or after it was
          marked stale, because it rarely changes.

        Uses a double-buffer: the previous data is kept for any calendar whose
        fetch fails transiently, so the entities never flicker to empty. If
        every calendar fails, ``UpdateFailed`` is raised - HA retains the last
        good data and marks the entities unavailable.

        exchangelib is synchronous, so we run it via async_add_executor_job.
        """
        await self._async_discover_calendars()

        days = self.config_entry.options.get(
            CONF_DAYS_TO_FETCH, DEFAULT_DAYS_TO_FETCH
        )
        max_events = self.config_entry.options.get(
            CONF_MAX_EVENTS, DEFAULT_MAX_EVENTS
        )

        past_start_day, split_day, forward_end_day = cache_window(
            dt_util.now().date(), days
        )
        window_start = dt_util.start_of_local_day(past_start_day)
        window_split = dt_util.start_of_local_day(split_day)
        window_end = dt_util.start_of_local_day(forward_end_day)
        past_range = (window_start, window_split)
        now = dt_util.utcnow()

        keys = self._selected_calendar_keys()
        # Work on copies and commit at the end, so a failed refresh leaves the
        # previous, consistent state in place. Starting from the previous data
        # lets stale entries survive a transient failure of one calendar.
        new_data: dict[str, list[dict[str, Any]]] = dict(self.data or {})
        truncated: dict[str, bool] = dict(self.truncated)
        past_events = dict(self.past_events)
        past_truncated = dict(self.past_truncated)
        past_ranges = dict(self._past_range)
        past_fetched_at = dict(self._past_fetched_at)
        connection_errors = 0
        last_conn_err: Exception | None = None

        def drop_outdated_past(key: str) -> None:
            # A past segment fetched for another day or month cannot be
            # combined with the new window; without it the views fall back
            # to live queries until the next successful fetch.
            if past_ranges.get(key) != past_range:
                past_events.pop(key, None)
                past_truncated.pop(key, None)
                past_ranges.pop(key, None)
                past_fetched_at.pop(key, None)

        for key in keys:
            calendar_id = None if key == DEFAULT_CALENDAR_KEY else key

            # Forward segment: upcoming events, every refresh.
            try:
                events = await self.hass.async_add_executor_job(
                    self.client.get_events_range,
                    window_split,
                    window_end,
                    max_events,
                    calendar_id,
                )
            except ExchangeAuthError as err:
                # Trigger the reauth flow so the user can update the (likely
                # expired) password without removing the integration.
                raise ConfigEntryAuthFailed(
                    f"Exchange authentication error: {err}"
                ) from err
            except ExchangeConnectionError as err:
                # Keep whatever we had for this calendar; only seed an empty
                # list if there was never any data for it.
                _LOGGER.warning("Failed to fetch calendar '%s': %s", key, err)
                new_data.setdefault(key, [])
                connection_errors += 1
                last_conn_err = err
                drop_outdated_past(key)
                continue
            except Exception as err:
                _LOGGER.exception("Unexpected error fetching Exchange events")
                raise UpdateFailed(f"Unexpected error: {err}") from err

            new_data[key] = events
            # If the fetch hit the cap, the segment may be incomplete; the
            # entity then falls back to a live range query.
            is_truncated = len(events) >= max_events
            self._warn_if_newly_truncated(
                key,
                "upcoming window",
                truncated.get(key, False),
                is_truncated,
                max_events,
            )
            truncated[key] = is_truncated

            # Past segment: only when missing, outdated, stale or too old.
            fetched_at = past_fetched_at.get(key)
            if (
                key in past_events
                and past_ranges.get(key) == past_range
                and fetched_at is not None
                and now - fetched_at < PAST_SEGMENT_REFRESH
            ):
                continue
            try:
                past = await self.hass.async_add_executor_job(
                    self.client.get_events_range,
                    window_start,
                    window_split,
                    max_events,
                    calendar_id,
                )
            except ExchangeAuthError as err:
                raise ConfigEntryAuthFailed(
                    f"Exchange authentication error: {err}"
                ) from err
            except Exception as err:  # noqa: BLE001 - the past segment is optional
                _LOGGER.debug(
                    "Failed to fetch the past segment of calendar '%s': %s",
                    key,
                    err,
                )
                drop_outdated_past(key)
                continue

            past_events[key] = past
            is_past_truncated = len(past) >= max_events
            self._warn_if_newly_truncated(
                key,
                "earlier-this-month window",
                past_truncated.get(key, False),
                is_past_truncated,
                max_events,
            )
            past_truncated[key] = is_past_truncated
            past_ranges[key] = past_range
            past_fetched_at[key] = now

        # If every selected calendar was unreachable, report a failed refresh.
        # HA keeps the previous ``data`` and marks the entities unavailable,
        # so the user sees the outage without the calendar going empty.
        if keys and connection_errors == len(keys):
            raise UpdateFailed(
                f"Exchange server unreachable: {last_conn_err}"
            )

        # Commit. Drop keys that are no longer selected so stale calendars
        # don't linger.
        new_data = {k: v for k, v in new_data.items() if k in keys}
        self.truncated = {k: v for k, v in truncated.items() if k in keys}
        self.past_events = {k: v for k, v in past_events.items() if k in keys}
        self.past_truncated = {
            k: v for k, v in past_truncated.items() if k in keys
        }
        self._past_range = {k: v for k, v in past_ranges.items() if k in keys}
        self._past_fetched_at = {
            k: v for k, v in past_fetched_at.items() if k in keys
        }
        self.window_start = window_start
        self.window_split = window_split
        self.window_end = window_end
        return new_data
