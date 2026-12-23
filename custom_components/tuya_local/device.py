"""
API for Tuya Local devices.
"""

from collections import deque
import asyncio
import logging
from asyncio.exceptions import CancelledError
from threading import Lock
from time import time

import tinytuya
from homeassistant.const import (
    CONF_HOST,
    CONF_NAME,
    EVENT_HOMEASSISTANT_STOP,
)
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.start import async_at_started

from .const import (
    API_PROTOCOL_VERSIONS,
    CONF_DEVICE_CID,
    CONF_DEVICE_ID,
    CONF_LOCAL_KEY,
    CONF_MANUFACTURER,
    CONF_MODEL,
    CONF_POLL_ONLY,
    CONF_PROTOCOL_VERSION,
    DOMAIN,
)
from .helpers.config import get_device_id
from .helpers.device_config import possible_matches
from .helpers.log import log_json

_LOGGER = logging.getLogger(__name__)
_INIT_LOCK = Lock()

# Extra context for tinytuya error codes whose message does not fully describe
# the possible causes.  Error 914 in particular is reported for any failure to
# negotiate a session, which includes a device that is refusing connections
# until it is power cycled, not just a misconfigured key or protocol version.
_ERROR_HINTS = {
    "914": "  If previously running OK, likely the device needs to be power cycled.",
}


def _collect_possible_matches(cached_state, product_ids):
    """Collect possible matches from generator into an array."""
    return list(possible_matches(cached_state, product_ids))


class TuyaLocalDevice(object):
    _ACK_TIMEOUT = 1.5
    _CONTROL_RETRY_LIMIT = 1
    _MAX_IN_FLIGHT_COMMANDS = 1

    def __init__(
        self,
        name,
        dev_id,
        address,
        local_key,
        protocol_version,
        dev_cid,
        hass: HomeAssistant,
        poll_only=False,
        manufacturer=None,
        model=None,
    ):
        """
        Represents a Tuya-based device.

        Args:
            name (str): The device name.
            dev_id (str): The device id.
            address (str): The network address.
            local_key (str): The encryption key.
            protocol_version (str | number): The protocol version.
            dev_cid (str): The sub device id.
            hass (HomeAssistant): The Home Assistant instance.
            poll_only (bool): True if the device should be polled only.
            manufacturer (str | None): The device manufacturer, if known.
            model (str | None): The device model, if known.
        """
        self._name = name
        self._manufacturer = manufacturer
        self._model = model
        self._children = []
        self._force_dps = []
        self._product_ids = []
        self._running = False
        self._shutdown_listener = None
        self._startup_listener = None
        self._api_protocol_version_index = None
        self._api_protocol_working = False
        self._api_working_protocol_failures = 0
        self._online = True
        self._poll_queue = asyncio.Queue()
        self._own_pending_acks = []
        self.dev_id = dev_id
        self.dev_cid = dev_cid
        try:
            with _INIT_LOCK:
                if hass.data[DOMAIN].get(dev_id) and name != "Test":
                    device = hass.data[DOMAIN][dev_id]["tuyadevice"]
                    self._api_lock = hass.data[DOMAIN][dev_id].get(
                        "tuyadevicelock", asyncio.Lock()
                    )
                    self._api_cmd_semaphore = hass.data[DOMAIN][dev_id].get(
                        "tuyadevicesemaphore",
                        asyncio.Semaphore(self._MAX_IN_FLIGHT_COMMANDS),
                    )
                    self._api_pending_acks = hass.data[DOMAIN][dev_id].get(
                        "tuyadeviceacks", {}
                    )
                    self._api_recent_acks = hass.data[DOMAIN][dev_id].get(
                        "tuyadevicerecentacks", deque(maxlen=16)
                    )
                else:
                    device = tinytuya.Device(dev_id, address, local_key)
                    self._api_lock = asyncio.Lock()
                    self._api_cmd_semaphore = asyncio.Semaphore(
                        self._MAX_IN_FLIGHT_COMMANDS
                    )
                    self._api_pending_acks = {}
                    self._api_recent_acks = deque(maxlen=16)
                    if name != "Test":
                        hass.data[DOMAIN][dev_id] = {
                            "tuyadevice": device,
                            "tuyadevicelock": self._api_lock,
                            "tuyadevicesemaphore": self._api_cmd_semaphore,
                            "tuyadeviceacks": self._api_pending_acks,
                            "tuyadevicerecentacks": self._api_recent_acks,
                        }
                if dev_cid:
                    self._api = tinytuya.Device(
                        dev_cid,
                        cid=dev_cid,
                        parent=device,
                    )
                else:
                    self._api = device
        except BaseException as e:
            _LOGGER.error(
                "%s: %s while initialising device %s",
                type(e).__name__,
                e,
                dev_id,
            )
            raise e

        # we handle retries at a higher level so we can rotate protocol version
        self._api.set_socketRetryLimit(1)
        if self._api.parent:
            # Retries cause problems for other children of the parent device
            self._api.parent.set_socketRetryLimit(1)
        # Don't strip spaces from values and keys. tinytuya by default runs
        # replace(" ", "") on json encoded data it sends to the device. This is
        # clearly wrong, but they have taken an overly conservative approach to
        # fixing it by making the fix "opt-in".
        self._api.set_preserve_spaces(True)

        self._refresh_task = None
        self._protocol_configured = protocol_version
        self._poll_only = poll_only
        self._temporary_poll = False
        self._reset_cached_state()

        self._hass = hass

        # API calls to update Tuya devices are asynchronous and non-blocking.
        # This means you can send a change and immediately request an updated
        # state (like HA does), but because it has not yet finished processing
        # you will be returned the old state.
        # The solution is to keep a temporary list of changed properties that
        # we can overlay onto the state while we wait for the board to update
        # its switches.
        self._FAKE_IT_TIMEOUT = 5
        self._POLLING_INTERVAL = 30
        self._HEARTBEAT_INTERVAL = 5
        # More attempts are needed in auto mode so we can cycle through all
        # the possibilities a couple of times
        self._AUTO_CONNECTION_ATTEMPTS = len(API_PROTOCOL_VERSIONS) * 2 + 1
        self._SINGLE_PROTO_CONNECTION_ATTEMPTS = 3
        # The number of failures from a working protocol before retrying other protocols.
        self._AUTO_FAILURE_RESET_COUNT = 10

    @property
    def name(self):
        return self._name

    @property
    def unique_id(self):
        """Return the unique ID for this device."""
        if self.dev_cid:
            return get_device_id(
                {CONF_DEVICE_ID: self.dev_id, CONF_DEVICE_CID: self.dev_cid}
            )
        return self._api.id

    @property
    def device_info(self):
        """Return the device information for this device."""
        info = {
            "identifiers": {(DOMAIN, self.unique_id)},
            "name": self.name,
            "manufacturer": self._manufacturer or "Tuya",
        }
        if self._model:
            info["model"] = self._model
        return info

    @property
    def has_returned_state(self):
        """Return True if the device has returned some state."""
        if not self._online:
            return False
        cached = self._get_cached_state()
        return len(cached) > 1 or cached.get("updated_at", 0) > 0

    def set_online(self, online: bool):
        """Update the online status of the device."""
        if self._online == online:
            return
        self._online = online
        if not online:
            _LOGGER.debug("%s reported offline, marking unavailable", self.name)
            self._reset_cached_state()
            while not self._poll_queue.empty():
                try:
                    self._poll_queue.get_nowait()
                except asyncio.QueueEmpty:
                    break
        for entity in self._children:
            entity.schedule_update_ha_state()

    @callback
    def actually_start(self, event=None):
        _LOGGER.debug("Starting monitor loop for %s", self.name)
        self._running = True
        self._shutdown_listener = self._hass.bus.async_listen_once(
            EVENT_HOMEASSISTANT_STOP, self.async_stop
        )
        if not self._refresh_task:
            self._refresh_task = self._hass.async_create_task(self.receive_loop())

    def start(self):
        if self._hass.is_stopping:
            return
        else:
            self._startup_listener = async_at_started(self._hass, self.actually_start)

    async def async_stop(self, event=None):
        _LOGGER.debug("Stopping monitor loop for %s", self.name)
        self._running = False
        self._children.clear()
        self._force_dps.clear()
        if self._refresh_task:
            self._api.set_socketPersistent(False)
            if self._api.parent:
                self._api.parent.set_socketPersistent(False)
            await self._refresh_task
        _LOGGER.debug("Monitor loop for %s stopped", self.name)
        self._refresh_task = None
        if self._startup_listener:
            self._startup_listener()
            self._startup_listener = None

    def register_entity(self, entity):
        # If this is the first child entity to register, and HA is still
        # starting, refresh the device state so it shows as available without
        # waiting for startup to complete.
        should_poll = (
            len(self._children) == 0 and not self._hass.is_running and not self.dev_cid
        )

        self._children.append(entity)
        for dp in entity._config.dps():
            if dp.force and dp.id not in self._force_dps:
                self._force_dps.append(int(dp.id))

        if not self._running and not self._startup_listener:
            self.start()
        if self.has_returned_state:
            entity.async_schedule_update_ha_state()
        elif should_poll:
            entity.async_schedule_update_ha_state(True)

    async def async_unregister_entity(self, entity):
        self._children.remove(entity)
        if not self._children:
            try:
                await self.async_stop()
            except CancelledError:
                pass

    async def receive_loop(self):
        """Coroutine wrapper for async_receive generator."""
        try:
            async for poll in self.async_receive():
                if isinstance(poll, dict):
                    _LOGGER.debug(
                        "%s received %s",
                        self.name,
                        log_json(poll),
                    )
                    full_poll = poll.pop("full_poll", False)
                    self._cached_state = self._cached_state | poll
                    self._cached_state["updated_at"] = time()
                    self._remove_properties_from_pending_updates(poll)

                    for entity in self._children:
                        # let entities trigger off poll contents directly
                        try:
                            entity.on_receive(poll, full_poll)
                        except BaseException as e:
                            # Don't let exceptions thrown by the entities interrupt the communication loop
                            # Just log them and move on.
                            _LOGGER.exception(
                                "%s on_receive error for entity %s: %s",
                                self.name,
                                entity.entity_id,
                                e,
                            )

                        # clear non-persistant dps that were not in a full poll
                        if full_poll:
                            for dp in entity._config.dps():
                                if not dp.persist and dp.id not in poll:
                                    self._cached_state.pop(dp.id, None)
                        entity.schedule_update_ha_state()
                else:
                    _LOGGER.debug(
                        "%s received non data %s",
                        self.name,
                        log_json(poll),
                    )
            _LOGGER.warning("%s receive loop has terminated", self.name)

        except BaseException as t:
            _LOGGER.exception(
                "%s receive loop terminated by exception %s", self.name, t
            )
        finally:
            # Ensure the persistent connection is closed when the loop exits
            # and device appears as unavailable
            self._api.set_socketPersistent(False)
            if self._api.parent:
                self._api.parent.set_socketPersistent(False)
            self._reset_cached_state()

    @property
    def should_poll(self):
        return self._poll_only or self._temporary_poll or not self.has_returned_state

    def pause(self):
        self._temporary_poll = True
        _LOGGER.debug("%s pausing connection temporarily", self.name)
        self._api.set_socketPersistent(False)
        if self._api.parent:
            self._api.parent.set_socketPersistent(False)

    def resume(self):
        self._temporary_poll = False

    def _find_child_device(self, cid: str):
        domain_data = self._hass.data.get(DOMAIN, {})
        child_id = get_device_id({CONF_DEVICE_ID: self.dev_id, CONF_DEVICE_CID: cid})
        entry = domain_data.get(child_id) or domain_data.get(cid)
        return entry.get("device") if entry else None

    async def _async_handle_subdev_online_stat(self, data: dict):
        cids = data.get("cids")
        online = data.get("online")
        if (
            isinstance(cids, list)
            and isinstance(online, list)
            and len(cids) == len(online)
            and all(isinstance(x, (int, bool)) for x in online)
        ):
            statuses = [(cid, bool(st)) for cid, st in zip(cids, online, strict=True)]
        else:
            statuses = [
                *(
                    (cid, False)
                    for cid in (
                        data["offline"] if isinstance(data.get("offline"), list) else []
                    )
                ),
                *((cid, True) for cid in (online if isinstance(online, list) else [])),
            ]

        for cid, is_online in statuses:
            child = self._find_child_device(cid)
            if not child:
                continue
            was_online = child._online
            child.set_online(is_online)
            if is_online and not was_online:
                async with child._api_lock:
                    await self._hass.async_add_executor_job(
                        lambda c=child: c._api.status(nowait=True)
                    )

    @staticmethod
    def _supports_subdev_query(api) -> bool:
        version = getattr(api, "version", None)
        return not isinstance(version, (int, float)) or version >= 3.4

    async def async_receive(self):
        """Receive messages from a persistent connection asynchronously."""
        if self.dev_cid:
            # This is a device under gateway
            while self._running:
                try:
                    poll = await asyncio.wait_for(self._poll_queue.get(), 5)
                    self.set_online(True)
                    _LOGGER.debug("%s receiving poll %s", self.name, poll)
                    yield poll
                except asyncio.TimeoutError:
                    last_cache = self._cached_state.get("updated_at", 0)
                    if (
                        self.has_returned_state
                        and time() - last_cache > self._POLLING_INTERVAL
                        and (
                            not self._api.parent
                            or self._supports_subdev_query(self._api.parent)
                        )
                    ):
                        self.set_online(False)
                    self._api.set_socketPersistent(True)
                    async with self._api_lock:
                        if self._online:
                            await self._hass.async_add_executor_job(
                                lambda: self._api.status(nowait=True)
                            )
                        elif self._api.parent and self._supports_subdev_query(
                            self._api.parent
                        ):
                            await self._hass.async_add_executor_job(
                                lambda: self._api.parent.subdev_query(nowait=True)
                            )
        else:
            while self._running:
                try:
                    sock_res = await self._hass.async_add_executor_job(
                        self._api._get_socket, False
                    )
                    if sock_res is not True:
                        _LOGGER.error("Failed to establish connection")
                        await asyncio.sleep(1)
                        continue
                    self._api.set_socketPersistent(True)
                    msg = await self._hass.async_add_executor_job(self._api._receive)
                except TimeoutError:
                    _LOGGER.warning("No msg while polling")
                    async with self._api_lock:
                        await self._hass.async_add_executor_job(
                            self._api.heartbeat,
                            True,
                        )
                        if getattr(
                            self._api, "children", None
                        ) and self._supports_subdev_query(self._api):
                            await self._hass.async_add_executor_job(
                                lambda: self._api.subdev_query(nowait=True)
                            )
                    continue
                except Exception:
                    _LOGGER.exception("Error when polling socket")
                    self._api._check_socket_close(True)
                    await asyncio.sleep(1)
                    continue

                if not msg or len(msg.payload) == 0:
                    # Null payload: could be a heartbeat reply (cmd=9, seqno=0) or a control ACK.
                    cmd = getattr(msg, "cmd", None) if msg else None
                    seqno = getattr(msg, "seqno", None) if msg else None
                    if (
                        cmd == tinytuya.HEART_BEAT
                        or not isinstance(seqno, int)
                        or seqno <= 0
                    ):
                        _LOGGER.debug(
                            "PROTOCOL: Ignoring non-control empty payload (cmd=%s, seqno=%s)",
                            cmd,
                            seqno,
                        )
                        continue
                    event = self._api_pending_acks.pop(seqno, None)
                    if event is not None:
                        event.set()
                        _LOGGER.debug("PROTOCOL: ACKED seqno=%d", seqno)
                    else:
                        self._api_recent_acks.append(seqno)
                        _LOGGER.debug(
                            "%s: Ignoring unexpected/late ACK seqno=%d (cmd=%s)",
                            self.name,
                            seqno,
                            cmd,
                        )
                    continue

                poll = self._api._process_message(msg)
                if (
                    isinstance(poll, dict)
                    and poll.get("reqType")
                    in ("subdev_online_stat_report", "subdev_online_stat_query")
                    and isinstance(poll.get("data"), dict)
                ):
                    await self._async_handle_subdev_online_stat(poll["data"])
                    continue

                if isinstance(poll, dict) and "cid" in poll:
                    cid = poll["cid"]
                    _LOGGER.debug("Push message for cid: %s", cid)
                    child = self._find_child_device(cid)
                    if not child:
                        _LOGGER.warning("Receive unknown cid: %s, %s", cid, self.dev_id)
                        continue
                    if not child._online:
                        continue
                    if "dps" in poll:
                        poll = poll["dps"]
                    await child._poll_queue.put(poll)
                    continue

                if isinstance(poll, dict) and "dps" in poll:
                    poll = poll["dps"]
                yield poll

        # Close the persistent connection when exiting the loop
        self._api.set_socketPersistent(False)
        if self._api.parent:
            self._api.parent.set_socketPersistent(False)

    def set_detected_product_id(self, product_id):
        self._product_ids.append(product_id)

    async def async_possible_types(self):
        cached_state = self._get_cached_state()
        if len(cached_state) <= 1:
            # in case of device22 devices, we need to poll them with a dp
            # that exists on the device to get anything back.  Most switch-like
            # devices have dp 1. Lights generally start from 20.  101 is where
            # vendor specific dps start.  Between them, these three should cover
            # most devices.  148 covers a doorbell device that didn't have these
            # 201 covers remote controllers and 2 and 9 cover others without 1
            async with self._api_lock:
                self._api.set_dpsUsed(
                    {
                        "1": None,
                        "2": None,
                        "9": None,
                        "20": None,
                        "60": None,
                        "101": None,
                        "148": None,
                        "201": None,
                    }
                )
            await self.async_refresh()
            cached_state = self._get_cached_state()

        return await self._hass.async_add_executor_job(
            _collect_possible_matches,
            cached_state,
            self._product_ids,
        )

    async def async_inferred_type(self):
        best_match = None
        best_quality = 0
        cached_state = self._get_cached_state()
        possible = await self.async_possible_types()
        for config in possible:
            quality = config.match_quality(cached_state, self._product_ids)
            _LOGGER.info(
                "%s considering %s with quality %s",
                self.name,
                config.name,
                quality,
            )
            if quality > best_quality:
                best_quality = quality
                best_match = config

        if best_match:
            return best_match.config_type

        _LOGGER.warning(
            "Detection for %s with dps %s failed",
            self.name,
            log_json(cached_state),
        )

    async def async_refresh(self):
        _LOGGER.debug("Refreshing device state for %s", self.name)
        if not self._running:
            await self._retry_on_failed_connection(
                lambda: self._refresh_cached_state(),
                f"Failed to refresh device state for {self.name}.",
            )

    def get_property(self, dps_id):
        cached_state = self._get_cached_state()
        return cached_state.get(dps_id)

    async def async_set_property(self, dps_id, value):
        await self.async_set_properties({dps_id: value})

    def anticipate_property_value(self, dps_id, value):
        """
        Update a value in the cached state only. This is good for when you
        know the device will reflect a new state in the next update, but
        don't want to wait for that update for the device to represent
        this state.

        The anticipated value will be cleared with the next update.
        """
        self._cached_state[dps_id] = value

    def _reset_cached_state(self):
        self._cached_state = {"updated_at": 0}
        self._pending_updates = {}
        self._last_connection = 0
        self._last_full_poll = 0

    def _refresh_cached_state(self):
        new_state = self._api.status()
        if new_state:
            if "Err" not in new_state:
                self._cached_state = self._cached_state | new_state.get("dps", {})
                self._cached_state["updated_at"] = time()
                for entity in self._children:
                    for dp in entity._config.dps():
                        # Clear non-persistant dps that were not in the poll
                        if not dp.persist and dp.id not in new_state.get("dps", {}):
                            self._cached_state.pop(dp.id, None)
                    entity.schedule_update_ha_state()
            elif self._api_working_protocol_failures == 1:
                _LOGGER.warning(
                    "%s protocol error %s: %s",
                    self.name,
                    new_state.get("Err"),
                    new_state.get("Error", "message not provided"),
                )
            else:
                _LOGGER.debug(
                    "%s protocol error %s: %s",
                    self.name,
                    new_state.get("Err"),
                    new_state.get("Error", "message not provided"),
                )
        _LOGGER.debug(
            "%s refreshed device state: %s",
            self.name,
            log_json(new_state),
        )
        _LOGGER.debug(
            "new state (incl pending): %s",
            log_json(self._get_cached_state()),
        )
        return new_state

    async def async_set_properties(self, properties):
        if len(properties) == 0 or not self._online:
            return

        self._add_properties_to_pending_updates(properties)
        await self._send_pending_updates()

    def _add_properties_to_pending_updates(self, properties):
        now = time()

        pending_updates = self._get_pending_updates()
        for key, value in properties.items():
            pending_updates[key] = {
                "value": value,
                "updated_at": now,
                "sent": False,
            }

        _LOGGER.debug(
            "%s new pending updates: %s",
            self.name,
            log_json(pending_updates),
        )

    def _remove_properties_from_pending_updates(self, data):
        self._pending_updates = {
            key: value
            for key, value in self._pending_updates.items()
            if key not in data or not value["sent"] or data[key] != value["value"]
        }
        for props, event in list(self._own_pending_acks):
            if not self._has_unconfirmed_properties(props):
                event.set()

    async def _send_pending_updates(self):
        pending_properties = self._get_unsent_properties()

        _LOGGER.debug(
            "%s sending dps update: %s",
            self.name,
            log_json(pending_properties),
        )

        await self._async_send_control_and_wait_ack(
            lambda: self._set_values(pending_properties),
            "Failed to update device state.",
            properties=pending_properties,
        )

    def _get_transport_api(self):
        if self.dev_cid and getattr(self._api, "parent", None) is not None:
            return self._api.parent
        return self._api

    def _has_unconfirmed_properties(self, properties):
        pending_updates = self._get_pending_updates()
        return any(
            key in pending_updates and pending_updates[key]["value"] == value
            for key, value in properties.items()
        )

    def _set_values(self, properties):
        retval = self._api.set_multiple_values(properties, nowait=True)
        now = time()
        self._last_connection = now
        pending_updates = self._get_pending_updates()
        for key in properties.keys():
            if key in pending_updates:
                pending_updates[key]["updated_at"] = now
                pending_updates[key]["sent"] = True
        return retval

    async def _async_send_control_and_wait_ack(
        self, func, error_message, properties=None
    ):
        transport = self._get_transport_api()
        max_attempts = 1 + (self._CONTROL_RETRY_LIMIT if properties else 0)
        retval = None

        for attempt in range(max_attempts):
            event = None
            seqno = None
            async with self._api_cmd_semaphore:
                try:
                    async with self._api_lock:
                        expected_seqno = getattr(transport, "seqno", None)
                        if isinstance(expected_seqno, int) and expected_seqno > 0:
                            seqno = expected_seqno
                            event = asyncio.Event()
                            self._api_pending_acks[seqno] = event

                        retval = await self._hass.async_add_executor_job(func)
                        if isinstance(retval, dict) and "Error" in retval:
                            raise AttributeError(retval["Error"])

                        raw_sent = getattr(transport, "raw_sent", None)
                        actual_seqno = getattr(raw_sent, "seqno", None)
                        if (
                            isinstance(actual_seqno, int)
                            and actual_seqno > 0
                            and actual_seqno != seqno
                        ):
                            if seqno is not None:
                                self._api_pending_acks.pop(seqno, None)
                            seqno = actual_seqno
                            if seqno in self._api_recent_acks:
                                self._api_recent_acks.remove(seqno)
                                event = None
                            else:
                                event = asyncio.Event()
                                self._api_pending_acks[seqno] = event
                        if seqno is not None:
                            _LOGGER.debug("PROTOCOL: SENT seqno=%d", seqno)
                except Exception:
                    _LOGGER.exception("%s: %s", self.name, error_message)
                    if seqno is not None:
                        self._api_pending_acks.pop(seqno, None)
                    return None

                if event is None:
                    return retval

                own_entry = (properties, event) if properties else None
                if own_entry is not None:
                    self._own_pending_acks.append(own_entry)
                    if not self._has_unconfirmed_properties(properties):
                        event.set()

                try:
                    await asyncio.wait_for(event.wait(), self._ACK_TIMEOUT)
                    return retval
                except asyncio.TimeoutError:
                    self._api_pending_acks.pop(seqno, None)
                    _LOGGER.warning(
                        "%s: Timeout waiting for ACK seqno=%d (attempt %d/%d)",
                        self.name,
                        seqno,
                        attempt + 1,
                        max_attempts,
                    )
                    if properties and not self._has_unconfirmed_properties(properties):
                        _LOGGER.debug(
                            "%s: Properties already confirmed by push; skipping retry",
                            self.name,
                        )
                        return retval
                finally:
                    self._api_pending_acks.pop(seqno, None)
                    if own_entry is not None and own_entry in self._own_pending_acks:
                        self._own_pending_acks.remove(own_entry)
        return retval

    async def _retry_on_failed_connection(self, func, error_message):
        if self._api_protocol_version_index is None:
            await self._rotate_api_protocol_version()
        auto = (self._protocol_configured == "auto") and (
            not self._api_protocol_working
        )
        dev22 = self._protocol_configured in (3.22, 3.42, 3.52)
        connections = (
            self._AUTO_CONNECTION_ATTEMPTS
            if auto
            else (
                self._SINGLE_PROTO_CONNECTION_ATTEMPTS * 2
                if dev22
                else self._SINGLE_PROTO_CONNECTION_ATTEMPTS
            )
        )

        last_err_code = None
        last_err_msg = None
        for i in range(connections):
            try:
                if not self._hass.is_stopping:
                    async with self._api_lock:
                        retval = await self._hass.async_add_executor_job(func)
                    if isinstance(retval, dict) and "Error" in retval:
                        last_err_code = retval.get("Err")
                        last_err_msg = retval.get("Error")
                        if last_err_code == "900":
                            # Some devices (e.g. IR/RF remotes) never return
                            # status data; error 900 is their normal response
                            # to a status query. Treat as reachable with no
                            # data so commands can still be sent.
                            self._cached_state["updated_at"] = time()
                            retval = None
                        else:
                            raise AttributeError(retval["Error"])
                    self._api_protocol_working = True
                    self._api_working_protocol_failures = 0
                    return retval
            except BaseException as e:
                _LOGGER.debug(
                    "Retrying after exception %s %s (%d/%d)",
                    type(e).__name__,
                    e,
                    i,
                    connections,
                )
                # Ensure we have a fresh connection for the next attempt
                self._api.set_socketPersistent(False)
                if self._api.parent:
                    self._api.parent.set_socketPersistent(False)

                if i + 1 == connections:
                    self._reset_cached_state()
                    self._api_working_protocol_failures += 1
                    if (
                        self._api_working_protocol_failures
                        > self._AUTO_FAILURE_RESET_COUNT
                    ):
                        self._api_protocol_working = False
                        for entity in self._children:
                            entity.async_schedule_update_ha_state()
                    if last_err_code:
                        log_format = "%s Device reported error %s: %s%s"
                        log_args = (
                            error_message,
                            last_err_code,
                            last_err_msg,
                            _ERROR_HINTS.get(last_err_code, ""),
                        )
                    else:
                        log_format = "%s"
                        log_args = (error_message,)

                    if self._api_working_protocol_failures == 1 and not (
                        last_err_code == "914" and self._protocol_configured == "auto"
                    ):
                        _LOGGER.error(log_format, *log_args)
                    else:
                        _LOGGER.debug(log_format, *log_args)

                if not self._api_protocol_working:
                    await self._rotate_api_protocol_version()

    def _get_cached_state(self):
        cached_state = self._cached_state.copy()
        return {**cached_state, **self._get_pending_properties()}

    def _get_pending_properties(self):
        return {key: prop["value"] for key, prop in self._get_pending_updates().items()}

    def _get_unsent_properties(self):
        return {
            key: info["value"]
            for key, info in self._get_pending_updates().items()
            if not info["sent"]
        }

    def _get_pending_updates(self):
        now = time()
        # filter out any sent and timed out updates
        self._pending_updates = {
            key: value
            for key, value in self._pending_updates.items()
            if not value["sent"]
            or now - value.get("updated_at", 0) < self._FAKE_IT_TIMEOUT
        }
        return self._pending_updates

    async def _rotate_api_protocol_version(self):
        if self._api_protocol_version_index is None:
            try:
                self._api_protocol_version_index = API_PROTOCOL_VERSIONS.index(
                    self._protocol_configured
                )
            except ValueError:
                self._api_protocol_version_index = 0

        # only rotate if configured as auto
        elif self._protocol_configured == "auto":
            self._api_protocol_version_index += 1

        if self._api_protocol_version_index >= len(API_PROTOCOL_VERSIONS):
            self._api_protocol_version_index = 0

        new_version = API_PROTOCOL_VERSIONS[self._api_protocol_version_index]
        _LOGGER.debug(
            "Setting protocol version for %s to %s",
            self.name,
            new_version,
        )
        # Only enable tinytuya's "device22" auto-detect when exlpicitly requested
        # as 3.22, 3.42, or 3.52
        # Enabling this on other devices can cause them to stop responding to commands,
        # as once tinytuya decides to switch to it, it never switches back.
        # 3.2 always uses the "device22" protocol variant.
        # 3.22 is a fake version that actually means 3.3 with auto-detect enabled
        # likewise 3.42 and 3.52 actually mean 3.4 and 3.5 with auto-detect enabled.
        #
        # Note: "device22" is a misnomer for historical reasons. Not all devices with
        # 22 character device ids use this protocol variant.
        if new_version == 3.22:
            new_version = 3.3
            self._api.disabledetect = False
        elif new_version == 3.42:
            new_version = 3.4
            self._api.disabledetect = False
        elif new_version == 3.52:
            new_version = 3.5
            self._api.disabledetect = False
        else:
            self._api.disabledetect = True

        await self._hass.async_add_executor_job(
            self._api.set_version,
            new_version,
        )
        if self._api.parent:
            await self._hass.async_add_executor_job(
                self._api.parent.set_version,
                new_version,
            )

    @staticmethod
    def get_key_for_value(obj, value, fallback=None):
        keys = list(obj.keys())
        values = list(obj.values())
        return keys[values.index(value)] if value in values else fallback


def setup_device(hass: HomeAssistant, config: dict):
    """Setup a tuya device based on passed in config."""

    _LOGGER.info("Creating device: %s", get_device_id(config))
    hass.data[DOMAIN] = hass.data.get(DOMAIN, {})
    device = TuyaLocalDevice(
        config[CONF_NAME],
        config[CONF_DEVICE_ID],
        config[CONF_HOST],
        config[CONF_LOCAL_KEY],
        config[CONF_PROTOCOL_VERSION],
        config.get(CONF_DEVICE_CID),
        hass,
        config[CONF_POLL_ONLY],
        manufacturer=config.get(CONF_MANUFACTURER),
        model=config.get(CONF_MODEL),
    )
    hass.data[DOMAIN][get_device_id(config)] = {
        "device": device,
        "tuyadevice": device._api,
        "tuyadevicelock": device._api_lock,
        "tuyadevicesemaphore": device._api_cmd_semaphore,
        "tuyadeviceacks": device._api_pending_acks,
        "tuyadevicerecentacks": device._api_recent_acks,
    }

    return device


async def async_delete_device(hass: HomeAssistant, config: dict):
    device_id = get_device_id(config)
    _LOGGER.info("Deleting device: %s", device_id)
    domain_data = hass.data.get(DOMAIN, {})
    device_entry = domain_data.get(device_id)
    if device_entry is None:
        return

    device = device_entry.get("device")
    if device is not None:
        await device.async_stop()
        device_entry.pop("device", None)
    device_entry.pop("tuyadevice", None)
    device_entry.pop("tuyadevicelock", None)
    device_entry.pop("tuyadevicesemaphore", None)
    device_entry.pop("tuyadeviceacks", None)
    device_entry.pop("tuyadevicerecentacks", None)
    # Platform setup may cache entity instances in this bucket by config_id.
    # Only drop empty buckets here; async_unload_entry removes the whole bucket
    # after forwarded platform unloads complete.
    if not device_entry:
        domain_data.pop(device_id, None)
