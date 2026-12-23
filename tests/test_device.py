import asyncio
import logging
from time import time
from unittest.mock import MagicMock

import pytest
from homeassistant.core import CoreState

from custom_components.tuya_local.const import CONF_DEVICE_ID, DOMAIN
from custom_components.tuya_local.device import TuyaLocalDevice, async_delete_device

from .const import EUROM_600_HEATER_PAYLOAD


@pytest.fixture
def mock_api(mocker):
    mock = mocker.patch("tinytuya.Device")
    mock.parent = None
    yield mock


@pytest.fixture
def patched_hass(hass, mocker):
    hass.is_running = True
    hass.is_stopping = False
    hass.data = {"tuya_local": {}}

    async def job(func, *args):
        print(f"{args}")
        return func(*args)

    mocker.patch.object(hass, "async_add_executor_job", side_effect=job)
    mocker.patch.object(hass, "async_create_task")
    return hass


@pytest.fixture
def subject(patched_hass, mock_api, mocker):
    subject = TuyaLocalDevice(
        "Some name",
        "some_dev_id",
        "some.ip.address",
        "some_local_key",
        "auto",
        None,
        patched_hass,
    )
    # For most tests we want the protocol working
    subject._api_protocol_version_index = 0
    subject._api_protocol_working = True
    subject._protocol_configured = "auto"
    return subject


def test_name(subject):
    """Returns the name given at instantiation."""
    assert subject.name == "Some name"


def test_unique_id(subject, mock_api):
    """Returns the unique ID presented by the API class."""
    assert subject.unique_id is mock_api().id


def test_subdevice_unique_id_is_scoped_by_gateway(patched_hass, mock_api):
    """Returns a gateway-scoped ID for a child device."""
    subject = TuyaLocalDevice(
        "Some name",
        "gateway_id",
        "some.ip.address",
        "some_local_key",
        "3.3",
        "child_id",
        patched_hass,
    )

    assert subject.unique_id == "gateway_id/child_id"


def test_subdevices_share_gateway_lock_on_init(patched_hass, mock_api):
    """Subdevices under the same gateway share the parent device and lock."""
    child1 = TuyaLocalDevice(
        "Child 1",
        "gateway_id",
        "some.ip.address",
        "some_local_key",
        "3.3",
        "cid1",
        patched_hass,
    )
    child2 = TuyaLocalDevice(
        "Child 2",
        "gateway_id",
        "some.ip.address",
        "some_local_key",
        "3.3",
        "cid2",
        patched_hass,
    )

    assert child1._api_lock is child2._api_lock
    assert patched_hass.data[DOMAIN]["gateway_id"]["tuyadevicelock"] is child1._api_lock


def test_device_info(subject, mock_api):
    """Returns generic info plus the unique ID for categorisation."""
    assert subject.device_info == {
        "identifiers": {("tuya_local", mock_api().id)},
        "name": "Some name",
        "manufacturer": "Tuya",
    }


@pytest.mark.asyncio
async def test_delete_keeps_device_entry_when_stop_fails(hass, mocker):
    """Device cache should not be removed before stop succeeds."""
    device = mocker.MagicMock()
    device.async_stop = mocker.AsyncMock(side_effect=RuntimeError("stop failed"))
    hass.data[DOMAIN] = {
        "deviceid": {
            "device": device,
            "tuyadevice": mocker.MagicMock(),
            "tuyadevicelock": mocker.MagicMock(),
        }
    }

    with pytest.raises(RuntimeError, match="stop failed"):
        await async_delete_device(hass, {CONF_DEVICE_ID: "deviceid"})

    assert hass.data[DOMAIN]["deviceid"]["device"] is device


def test_has_returned_state(subject):
    """Returns True if the device has returned its state."""
    subject._cached_state = EUROM_600_HEATER_PAYLOAD
    assert subject.has_returned_state

    subject._cached_state = {"updated_at": 0}
    assert not subject.has_returned_state


@pytest.mark.asyncio
async def test_refreshes_state_if_no_cached_state_exists(subject, mocker):
    subject._cached_state = {}
    subject.async_refresh = mocker.AsyncMock()

    await subject.async_inferred_type()

    subject.async_refresh.assert_awaited()


@pytest.mark.asyncio
async def test_detection_returns_none_when_device_type_not_detected(subject):
    subject._cached_state = {"192": False, "updated_at": time()}
    assert await subject.async_inferred_type() is None


@pytest.mark.asyncio
async def test_refresh_retries_up_to_eleven_times(subject, mock_api):
    subject._api_protocol_working = False
    mock_api().status.side_effect = [
        Exception("Error"),
        Exception("Error"),
        Exception("Error"),
        Exception("Error"),
        Exception("Error"),
        Exception("Error"),
        Exception("Error"),
        Exception("Error"),
        Exception("Error"),
        Exception("Error"),
        {"dps": {"1": False}},
    ]

    await subject.async_refresh()

    assert mock_api().status.call_count == 11
    assert subject._cached_state["1"] is False


@pytest.mark.asyncio
async def test_refresh_clears_cache_after_allowed_failures(subject, mock_api):
    subject._cached_state = {"1": True}
    subject._pending_updates = {
        "1": {"value": False, "updated_at": time(), "sent": True}
    }
    mock_api().status.side_effect = [
        Exception("Error"),
        Exception("Error"),
        Exception("Error"),
    ]

    await subject.async_refresh()

    assert mock_api().status.call_count == 3
    assert subject._cached_state == {"updated_at": 0}
    assert subject._pending_updates == {}


@pytest.mark.asyncio
async def test_api_protocol_version_is_rotated_with_each_failure(
    subject, mock_api, mocker
):
    subject._api_protocol_version_index = None
    subject._api_protocol_working = False
    mock_api().status.side_effect = [
        Exception("Error"),
        Exception("Error"),
        Exception("Error"),
        Exception("Error"),
        Exception("Error"),
        Exception("Error"),
        Exception("Error"),
    ]
    await subject.async_refresh()

    mock_api().set_version.assert_has_calls(
        [
            mocker.call(3.3),
            mocker.call(3.1),
            mocker.call(3.2),
            mocker.call(3.4),
            mocker.call(3.5),
            mocker.call(3.3),
            mocker.call(3.4),
            mocker.call(3.5),
            mocker.call(3.3),
            mocker.call(3.1),
            mocker.call(3.2),
            mocker.call(3.4),
            mocker.call(3.5),
            mocker.call(3.3),
            mocker.call(3.4),
            mocker.call(3.5),
            mocker.call(3.3),
            mocker.call(3.1),
        ]
    )


@pytest.mark.asyncio
async def test_api_protocol_version_is_stable_once_successful(
    subject, mock_api, mocker
):
    subject._api_protocol_version_index = None
    subject._api_protocol_working = False
    mock_api().status.side_effect = [
        Exception("Error"),
        Exception("Error"),
        Exception("Error"),
        {"dps": {"1": False}},
        {"dps": {"1": False}},
        Exception("Error"),
        Exception("Error"),
        {"dps": {"1": False}},
    ]

    await subject.async_refresh()
    assert subject._api_protocol_version_index == 3
    assert subject._api_protocol_working
    await subject.async_refresh()
    assert subject._api_protocol_version_index == 3
    await subject.async_refresh()
    assert subject._api_protocol_version_index == 3

    mock_api().set_version.assert_has_calls(
        [
            mocker.call(3.1),
            mocker.call(3.2),
            mocker.call(3.4),
        ]
    )


@pytest.mark.asyncio
async def test_api_protocol_version_is_not_rotated_when_not_auto(subject, mock_api):
    # Set up preconditions for the test

    subject._protocol_configured = 3.4
    subject._api_protocol_version_index = None
    subject._api_protocol_working = False
    mock_api().status.side_effect = [
        Exception("Error"),
        Exception("Error"),
        Exception("Error"),
        {"dps": {"1": False}},
        {"dps": {"1": False}},
        Exception("Error"),
        Exception("Error"),
        Exception("Error"),
        Exception("Error"),
        Exception("Error"),
        Exception("Error"),
        Exception("Error"),
        {"dps": {"1": False}},
    ]
    await subject._rotate_api_protocol_version()
    mock_api().set_version.assert_called_once_with(3.4)
    mock_api().set_version.reset_mock()

    await subject.async_refresh()
    assert subject._api_protocol_version_index == 3
    await subject.async_refresh()
    assert subject._api_protocol_version_index == 3
    await subject.async_refresh()
    assert subject._api_protocol_version_index == 3


def test_reset_cached_state_clears_cached_state_and_pending_updates(subject):
    subject._cached_state = {"1": True, "updated_at": time()}
    subject._pending_updates = {
        "1": {"value": False, "updated_at": time(), "sent": True}
    }

    subject._reset_cached_state()

    assert subject._cached_state == {"updated_at": 0}
    assert subject._pending_updates == {}


def test_get_property_returns_value_from_cached_state(subject):
    subject._cached_state = {"1": True}
    assert subject.get_property("1") is True


def test_get_property_returns_pending_update_value(subject):
    subject._pending_updates = {
        "1": {"value": False, "updated_at": time() - 4, "sent": True}
    }
    assert subject.get_property("1") is False


def test_pending_update_value_overrides_cached_value(subject):
    subject._cached_state = {"1": True}
    subject._pending_updates = {
        "1": {"value": False, "updated_at": time() - 4, "sent": True}
    }

    assert subject.get_property("1") is False


def test_expired_pending_update_value_does_not_override_cached_value(subject):
    subject._cached_state = {"1": True}
    subject._pending_updates = {
        "1": {"value": False, "updated_at": time() - 5, "sent": True}
    }

    assert subject.get_property("1") is True


def test_get_property_returns_none_when_value_does_not_exist(subject):
    subject._cached_state = {"1": True}
    assert subject.get_property("2") is None


@pytest.mark.asyncio
async def test_async_set_property_sends_to_api(subject, mock_api):
    mock_api().seqno = 1
    mock_api().raw_sent = MagicMock(seqno=1, cmd=7)

    async def send_and_ack():
        task = asyncio.create_task(subject.async_set_property("1", False))
        await asyncio.sleep(0)
        assert 1 in subject._api_pending_acks
        subject._api_pending_acks.pop(1).set()
        await task

    await send_and_ack()
    mock_api().set_multiple_values.assert_called_once()
    assert not subject._api_pending_acks


@pytest.mark.asyncio
async def test_send_control_clears_pending_ack_on_error(subject, mock_api):
    mock_api().seqno = 2
    mock_api().set_multiple_values.return_value = {"Error": "Command failed"}

    await subject.async_set_property("1", False)

    mock_api().set_multiple_values.assert_called_once()
    assert not subject._api_pending_acks


@pytest.mark.asyncio
async def test_send_control_retries_once_on_ack_timeout(subject, mock_api):
    subject._ACK_TIMEOUT = 0.02
    seqnos = iter([10, 11])

    def fake_set_values(props, nowait=True):
        s = next(seqnos)
        mock_api().raw_sent = MagicMock(seqno=s, cmd=7)
        mock_api().seqno = s + 1
        return None

    mock_api().seqno = 10
    mock_api().set_multiple_values.side_effect = fake_set_values

    await subject.async_set_property("1", False)

    assert mock_api().set_multiple_values.call_count == 2
    assert not subject._api_pending_acks
    # Control timeout must NOT forcibly close the shared gateway socket
    mock_api()._check_socket_close.assert_not_called()


@pytest.mark.asyncio
async def test_send_control_wakes_immediately_when_push_confirms_property(
    subject, mock_api
):
    subject._ACK_TIMEOUT = 1.0
    mock_api().seqno = 20
    mock_api().raw_sent = MagicMock(seqno=20, cmd=7)

    async def confirm_via_push():
        await asyncio.sleep(0.01)
        # Simulate cmd=8 push confirming DP "1" = False while cmd=7 ACK was omitted
        subject._remove_properties_from_pending_updates({"1": False})

    start = time()
    await asyncio.gather(
        subject.async_set_property("1", False),
        confirm_via_push(),
    )
    elapsed = time() - start

    mock_api().set_multiple_values.assert_called_once()
    assert elapsed < 0.3
    assert not subject._api_pending_acks
    assert not subject._own_pending_acks


@pytest.mark.asyncio
async def test_send_control_does_not_hold_api_lock_while_waiting_ack(subject, mock_api):
    subject._ACK_TIMEOUT = 0.5
    mock_api().seqno = 30
    mock_api().raw_sent = MagicMock(seqno=30, cmd=7)

    task = asyncio.create_task(subject.async_set_property("1", False))
    await asyncio.sleep(0)
    assert 30 in subject._api_pending_acks
    # _api_lock must NOT be held while awaiting ACK (prevents deadlock with async_receive)
    assert not subject._api_lock.locked()
    subject._api_pending_acks.pop(30).set()
    await task


@pytest.mark.asyncio
async def test_set_property_immediately_stores_pending_updates(subject):
    subject._cached_state = {"1": True}
    await subject.async_set_property("1", False)
    assert not subject.get_property("1")


@pytest.mark.asyncio
async def test_set_properties_takes_no_action_when_nothing_provided(subject, mocker):
    mock = mocker.patch("asyncio.sleep")
    await subject.async_set_properties({})
    mock.assert_not_called()


def test_anticipate_property_value_updates_cached_state(subject):
    subject._cached_state = {"1": True}
    subject.anticipate_property_value("1", False)
    assert subject._cached_state["1"] is False


def test_get_key_for_value_returns_key_from_object_matching_value(subject):
    obj = {"key1": "value1", "key2": "value2"}

    assert TuyaLocalDevice.get_key_for_value(obj, "value1") == "key1"
    assert TuyaLocalDevice.get_key_for_value(obj, "value2") == "key2"


def test_get_key_for_value_returns_fallback_when_value_not_found(subject):
    obj = {"key1": "value1", "key2": "value2"}
    assert TuyaLocalDevice.get_key_for_value(obj, "value3", fallback="fb") == "fb"


def test_refresh_cached_state(subject, mock_api):
    # set up preconditions
    mock_api().status.return_value = {"dps": {"1": "CHANGED"}}
    subject._cached_state = {"1": "UNCHANGED", "updated_at": 123}

    # call the function under test
    subject._refresh_cached_state()

    # Did it call the API as expected?
    mock_api().status.assert_called_once()
    # Did it update the cached state?
    assert subject._cached_state == {"1": "CHANGED"} | subject._cached_state
    # Did it update the timestamp on the cached state?
    assert subject._cached_state["updated_at"] == pytest.approx(time(), abs=2)


def test_set_values(subject, mock_api):
    # set up preconditions
    subject._pending_updates = {
        "1": {"value": "sample", "updated_at": time() - 2, "sent": False},
    }

    # call the function under test
    subject._set_values({"1": "sample"})

    # did it send what it was asked?
    mock_api().set_multiple_values.assert_called_once_with({"1": "sample"}, nowait=True)
    # did it mark the pending updates as sent?
    assert subject._pending_updates["1"]["sent"]
    # did it update the time on the pending updates?
    assert subject._pending_updates["1"]["updated_at"] == pytest.approx(time(), abs=2)
    # did it lock and unlock when sending
    # subject._lock.acquire.assert_called_once()
    # subject._lock.release.assert_called_once()


def test_pending_updates_cleared_on_receipt(subject):
    # Set up the preconditions
    now = time()
    subject._pending_updates = {
        "1": {"value": True, "updated_at": now, "sent": True},
        "2": {"value": True, "updated_at": now, "sent": False},  # unsent
        "3": {"value": True, "updated_at": now, "sent": True},  # unmatched
        "4": {"value": True, "updated_at": now, "sent": True},  # not received
    }
    subject._remove_properties_from_pending_updates({"1": True, "2": True, "3": False})
    assert subject._pending_updates == {
        "2": {"value": True, "updated_at": now, "sent": False},
        "3": {"value": True, "updated_at": now, "sent": True},
        "4": {"value": True, "updated_at": now, "sent": True},
    }


def test_actually_start(subject, mocker, patched_hass):
    # Set up the preconditions
    mocker.patch.object(subject, "receive_loop", return_value="LOOP")
    mocker.patch.object(subject, "_refresh_task", new=mocker.AsyncMock)
    subject._running = False
    mocker.patch.object(patched_hass, "async_create_task")
    # patched_hass.async_create_task = mocker.MagicMock()
    # patched_hass.bus.async_listen_once = mocker.AsyncMock()
    # patched_hass.bus.async_listen_once.return_value = "LISTENER"
    # run the function under test
    subject.actually_start()

    # did it register a listener for EVENT_HOMEASSISTANT_STOP?
    # patched_hass.bus.async_listen_once.assert_called_once_with(
    #     EVENT_HOMEASSISTANT_STOP, subject.async_stop
    # )
    # assert subject._shutdown_listener == "LISTENER"
    # did it set the running flag?
    assert subject._running
    # did it schedule the loop?
    # task.assert_called_once()


def test_start_starts_when_ha_running(subject, patched_hass, mocker):
    # Set up preconditions
    patched_hass.is_running = True
    listener = mocker.MagicMock()
    subject._startup_listener = listener
    subject.actually_start = mocker.MagicMock()

    # Call the function under test
    subject.start()

    # Did it actually start?
    subject.actually_start.assert_called_once()


def test_start_schedules_for_later_when_ha_starting(subject, patched_hass, mocker):
    # Set up preconditions
    patched_hass.state = CoreState.starting
    patched_hass.is_running = False
    subject.actually_start = mocker.MagicMock()

    # Call the function under test
    subject.start()

    # Did it avoid actually starting?
    subject.actually_start.assert_not_called()
    # Did it register a listener?
    # assert subject._startup_listener == "LISTENER"
    # patched_hass.bus.async_listen_once.assert_called_once_with(
    #     EVENT_HOMEASSISTANT_STARTED, subject.actually_start
    # )


def test_start_does_nothing_when_ha_stopping(subject, patched_hass, mocker):
    # Set up preconditions
    patched_hass.is_running = True
    patched_hass.is_stopping = True
    subject.actually_start = mocker.MagicMock()

    # Call the function under test
    subject.start()

    # Did it avoid actually starting?
    subject.actually_start.assert_not_called()
    # Did it avoid registering a listener?
    # patched_hass.bus.async_listen_once.assert_not_called()
    assert subject._startup_listener is None


@pytest.mark.asyncio
async def test_async_stop(subject, mocker):
    # Set up preconditions
    listener = mocker.MagicMock()
    subject._refresh_task = None
    subject._shutdown_listener = listener
    subject._children = [1, 2, 3]

    # Call the function under test
    await subject.async_stop()

    # Shutdown listener doesn't get cancelled as HA does that
    listener.assert_not_called()
    # Were the child entities cleared?
    assert subject._children == []
    # Did it wait for the refresh task to finish then clear it?
    # This doesn't work because AsyncMock only mocks awaitable method calls
    # but we want an awaitable object
    # refresh.assert_awaited_once()
    assert subject._refresh_task is None


@pytest.mark.asyncio
async def test_async_stop_when_not_running(subject):
    # Set up preconditions
    _refresh_task = None
    subject._shutdown_listener = None
    subject._children = []

    # Call the function under test
    await subject.async_stop()

    # Was the shutdown listener left empty?
    assert subject._shutdown_listener is None
    # Were the child entities cleared?
    assert subject._children == []
    # Was the refresh task left empty?
    assert subject._refresh_task is None


def test_register_first_entity_ha_running(subject, mocker):
    # Set up preconditions
    subject._children = []
    subject._running = False
    subject._startup_listener = None
    subject.start = mocker.MagicMock()
    entity = mocker.AsyncMock()
    entity._config = mocker.MagicMock()
    entity._config.dps.return_value = []
    # despite the name, the below HA function is not async and does not need to be awaited
    entity.async_schedule_update_ha_state = mocker.MagicMock()

    # Call the function under test
    subject.register_entity(entity)

    # Was the entity added to the list?
    assert subject._children == [entity]

    # Did we start the loop?
    subject.start.assert_called_once()


def test_register_subsequent_entity_ha_running(subject, mocker):
    # Set up preconditions
    first = mocker.AsyncMock()
    second = mocker.AsyncMock()
    second._config = mocker.MagicMock()
    second._config.dps.return_value = []
    subject._children = [first]
    subject._running = True

    subject._startup_listener = None
    subject.start = mocker.MagicMock()

    # Call the function under test
    subject.register_entity(second)

    # Was the entity added to the list?
    assert set(subject._children) == set([first, second])

    # Did we avoid restarting the loop?
    subject.start.assert_not_called()


def test_register_subsequent_entity_ha_starting(subject, mocker):
    # Set up preconditions
    first = mocker.AsyncMock()
    second = mocker.AsyncMock()
    second._config = mocker.MagicMock()
    second._config.dps.return_value = []
    subject._children = [first]
    subject._running = False
    subject._startup_listener = mocker.MagicMock()
    subject.start = mocker.MagicMock()

    # Call the function under test
    subject.register_entity(second)

    # Was the entity added to the list?
    assert set(subject._children) == set([first, second])
    # Did we avoid restarting the loop?
    subject.start.assert_not_called()


@pytest.mark.asyncio
async def test_unregister_one_of_many_entities(subject, mocker):
    # Set up preconditions
    subject._children = ["First", "Second"]
    subject.async_stop = mocker.AsyncMock()

    # Call the function under test
    await subject.async_unregister_entity("First")

    # Was the entity removed from the list?
    assert set(subject._children) == set(["Second"])
    # Is the loop still running?
    subject.async_stop.assert_not_called()


@pytest.mark.asyncio
async def test_unregister_last_entity(subject, mocker):
    # Set up preconditions
    subject._children = ["Last"]
    subject.async_stop = mocker.AsyncMock()

    # Call the function under test
    await subject.async_unregister_entity("Last")

    # Was the entity removed from the list?
    assert subject._children == []
    # Was the loop stopped?
    subject.async_stop.assert_called_once()


@pytest.mark.asyncio
async def test_async_receive(subject, mock_api, mocker):
    mocker.patch("asyncio.sleep", return_value=None)
    msg_hb = mocker.MagicMock()
    msg_hb.payload = b""
    msg_hb.cmd = 9  # HEART_BEAT
    msg_hb.seqno = 0
    msg_late_ack = mocker.MagicMock()
    msg_late_ack.payload = b""
    msg_late_ack.cmd = 7
    msg_late_ack.seqno = 99
    msg_ack = mocker.MagicMock()
    msg_ack.payload = b""
    msg_ack.cmd = 7
    msg_ack.seqno = 42
    msg_data = mocker.MagicMock()
    msg_data.payload = b"data"

    mock_api()._get_socket.side_effect = [905, True, True, True, True, True]
    mock_api()._receive.side_effect = [
        ConnectionResetError("socket closed"),
        msg_hb,
        msg_late_ack,
        msg_ack,
        msg_data,
    ]
    mock_api()._process_message.return_value = {"dps": {"1": "UPDATED"}}

    ack_event = asyncio.Event()
    subject._api_pending_acks[42] = ack_event

    subject._running = True
    loop = subject.async_receive()

    result = await loop.__anext__()
    mock_api()._check_socket_close.assert_called_once_with(True)
    assert ack_event.is_set()
    assert 42 not in subject._api_pending_acks
    assert result == {"1": "UPDATED"}

    subject._running = False
    mock_api().set_socketPersistent.reset_mock()
    with pytest.raises(StopAsyncIteration):
        await loop.__anext__()
    mock_api().set_socketPersistent.assert_called_once_with(False)


@pytest.mark.asyncio
async def test_async_receive_gateway_dispatches_to_child(
    patched_hass, mock_api, mocker
):
    gateway = TuyaLocalDevice(
        "Gateway",
        "gw_id",
        "some.ip.address",
        "some_local_key",
        "3.3",
        None,
        patched_hass,
    )
    child = TuyaLocalDevice(
        "Child",
        "gw_id",
        "some.ip.address",
        "some_local_key",
        "3.3",
        "cid1",
        patched_hass,
    )
    patched_hass.data[DOMAIN]["gw_id/cid1"] = {"device": child}

    msg_child = mocker.MagicMock()
    msg_child.payload = b"child_data"
    msg_gw = mocker.MagicMock()
    msg_gw.payload = b"gw_data"

    mock_api()._get_socket.return_value = True
    mock_api()._receive.side_effect = [msg_child, msg_gw]
    mock_api()._process_message.side_effect = [
        {"cid": "cid1", "dps": {"1": True}},
        {"dps": {"2": "gw_val"}},
    ]

    gateway._running = True
    child._running = True
    gw_loop = gateway.async_receive()
    child_loop = child.async_receive()

    gw_result = await gw_loop.__anext__()
    assert gw_result == {"2": "gw_val"}

    child_result = await child_loop.__anext__()
    assert child_result == {"1": True}


@pytest.mark.asyncio
async def test_async_receive_subdevice_polls_on_timeout(patched_hass, mock_api, mocker):
    child = TuyaLocalDevice(
        "Child",
        "gw_id",
        "some.ip.address",
        "some_local_key",
        "3.3",
        "cid1",
        patched_hass,
    )
    child._poll_queue.get = mocker.AsyncMock(
        side_effect=[asyncio.TimeoutError, {"1": False}]
    )

    child._running = True
    child_loop = child.async_receive()
    result = await child_loop.__anext__()

    mock_api().status.assert_called_once_with(nowait=True)
    assert result == {"1": False}


@pytest.mark.asyncio
async def test_subdevice_marked_unavailable_after_poll_timeout(
    patched_hass, mock_api, mocker
):
    child = TuyaLocalDevice(
        "Child",
        "gw_id",
        "some.ip.address",
        "some_local_key",
        "3.3",
        "cid1",
        patched_hass,
    )
    entity = mocker.MagicMock()
    child._children = [entity]
    child._cached_state = {
        "1": True,
        "updated_at": time() - child._POLLING_INTERVAL - 1,
    }
    assert child.has_returned_state

    child._poll_queue.get = mocker.AsyncMock(
        side_effect=[asyncio.TimeoutError, {"1": False}]
    )

    child._running = True
    child_loop = child.async_receive()
    result = await child_loop.__anext__()

    assert not child.has_returned_state
    # Called once when marked offline on timeout, and once when marked back online on poll
    assert entity.schedule_update_ha_state.call_count == 2
    assert result == {"1": False}


@pytest.mark.asyncio
async def test_subdevice_online_stat_report_marks_offline_and_online(
    patched_hass, mock_api, mocker
):
    gateway = TuyaLocalDevice(
        "Gateway",
        "gw_id",
        "some.ip.address",
        "some_local_key",
        "3.3",
        None,
        patched_hass,
    )
    child = TuyaLocalDevice(
        "Child",
        "gw_id",
        "some.ip.address",
        "some_local_key",
        "3.3",
        "cid1",
        patched_hass,
    )
    entity = mocker.MagicMock()
    child._children = [entity]
    child._cached_state = {"1": True, "updated_at": time()}
    patched_hass.data[DOMAIN]["gw_id/cid1"] = {"device": child}

    msg1 = mocker.MagicMock(payload=b"stat_offline")
    msg2 = mocker.MagicMock(payload=b"stale_cid_push")
    msg3 = mocker.MagicMock(payload=b"stat_online")
    msg4 = mocker.MagicMock(payload=b"gw_dps")

    mock_api()._get_socket.return_value = True
    mock_api()._receive.side_effect = [msg1, msg2, msg3, msg4]
    mock_api()._process_message.side_effect = [
        {
            "reqType": "subdev_online_stat_report",
            "data": {"online": [], "offline": ["cid1"]},
        },
        {"cid": "cid1", "dps": {"1": True}},
        {
            "reqType": "subdev_online_stat_query",
            "data": {"cids": ["cid1"], "online": [1]},
        },
        {"dps": {"2": "gw_val"}},
    ]

    gateway._running = True
    gw_loop = gateway.async_receive()
    gw_result = await gw_loop.__anext__()

    assert gw_result == {"2": "gw_val"}
    # Stale push while offline was ignored
    assert child._poll_queue.empty()
    # Child was marked offline then online again, triggering status poll
    assert child._online is True
    assert not child.has_returned_state
    assert entity.schedule_update_ha_state.call_count == 2
    mock_api().status.assert_called_once_with(nowait=True)


@pytest.mark.asyncio
async def test_offline_subdevice_queries_gateway_on_timeout(
    patched_hass, mock_api, mocker
):
    child = TuyaLocalDevice(
        "Child",
        "gw_id",
        "some.ip.address",
        "some_local_key",
        "3.3",
        "cid1",
        patched_hass,
    )
    child.set_online(False)
    parent_mock = mocker.MagicMock()
    child._api.parent = parent_mock
    child._poll_queue.get = mocker.AsyncMock(
        side_effect=[asyncio.TimeoutError, {"1": True}]
    )

    child._running = True
    child_loop = child.async_receive()
    result = await child_loop.__anext__()

    parent_mock.subdev_query.assert_called_once_with(nowait=True)
    mock_api().status.assert_not_called()
    assert child._online is True
    assert result == {"1": True}


def test_should_poll(subject):
    subject._cached_state = {"1": "sample", "updated_at": time()}
    subject._poll_only = False
    subject._temporary_poll = False

    # Test temporary poll via pause/resume
    assert not subject.should_poll
    subject.pause()
    assert subject.should_poll
    subject.resume()
    assert not subject.should_poll

    # Test configured polling
    subject._poll_only = True
    assert subject.should_poll
    subject._poll_only = False

    # Test initial polling
    subject._cached_state = {}
    assert subject.should_poll


@pytest.mark.asyncio
async def test_refresh_error_reports_device_error_code(subject, mock_api, caplog):
    """The error code and message returned by the device are logged."""
    subject._api_protocol_working = False
    subject._protocol_configured = "3.3"
    mock_api().status.return_value = {
        "Error": "Check device key or version",
        "Err": "914",
        "Payload": None,
    }

    with caplog.at_level(logging.ERROR):
        await subject.async_refresh()

    assert "914" in caplog.text
    assert "Check device key or version" in caplog.text
    # 914 is ambiguous, so the possible causes are spelled out
    assert "power cycled" in caplog.text


@pytest.mark.asyncio
async def test_refresh_error_without_error_code_is_unchanged(subject, mock_api, caplog):
    """A failure that is not a device error logs the bare message."""
    subject._api_protocol_working = False
    subject._protocol_configured = "3.3"
    mock_api().status.side_effect = Exception("connection refused")

    with caplog.at_level(logging.ERROR):
        await subject.async_refresh()

    assert "Failed to refresh device state for Some name." in caplog.text
    assert "Device reported error" not in caplog.text


@pytest.mark.asyncio
async def test_refresh_error_914_stays_quiet_when_rotating_protocols(
    subject, mock_api, caplog
):
    """914 is expected while auto-detecting, so it must not log at error."""
    subject._api_protocol_working = False
    subject._protocol_configured = "auto"
    mock_api().status.return_value = {
        "Error": "Check device key or version",
        "Err": "914",
        "Payload": None,
    }

    with caplog.at_level(logging.ERROR):
        await subject.async_refresh()

    assert caplog.text == ""
