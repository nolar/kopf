import asyncio
from itertools import chain, repeat
from unittest import mock

import aiohttp
import pytest

from kopf._cogs.aiokits import aiotoggles
from kopf._cogs.clients import watching
from kopf._cogs.clients.errors import APIForbiddenError, APIServerError, \
                                      APITooManyRequestsError, APIUnauthorizedError
from kopf._core.engines.peering import keepalive


class StopInfiniteCycleException(Exception):
    pass


@pytest.fixture()
def keepalive_failed():
    return aiotoggles.Toggle(False)


async def test_background_task_runs(
        mocker, settings, assert_logs, namespaced_peering_resource, keepalive_failed):
    touch_mock = mocker.patch('kopf._core.engines.peering.touch')

    sleep_mock = mocker.patch('asyncio.sleep')
    # restore the default behavior after exhausting test values.
    # pytest-aiohttp calls asyncio.sleep during teardown, before the mock is removed.
    sleep_mock.side_effect = chain([None, None, StopInfiniteCycleException], repeat(mock.DEFAULT))

    randint_mock = mocker.patch('random.randint')
    randint_mock.side_effect = [50, 55, 60]

    settings.peering.lifetime = 33
    with pytest.raises(StopInfiniteCycleException):
        await keepalive(settings=settings, identity='id',
                        resource=namespaced_peering_resource, namespace='namespace',
                        keepalive_failed=keepalive_failed)

    assert randint_mock.call_count == 3  # only to be sure that we test the right thing
    assert sleep_mock.call_count == 3
    assert sleep_mock.call_args_list[0].args[0] == 33 * 50 / 100
    assert sleep_mock.call_args_list[1].args[0] == 33 * 55 / 100
    assert sleep_mock.call_args_list[2].args[0] == 33 * 60 / 100

    assert touch_mock.call_count == 4  # 3 updates + 1 clean-up
    assert_logs(prohibited=["patching"])


async def test_cancellation_does_not_pause_while_removing_the_record(
        mocker, settings, namespaced_peering_resource):
    # The toggle is in the operator-wide pause set. Stopping one keep-alive (a removed namespace,
    # the operator's exit) must not pause the whole operator, its watchers, and its daemons.
    keepalive_failed = aiotoggles.Toggle(False)
    renewed = asyncio.Event()
    cleanup_started = asyncio.Event()

    async def touch(*, lifetime=None, **kwargs):
        if lifetime == 0:
            assert keepalive_failed.is_off()
            cleanup_started.set()
        else:
            renewed.set()

    mocker.patch('kopf._core.engines.peering.touch', side_effect=touch)
    settings.peering.lifetime = 60
    task = asyncio.create_task(keepalive(
        settings=settings,
        identity='id',
        resource=namespaced_peering_resource,
        namespace='namespace',
        keepalive_failed=keepalive_failed,
    ))
    await renewed.wait()

    task.cancel()
    await asyncio.wait([task])

    assert task.cancelled()
    assert cleanup_started.is_set()
    assert keepalive_failed.is_off()


@pytest.mark.parametrize('exc', [
    aiohttp.ClientConnectionError(),
    aiohttp.ClientPayloadError(),
    TimeoutError(),
    APIServerError("Unavailable.", status=503, headers={}),
    APITooManyRequestsError("Too many requests.", status=429, headers={}),
])
async def test_temporary_errors_are_retried_after_backoff(
        mocker, settings, assert_logs, peering_resource, peering_namespace,
        keepalive_failed, exc):
    touch_mock = mocker.patch('kopf._core.engines.peering.touch')
    touch_mock.side_effect = [exc, None, None]  # a failure, a success, the final clean-up

    sleep_mock = mocker.patch('asyncio.sleep')
    sleep_mock.side_effect = chain([None, StopInfiniteCycleException], repeat(mock.DEFAULT))

    randint_mock = mocker.patch('random.randint')
    randint_mock.side_effect = [50]

    settings.peering.lifetime = 33
    settings.watching.reconnect_backoff = 30  # watch settings do not control peering retries
    with pytest.raises(StopInfiniteCycleException):
        await keepalive(settings=settings, identity='id',
                        resource=peering_resource, namespace=peering_namespace,
                        keepalive_failed=keepalive_failed)

    assert touch_mock.call_count == 3
    assert sleep_mock.call_count == 2
    assert sleep_mock.call_args_list[0].args[0] == 1  # #1365's first retry, then growing
    assert sleep_mock.call_args_list[1].args[0] == 33 * 50 / 100
    assert keepalive_failed.is_off()  # the record is still safely alive
    where = "in 'ns'" if peering_namespace else "cluster-wide"
    assert_logs([f"Keep-alive {where} failed; retrying in 1.0s"], prohibited=["pausing"])


async def test_temporary_error_does_not_pause_before_the_safety_deadline(
        mocker, settings, namespaced_peering_resource, keepalive_failed):
    exc = APIServerError("Unavailable.", status=503, headers={})
    attempts = 0

    async def touch(**kwargs):
        nonlocal attempts
        attempts += 1
        if attempts == 2:
            raise exc
        if attempts == 3:
            assert keepalive_failed.is_off()

    mocker.patch('kopf._core.engines.peering.touch', side_effect=touch)
    sleep_mock = mocker.patch('asyncio.sleep')
    sleep_mock.side_effect = chain(
        [None, None, StopInfiniteCycleException],
        repeat(mock.DEFAULT),
    )
    mocker.patch('random.randint', return_value=50)

    settings.peering.lifetime = 33
    settings.watching.reconnect_backoff = 0.5
    with pytest.raises(StopInfiniteCycleException):
        await keepalive(settings=settings, identity='id',
                        resource=namespaced_peering_resource, namespace='namespace',
                        keepalive_failed=keepalive_failed)

    assert keepalive_failed.is_off()


async def test_slow_success_renews_relative_to_the_record_timestamp(
        mocker, settings, namespaced_peering_resource, keepalive_failed, looptime):
    attempts: list[float] = []
    renewed = asyncio.Event()

    async def touch(**kwargs):
        if kwargs.get('lifetime') == 0:
            return
        attempts.append(asyncio.get_running_loop().time())
        if len(attempts) == 1:
            await asyncio.sleep(49)
        elif len(attempts) == 2:
            renewed.set()

    mocker.patch('kopf._core.engines.peering.touch', side_effect=touch)
    mocker.patch('random.randint', return_value=50)

    settings.peering.lifetime = 60
    task = asyncio.create_task(keepalive(
        settings=settings, identity='id',
        resource=namespaced_peering_resource, namespace='namespace',
        keepalive_failed=keepalive_failed))
    try:
        await asyncio.wait_for(renewed.wait(), timeout=100)
        assert attempts[:2] == [0, 49]
        assert attempts[1] < settings.peering.lifetime
        assert looptime == 49
    finally:
        task.cancel()
        await asyncio.wait([task])


async def test_slow_success_does_not_leave_the_operator_active_past_the_safety_deadline(
        mocker, settings, namespaced_peering_resource, keepalive_failed, looptime):
    exc = APIServerError("Unavailable.", status=503, headers={})
    attempts = 0

    async def touch(**kwargs):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            await asyncio.sleep(40)  # the record's timestamp is 0; it expires at 60
            return
        raise exc

    mocker.patch('kopf._core.engines.peering.touch', side_effect=touch)
    mocker.patch('random.randint', return_value=50)

    settings.peering.lifetime = 60
    settings.watching.reconnect_backoff = 5
    task = asyncio.create_task(keepalive(
        settings=settings, identity='id',
        resource=namespaced_peering_resource, namespace='namespace',
        keepalive_failed=keepalive_failed))
    try:
        await asyncio.wait_for(keepalive_failed.wait_for(True), timeout=100)
        assert looptime == 50  # 10-second safety margin before the record expires at 60
        assert attempts >= 2
    finally:
        task.cancel()
        await asyncio.wait([task])


async def test_retry_sleep_pauses_at_the_safety_deadline(
        mocker, settings, namespaced_peering_resource, keepalive_failed, looptime):
    exc = APIServerError("Unavailable.", status=503, headers={})
    attempts: list[float] = []

    async def touch(**kwargs):
        attempts.append(asyncio.get_running_loop().time())
        if len(attempts) == 1:
            return  # record written at 0; safety deadline at 50
        raise exc

    mocker.patch('kopf._core.engines.peering.touch', side_effect=touch)
    mocker.patch('random.randint', return_value=50)

    settings.peering.lifetime = 60
    settings.watching.reconnect_backoff = 30
    task = asyncio.create_task(keepalive(
        settings=settings, identity='id',
        resource=namespaced_peering_resource, namespace='namespace',
        keepalive_failed=keepalive_failed))
    try:
        await asyncio.wait_for(keepalive_failed.wait_for(True), timeout=100)
        # The renewal fails at 30. The retry sleep pauses at 50 and finishes while paused.
        assert looptime == 50
        assert attempts == [0, 30, 31, 33, 37, 45]
    finally:
        task.cancel()
        await asyncio.wait([task])


async def test_retry_after_sleep_pauses_at_the_deadline_but_finishes_before_retry(
        mocker, settings, namespaced_peering_resource, keepalive_failed, looptime):
    exc = APITooManyRequestsError(
        "Too many requests.", status=429, headers={'Retry-After': '30'})
    attempts: list[float] = []
    retried = asyncio.Event()

    async def touch(**kwargs):
        attempts.append(asyncio.get_running_loop().time())
        if len(attempts) == 1:
            return
        if len(attempts) == 2:
            raise exc
        assert keepalive_failed.is_on()
        retried.set()

    mocker.patch('kopf._core.engines.peering.touch', side_effect=touch)
    mocker.patch('random.randint', return_value=50)

    settings.peering.lifetime = 60
    settings.watching.reconnect_backoff = 5
    settings.networking.enforce_retry_after = True
    task = asyncio.create_task(keepalive(
        settings=settings, identity='id',
        resource=namespaced_peering_resource, namespace='namespace',
        keepalive_failed=keepalive_failed))
    try:
        await asyncio.wait_for(retried.wait(), timeout=100)
        await asyncio.sleep(0)
        assert looptime == 60
        assert attempts == [0, 30, 60]
        assert keepalive_failed.is_off()
    finally:
        task.cancel()
        await asyncio.wait([task])


async def test_keepalive_keeps_retrying_in_place_past_the_record_expiry(
        mocker, settings, namespaced_peering_resource, keepalive_failed, looptime):
    exc = APIServerError("Unavailable.", status=503, headers={})
    attempts = 0
    recovered = asyncio.Event()

    async def touch(**kwargs):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return  # initial record written at 0s (expires at 10s)
        if attempts <= 5:
            raise exc  # renewals fail past the 10s expiry while staying paused
        if attempts == 6:
            assert keepalive_failed.is_on()
            recovered.set()

    mocker.patch('kopf._core.engines.peering.touch', side_effect=touch)
    mocker.patch('random.randint', return_value=50)

    settings.peering.lifetime = 10
    settings.watching.reconnect_backoff = 2
    task = asyncio.create_task(keepalive(
        settings=settings, identity='id',
        resource=namespaced_peering_resource, namespace='namespace',
        keepalive_failed=keepalive_failed))
    try:
        await asyncio.wait_for(recovered.wait(), timeout=100)
        await asyncio.sleep(0)
        assert not task.done()
        assert looptime > 10  # well past the initial record expiry
        assert keepalive_failed.is_off()
    finally:
        task.cancel()
        await asyncio.wait([task])


async def test_hanging_keepalive_pauses_before_the_last_record_expires_and_recovers(
        mocker, settings, assert_logs, namespaced_peering_resource, keepalive_failed, looptime):
    attempts = 0
    paused_at: float | None = None
    recovered = asyncio.Event()

    async def touch(**kwargs):
        nonlocal attempts, paused_at
        attempts += 1
        if attempts == 2:
            try:
                await asyncio.Event().wait()  # e.g. the internal retries of the API request
            except asyncio.CancelledError:
                paused_at = asyncio.get_running_loop().time()
                raise
        if attempts == 3:
            assert keepalive_failed.is_on()
            recovered.set()

    mocker.patch('kopf._core.engines.peering.touch', side_effect=touch)
    mocker.patch('random.randint', return_value=50)

    settings.peering.lifetime = 60
    settings.watching.reconnect_backoff = 5
    task = asyncio.create_task(keepalive(
        settings=settings, identity='id',
        resource=namespaced_peering_resource, namespace='namespace',
        keepalive_failed=keepalive_failed))
    try:
        await asyncio.wait_for(recovered.wait(), timeout=100)
        await asyncio.sleep(0)
        assert paused_at == 60 - 10  # the last record expires at 60s; the safety margin is 10s
        assert looptime == 50 + 1  # retried after the first growing backoff
        assert not task.done()
        assert keepalive_failed.is_off()
        assert_logs(["failed at its safety deadline; pausing the operator"],
                    prohibited=["pausing in"])
    finally:
        task.cancel()
        await asyncio.wait([task])


async def test_late_renewal_pauses_and_renews_immediately(
        mocker, settings, assert_logs, namespaced_peering_resource, keepalive_failed, looptime):
    # E.g. a suspended process wakes up after the safety deadline of its last record.
    attempts: list[float] = []
    renewed = asyncio.Event()

    async def touch(**kwargs):
        if kwargs.get('lifetime') == 0:
            return
        attempts.append(asyncio.get_running_loop().time())
        if len(attempts) == 2:
            assert keepalive_failed.is_on()
            renewed.set()

    mocker.patch('kopf._core.engines.peering.touch', side_effect=touch)
    mocker.patch('random.randint', return_value=95)

    settings.peering.lifetime = 60
    task = asyncio.create_task(keepalive(
        settings=settings, identity='id',
        resource=namespaced_peering_resource, namespace='namespace',
        keepalive_failed=keepalive_failed))
    try:
        await asyncio.wait_for(renewed.wait(), timeout=100)
        await asyncio.sleep(0)
        assert attempts == [0, 57]  # the safety deadline was at 50; no backoff before renewing
        assert keepalive_failed.is_off()
        assert_logs(["reached its safety deadline; pausing the operator"],
                    prohibited=["failed"])
    finally:
        task.cancel()
        await asyncio.wait([task])


async def test_hanging_first_keepalive_pauses_before_the_record_would_expire_and_recovers(
        mocker, settings, namespaced_peering_resource, keepalive_failed, looptime):
    attempts = 0
    paused_at: float | None = None
    recovered = asyncio.Event()

    async def touch(**kwargs):
        nonlocal attempts, paused_at
        attempts += 1
        if attempts == 1:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                paused_at = asyncio.get_running_loop().time()
                raise
        if attempts == 2:
            assert keepalive_failed.is_on()
            recovered.set()

    mocker.patch('kopf._core.engines.peering.touch', side_effect=touch)

    settings.peering.lifetime = 60
    settings.watching.reconnect_backoff = 5
    task = asyncio.create_task(keepalive(
        settings=settings, identity='id',
        resource=namespaced_peering_resource, namespace='namespace',
        keepalive_failed=keepalive_failed))
    try:
        await asyncio.wait_for(recovered.wait(), timeout=100)
        await asyncio.sleep(0)
        assert paused_at == 60 - 10
        assert looptime == 50 + 1
        assert not task.done()
        assert keepalive_failed.is_off()
    finally:
        task.cancel()
        await asyncio.wait([task])


async def test_slow_success_is_not_cut_short_while_paused(
        mocker, settings, namespaced_peering_resource, keepalive_failed, looptime):
    attempts = 0
    cancellations: list[float] = []
    recovered = asyncio.Event()

    async def touch(**kwargs):
        nonlocal attempts
        attempts += 1
        if attempts == 2:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancellations.append(asyncio.get_running_loop().time())
                raise
        if attempts == 3:
            assert keepalive_failed.is_on()
            await asyncio.sleep(180)  # longer than the active safety window
            recovered.set()

    mocker.patch('kopf._core.engines.peering.touch', side_effect=touch)
    mocker.patch('random.randint', return_value=50)

    settings.peering.lifetime = 60
    settings.watching.reconnect_backoff = 5
    task = asyncio.create_task(keepalive(
        settings=settings, identity='id',
        resource=namespaced_peering_resource, namespace='namespace',
        keepalive_failed=keepalive_failed))
    try:
        await asyncio.wait_for(recovered.wait(), timeout=300)
        await asyncio.sleep(0)
        assert cancellations == [50]  # only the active attempt is cut at the safety deadline
        assert looptime == 50 + 1 + 180
        assert keepalive_failed.is_off()
        assert not task.done()
    finally:
        task.cancel()
        await asyncio.wait([task])


async def test_lifetime_changed_at_runtime_applies_from_the_next_renewal(
        mocker, settings, namespaced_peering_resource, keepalive_failed, looptime):
    attempts = 0
    paused_at: float | None = None
    recovered = asyncio.Event()

    async def touch(**kwargs):
        nonlocal attempts, paused_at
        attempts += 1
        if attempts == 1:
            settings.peering.lifetime = 10  # e.g. changed by the operator's own code
        if attempts == 3:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                paused_at = asyncio.get_running_loop().time()
                raise
        if attempts == 4:
            recovered.set()

    mocker.patch('kopf._core.engines.peering.touch', side_effect=touch)
    mocker.patch('random.randint', return_value=50)

    settings.peering.lifetime = 60
    settings.watching.reconnect_backoff = 1
    task = asyncio.create_task(keepalive(
        settings=settings, identity='id',
        resource=namespaced_peering_resource, namespace='namespace',
        keepalive_failed=keepalive_failed))
    try:
        await asyncio.wait_for(recovered.wait(), timeout=100)
        # 0s: a 60s record; renewal at 30s writes a 10s record (valid till 40s), renewal at 35s hangs.
        assert paused_at == 40 - 10 * 0.2
        assert attempts == 4
    finally:
        task.cancel()
        await asyncio.wait([task])


async def test_lifetime_change_during_outage_keeps_the_last_records_safety_margin(
        mocker, settings, namespaced_peering_resource, keepalive_failed, looptime):
    attempts = 0
    paused_at: float | None = None
    recovered = asyncio.Event()

    async def touch(**kwargs):
        nonlocal attempts, paused_at
        attempts += 1
        if attempts == 1:
            settings.peering.lifetime = 10  # the written record still has the original 60 seconds
            return
        if attempts == 2:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                paused_at = asyncio.get_running_loop().time()
                raise
        if attempts == 3:
            recovered.set()

    mocker.patch('kopf._core.engines.peering.touch', side_effect=touch)
    mocker.patch('random.randint', return_value=50)

    settings.peering.lifetime = 60
    settings.watching.reconnect_backoff = 1
    task = asyncio.create_task(keepalive(
        settings=settings, identity='id',
        resource=namespaced_peering_resource, namespace='namespace',
        keepalive_failed=keepalive_failed))
    try:
        await asyncio.wait_for(recovered.wait(), timeout=100)
        assert paused_at == 50  # the 60-second record's own 10-second safety margin
    finally:
        task.cancel()
        await asyncio.wait([task])


@pytest.mark.parametrize('stream', [
    pytest.param((
        {'type': 'BOOKMARK', 'object': {'metadata': {'resourceVersion': '100'}}},
        lambda: asyncio.sleep(999),
    ), id='streaming'),
    pytest.param((lambda: asyncio.sleep(999),), id='waiting-for-headers'),
])
async def test_keepalive_failure_pauses_and_resumes_the_watch_streams(
        kmock, mocker, settings, resource, namespace, namespaced_peering_resource, looptime,
        stream):
    operator_paused = aiotoggles.ToggleSet(any)
    keepalive_failed = await operator_paused.make_toggle(False, name="keep-alive failed")
    attempts = 0
    loop = asyncio.get_running_loop()

    async def touch(**kwargs):
        nonlocal attempts
        attempts += 1
        if attempts > 1 and loop.time() < 60:
            raise APIServerError("Unavailable.", status=503, headers={})

    mocker.patch('kopf._core.engines.peering.touch', side_effect=touch)
    mocker.patch('random.randint', return_value=50)
    settings.peering.lifetime = 60
    settings.watching.reconnect_backoff = 5
    kmock['list', resource, kmock.namespace(namespace)] << {
        'metadata': {'resourceVersion': '100'},
        'items': [],
    }
    kmock['watch', resource, kmock.namespace(namespace)] << stream

    async def consume() -> None:
        async for _ in watching.infinite_watch(settings=settings, resource=resource,
                                               namespace=namespace,
                                               operator_paused=operator_paused):
            pass

    keepalive_task = asyncio.create_task(keepalive(
        settings=settings, identity='id',
        resource=namespaced_peering_resource, namespace='namespace',
        keepalive_failed=keepalive_failed))
    watcher_task = asyncio.create_task(consume())
    try:
        await asyncio.sleep(49)
        assert operator_paused.is_off()
        assert len(kmock['watch', resource]) == 1

        await asyncio.sleep(2)  # 51s: the 50s safety deadline has passed.
        assert operator_paused.is_on()
        assert len(kmock['watch', resource]) == 1  # the stream is closed, not reopened

        await asyncio.wait_for(keepalive_failed.wait_for(False), timeout=100)
        await asyncio.sleep(0.1)  # let the resumed watcher reopen its request
        assert operator_paused.is_off()
        assert len(kmock['watch', resource]) == 2  # streaming again
    finally:
        keepalive_task.cancel()
        watcher_task.cancel()
        await asyncio.wait([keepalive_task, watcher_task])


@pytest.mark.parametrize('percentage', [50, 60])
@pytest.mark.parametrize('lifetime', [1, 1.5, 2, 3, 10, 60])
async def test_short_lifetimes_renew_before_the_pause_deadline(
        mocker, settings, namespaced_peering_resource, keepalive_failed, looptime,
        lifetime, percentage):
    turn_mock = mocker.spy(keepalive_failed, 'turn_to')

    async def touch(**kwargs):
        await asyncio.sleep(0.01)  # a real request takes time

    touch_mock = mocker.patch('kopf._core.engines.peering.touch', side_effect=touch)
    mocker.patch('random.randint', return_value=percentage)

    settings.peering.lifetime = lifetime
    task = asyncio.create_task(keepalive(
        settings=settings, identity='id',
        resource=namespaced_peering_resource, namespace='namespace',
        keepalive_failed=keepalive_failed))
    await asyncio.sleep(lifetime * 10)

    assert not task.done()  # it has not escalated on a healthy cluster
    assert keepalive_failed.is_off()
    assert not [call for call in turn_mock.call_args_list if call.args == (True,)]
    assert touch_mock.call_count >= 10
    task.cancel()
    await asyncio.wait([task])


async def test_fractional_lifetime_uses_the_lifetime_of_the_record(
        mocker, settings, namespaced_peering_resource, keepalive_failed, looptime):
    attempts = 0
    paused_at: float | None = None
    recovered = asyncio.Event()

    async def touch(**kwargs):
        nonlocal attempts, paused_at
        attempts += 1
        if attempts == 2:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                paused_at = asyncio.get_running_loop().time()
                raise
        if attempts == 3:
            recovered.set()

    mocker.patch('kopf._core.engines.peering.touch', side_effect=touch)
    mocker.patch('random.randint', return_value=60)

    settings.peering.lifetime = 2.9  # stored in the record as 2 seconds
    settings.watching.reconnect_backoff = 0.5
    task = asyncio.create_task(keepalive(
        settings=settings, identity='id',
        resource=namespaced_peering_resource, namespace='namespace',
        keepalive_failed=keepalive_failed))
    try:
        await asyncio.wait_for(recovered.wait(), timeout=100)
        assert paused_at == pytest.approx(2 - 2 * 0.2)  # the record expiry minus the safety margin
    finally:
        task.cancel()
        await asyncio.wait([task])


@pytest.mark.parametrize('lifetime', [0, 0.5, -1])
async def test_subsecond_lifetime_remains_supported(
        mocker, settings, namespaced_peering_resource, keepalive_failed, lifetime):
    touch_mock = mocker.patch('kopf._core.engines.peering.touch')
    sleep_mock = mocker.patch('asyncio.sleep')
    sleep_mock.side_effect = chain([StopInfiniteCycleException], repeat(mock.DEFAULT))

    settings.peering.lifetime = lifetime
    with pytest.raises(StopInfiniteCycleException):
        await keepalive(settings=settings, identity='id',
                        resource=namespaced_peering_resource, namespace='namespace',
                        keepalive_failed=keepalive_failed)

    assert touch_mock.call_count == 2  # the regular update and the final cleanup
    assert sleep_mock.call_args_list[0].args[0] == 1


async def test_error_backoff_grows_up_to_the_limit(
        mocker, settings, namespaced_peering_resource, keepalive_failed):
    exc = APIServerError("Unavailable.", status=503, headers={})
    touch_mock = mocker.patch('kopf._core.engines.peering.touch')
    touch_mock.side_effect = [exc] * 7 + [StopInfiniteCycleException, None]
    sleep_mock = mocker.patch('asyncio.sleep')

    settings.watching.reconnect_backoff = 1
    with pytest.raises(StopInfiniteCycleException):
        await keepalive(settings=settings, identity='id',
                        resource=namespaced_peering_resource, namespace='namespace',
                        keepalive_failed=keepalive_failed)

    assert [call.args[0] for call in sleep_mock.call_args_list] == [1, 2, 4, 8, 10, 10, 10]


async def test_error_backoff_is_independent_of_the_watch_reconnect_backoff(
        mocker, settings, namespaced_peering_resource, keepalive_failed):
    exc = APIServerError("Unavailable.", status=503, headers={})
    touch_mock = mocker.patch('kopf._core.engines.peering.touch')
    touch_mock.side_effect = [exc] * 3 + [StopInfiniteCycleException, None]
    sleep_mock = mocker.patch('asyncio.sleep')

    settings.watching.reconnect_backoff = 30
    with pytest.raises(StopInfiniteCycleException):
        await keepalive(settings=settings, identity='id',
                        resource=namespaced_peering_resource, namespace='namespace',
                        keepalive_failed=keepalive_failed)

    assert [call.args[0] for call in sleep_mock.call_args_list] == [1, 2, 4]


async def test_error_backoff_resets_after_a_success(
        mocker, settings, namespaced_peering_resource, keepalive_failed):
    exc = APIServerError("Unavailable.", status=503, headers={})
    touch_mock = mocker.patch('kopf._core.engines.peering.touch')
    touch_mock.side_effect = [exc, exc, None, exc, exc, StopInfiniteCycleException, None]
    sleep_mock = mocker.patch('asyncio.sleep')
    mocker.patch('random.randint', return_value=50)

    settings.peering.lifetime = 33
    settings.watching.reconnect_backoff = 1
    with pytest.raises(StopInfiniteCycleException):
        await keepalive(settings=settings, identity='id',
                        resource=namespaced_peering_resource, namespace='namespace',
                        keepalive_failed=keepalive_failed)

    assert [call.args[0] for call in sleep_mock.call_args_list] == [1, 2, 16.5, 1, 2]


@pytest.mark.parametrize('enforce, retry_after, max_retry_after, expected', [
    pytest.param(False, 0, 300, 1, id='shorter-ignored'),
    pytest.param(True, 2, 300, 2, id='shorter-enforced'),
    pytest.param(False, 7, 300, 7, id='longer'),
    pytest.param(True, 7, 300, 7, id='longer-enforced'),
    pytest.param(False, 30, 300, 30, id='above-the-growth-limit'),
    pytest.param(True, 0, 300, 0.1, id='zero-enforced-minimum'),
    pytest.param(False, 999999, 300, 300, id='huge-default-limit'),
    pytest.param(True, 999999, 60, 60, id='lower-configured-limit'),
    pytest.param(True, 999999, None, 999999, id='no-limit'),
])
async def test_retry_after_is_respected(
        mocker, settings, namespaced_peering_resource, keepalive_failed,
        enforce, retry_after, max_retry_after, expected):
    exc = APITooManyRequestsError(
        "Too many requests.", status=429, headers={'Retry-After': str(retry_after)})
    touch_mock = mocker.patch('kopf._core.engines.peering.touch')
    touch_mock.side_effect = [exc, StopInfiniteCycleException, None]
    sleep_mock = mocker.patch('asyncio.sleep')

    settings.peering.lifetime = 1000
    settings.watching.reconnect_backoff = 5
    settings.networking.enforce_retry_after = enforce
    settings.networking.max_retry_after = max_retry_after
    with pytest.raises(StopInfiniteCycleException):
        await keepalive(settings=settings, identity='id',
                        resource=namespaced_peering_resource, namespace='namespace',
                        keepalive_failed=keepalive_failed)

    assert sum(call.args[0] for call in sleep_mock.call_args_list) == pytest.approx(expected)


# Authentication and authorization errors are not retried in place: the operator must fail,
# so that it is restarted as a whole with fresh credentials & permissions.
@pytest.mark.parametrize('exc', [
    APIUnauthorizedError("Unauthorized.", status=401, headers={}),
    APIForbiddenError("Forbidden.", status=403, headers={}),
    RuntimeError("Unexpected."),
])
async def test_other_errors_escalate(
        mocker, settings, namespaced_peering_resource, keepalive_failed, exc):
    touch_mock = mocker.patch('kopf._core.engines.peering.touch')
    touch_mock.side_effect = [exc, None]  # a failure, the final clean-up
    sleep_mock = mocker.patch('asyncio.sleep')

    with pytest.raises(type(exc)):
        await keepalive(settings=settings, identity='id',
                        resource=namespaced_peering_resource, namespace='namespace',
                        keepalive_failed=keepalive_failed)

    assert touch_mock.call_count == 2
    assert sleep_mock.call_count == 0
