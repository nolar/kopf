from itertools import chain, repeat
from unittest import mock

import aiohttp
import pytest

from kopf._cogs.aiokits.aiotoggles import Toggle
from kopf._cogs.clients.errors import APIForbiddenError, APIServerError, \
                                      APITooManyRequestsError, APIUnauthorizedError
from kopf._core.engines.peering import keepalive

TEMPORARY_ERRORS = [
    aiohttp.ClientConnectionError(),
    aiohttp.ClientPayloadError(),
    TimeoutError(),
    APIServerError("Unavailable.", status=503, headers={}),
    APITooManyRequestsError("Too many requests.", status=429, headers={}),
]
FATAL_ERRORS = [
    APIUnauthorizedError("Unauthorized.", status=401, headers={}),
    APIForbiddenError("Forbidden.", status=403, headers={}),
    RuntimeError("Unexpected."),
]


class StopInfiniteCycleException(Exception):
    pass


async def test_background_task_runs(mocker, settings, assert_logs, namespaced_peering_resource):
    touch_mock = mocker.patch('kopf._core.engines.peering.touch')

    sleep_mock = mocker.patch('asyncio.sleep')
    # restore the default behavior after exhausting test values.
    # pytest-aiohttp calls asyncio.sleep during teardown, before the mock is removed.
    sleep_mock.side_effect = chain([None, None, StopInfiniteCycleException], repeat(mock.DEFAULT))

    randint_mock = mocker.patch('random.randint')
    randint_mock.side_effect = [7, 5, 9]

    settings.peering.lifetime = 33
    with pytest.raises(StopInfiniteCycleException):
        await keepalive(settings=settings, identity='id',
                        resource=namespaced_peering_resource, namespace='namespace',
                        record_expired=Toggle())

    assert randint_mock.call_count == 3  # only to be sure that we test the right thing
    assert sleep_mock.call_count == 3
    assert sleep_mock.call_args_list[0].args[0] == 33 - 7
    assert sleep_mock.call_args_list[1].args[0] == 33 - 5
    assert sleep_mock.call_args_list[2].args[0] == 33 - 9

    assert touch_mock.call_count == 4  # 3 updates + 1 clean-up
    assert_logs(prohibited=["patching"])


@pytest.mark.parametrize('exc', TEMPORARY_ERRORS)
async def test_temporary_errors_in_touching_are_retried_soon(
        mocker, settings, assert_logs, namespaced_peering_resource, exc):
    touch_mock = mocker.patch('kopf._core.engines.peering.touch')
    touch_mock.side_effect = [exc, exc, None, None]  # 2 failures, 1 update, 1 clean-up

    sleep_mock = mocker.patch('asyncio.sleep')
    sleep_mock.side_effect = chain([None, None, StopInfiniteCycleException], repeat(mock.DEFAULT))

    randint_mock = mocker.patch('random.randint')
    randint_mock.side_effect = [7]

    settings.peering.lifetime = 33
    with pytest.raises(StopInfiniteCycleException):
        await keepalive(settings=settings, identity='id',
                        resource=namespaced_peering_resource, namespace='namespace',
                        record_expired=Toggle())

    assert [call.args[0] for call in sleep_mock.call_args_list[:3]] == [1, 1, 33 - 7]
    assert touch_mock.call_count == 4
    assert_logs([
        "Keeping the peering alive in 'namespace' failed; will retry in 1 second",
        "Keeping the peering alive in 'namespace' failed; will retry in 1 second",
    ])


@pytest.mark.parametrize('exc', FATAL_ERRORS)
async def test_other_errors_in_touching_escalate(
        mocker, settings, namespaced_peering_resource, exc):
    touch_mock = mocker.patch('kopf._core.engines.peering.touch')
    touch_mock.side_effect = [exc, None]  # 1 failure, 1 clean-up
    sleep_mock = mocker.patch('asyncio.sleep')

    with pytest.raises(type(exc)):
        await keepalive(settings=settings, identity='id',
                        resource=namespaced_peering_resource, namespace='namespace',
                        record_expired=Toggle())

    assert not sleep_mock.called
    assert touch_mock.call_count == 2
