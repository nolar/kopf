"""
These tests cover the effects produced by varying states of the state tracker.
In particular focusing on, but not limited to:
- log messages or their absence,
- specific predictable sleeps before & after the request,
- the time of starting and ending the requests.

These tests assume that the state tracker's logic is correct and do NOT test it.
The logic and timing math are tested in the nearby ``test_retries_tracker.py``.

These tests also do NOT cover the aspects of requests that are unrelated
to retries and backoffs. These aspects are tested elsewhere.

There are no mocks here: all requests go to the mock server (KMock), where they
succeed or fail in a realistic way: by HTTP statuses, timeouts, disconnects.
The time of the requests is recorded server-side. Since the server and the client
share the same event loop with the fake time (looptime), the server-side times
are exactly the times when the API client sends the requests & gets the responses.

All requests are POSTs, not GETs: aiohttp transparently retries idempotent requests
once on server disconnects, so the same attempt would hit the server twice.
The method does not matter for the retries & backoffs otherwise.
"""
import asyncio
from collections.abc import Callable
from typing import Any

import aiohttp
import kmock
import pytest

from kopf._cogs.clients.api import Retries, request
from kopf._cogs.clients.errors import APIClientError, APIConflictError, APIError, \
                                      APIForbiddenError, APINotFoundError, \
                                      APIServerError, APITooManyRequestsError

pytestmark = pytest.mark.usefixtures('fake_vault')


# TODO: move this to the global conftest? it is reusable later for peering touch(), too.
def timed(
        calls_at: list[float],
        exits_at: list[float],
        effect: Callable[[kmock.Request], Any] | None = None,
        *,
        delay: float = 0,
) -> Callable[[kmock.Request], Any]:
    """
    Make a KMock payload that records the times of the requests and responses.

    The optional effect renders the response content (or does anything else).
    The HTTP status and headers are declared by the reaction as usual, e.g.:
    ``kmock['/url'] << 500 << timed(calls_at, exits_at, delay=7)``.

    The requests which are still being served (e.g. timed out on the client side
    while the server is sleeping) have their call time, but no exit time yet.
    """
    async def payload(req: kmock.Request) -> Any:
        loop = asyncio.get_running_loop()
        calls_at.append(loop.time())
        try:
            await asyncio.sleep(delay)
            return None if effect is None else effect(req)
        finally:
            exits_at.append(loop.time())
    return payload


def disconnect(req: kmock.Request) -> bytes:
    """Break the connection server-side, so that the client gets a connection error."""
    assert req._raw_request is not None  # for type checkers; it is never None in the real server
    assert req._raw_request.transport is not None  # for type checkers; it is present while serving
    req._raw_request.transport.close()
    return b''


@pytest.fixture()
def calls_at() -> list[float]:
    return []


@pytest.fixture()
def exits_at() -> list[float]:
    return []


# Only a sufficient subset of retryable errors; the full list is checked in the tracker's tests.
@pytest.fixture(params=[
    pytest.param((403, APIForbiddenError), id='forbidden'),
    pytest.param((429, APITooManyRequestsError), id='too-many-requests'),
    pytest.param((500, APIServerError), id='server-error'),
    pytest.param(('disconnect', aiohttp.ServerDisconnectedError), id='disconnect'),
    pytest.param(('timeout', TimeoutError), id='timeout'),
])
def retryable_failure(request, settings, kmock, calls_at, exits_at) -> tuple[type[Exception], float]:
    """
    Make all requests to ``/url`` fail with an error that is retryable by default.

    Return the expected error class and how long every failed attempt takes.
    """
    kind, exc_type = request.param
    if kind == 'timeout':
        settings.networking.request_timeout = 10
        kmock['/url'] << timed(calls_at, exits_at, delay=9999)  # responds way after the test
        return exc_type, 10
    elif kind == 'disconnect':
        kmock['/url'] << timed(calls_at, exits_at, disconnect)
        return exc_type, 0
    else:
        kmock['/url'] << kind << timed(calls_at, exits_at)
        return exc_type, 0


async def test_presleep_applied_when_before_schedule(
        settings, logger, looptime, kmock, calls_at, exits_at, assert_logs):
    retries = Retries([123])
    retries.mark_failure(TimeoutError())  # simulate the 1st failure, schedule the 2nd attempt
    await asyncio.sleep(100)  # fast-forward the time / simulate other activities

    kmock['/url'] << 500 << timed(calls_at, exits_at)  # apriori retryable
    with pytest.raises(APIServerError):
        await request('post', '/url', settings=settings, logger=logger, retries=retries)

    assert looptime == 123
    assert calls_at == [123]  # not at 100
    assert exits_at == [123]
    assert_logs(["Request attempt #2/2 waits the remaining 23.0 seconds from the previous backoff."])


# Our time tolerance is 1e-2, so give it a bit less, but mind the floating point errors uncertainty.
@pytest.mark.parametrize('time', [123-1e-2/2, 123, 200], ids=['slightly-before', 'exactly-at', 'past-schedule'])
async def test_presleep_skipped_when_at_or_beyond_schedule(
        settings, logger, looptime, kmock, calls_at, exits_at, assert_logs, time):
    retries = Retries([123])
    retries.mark_failure(TimeoutError())  # simulate the 1st failure, schedule the 2nd attempt
    await asyncio.sleep(time)  # fast-forward the time / simulate other activities

    kmock['/url'] << 500 << timed(calls_at, exits_at)  # apriori retryable
    with pytest.raises(APIServerError):
        await request('post', '/url', settings=settings, logger=logger, retries=retries)

    assert looptime == time
    assert calls_at == pytest.approx([time])  # called immediately
    assert exits_at == pytest.approx([time])
    assert_logs(prohibited=["waits the remaining"])


async def test_presleep_continues_the_backoff_interrupted_externally(
        settings, logger, looptime, kmock, calls_at, exits_at, assert_logs):
    retries = Retries([123, 456])
    kmock['/url', :1] << 500 << timed(calls_at, exits_at)
    kmock['/url'] << 200 << timed(calls_at, exits_at)

    # Interrupt the 1st backoff halfway, e.g. by the keep-alive deadline.
    with pytest.raises(TimeoutError):  # converted from CancelledError by asyncio.timeout()
        async with asyncio.timeout(100):
            await request('post', '/url', settings=settings, logger=logger, retries=retries)
    assert looptime == 100
    assert calls_at == [0]

    # The next request continues the interrupted backoff before trying.
    await request('post', '/url', settings=settings, logger=logger, retries=retries)
    assert looptime == 123
    assert calls_at == [0, 123]
    assert exits_at == [0, 123]
    assert_logs([
        "Request attempt #1/3 failed; will retry",
        "Request attempt #2/3 waits the remaining 23.0 seconds from the previous backoff.",
        "Request attempt #2/3:",
        "Request attempt #2/3 succeeded:",
    ])


async def test_success_resets_the_state(
        settings, logger, looptime, kmock, calls_at, exits_at, assert_logs):
    retries = Retries([123, 456])
    retries.mark_failure(TimeoutError())  # simulate the 1st failure, schedule the 2nd attempt
    kmock['/url'] << 200 << timed(calls_at, exits_at)

    assert next(retries).attempt == 2
    assert retries.get_presleep() == 123
    await request('post', '/url', settings=settings, logger=logger, retries=retries)
    assert next(retries).attempt == 1
    assert retries.get_presleep() is None

    assert looptime == 123
    assert calls_at == [123]
    assert exits_at == [123]
    assert_logs([
        "Request attempt #2/3 waits",
        "Request attempt #2/3:",
        "Request attempt #2/3 succeeded:",
    ])


# Here, test both the initial backoffs and escalation at depletion; no need for 2+ separate tests.
async def test_failure_backoffs_for_expected_errors_by_default(
        settings, logger, looptime, calls_at, retryable_failure, assert_logs):
    exc_type, duration = retryable_failure
    retries = Retries([123, 456])

    with pytest.raises(exc_type):
        await request('post', '/url', settings=settings, logger=logger, retries=retries)

    assert looptime == duration * 3 + 123 + 456
    assert calls_at == [0, duration + 123, duration * 2 + 123 + 456]
    assert_logs([
        "Request attempt #1/3 failed; will retry",
        "Request attempt #2/3:",
        "Request attempt #2/3 failed; will retry",
        "Request attempt #3/3:",
        "Request attempt #3/3 failed; escalating",
    ])


# NB: 401 Unauthorized converts to LoginError, and this is a different story.
@pytest.mark.parametrize('status, exc_type', [
    pytest.param(400, APIClientError, id='400'),
    pytest.param(404, APINotFoundError, id='404'),
    pytest.param(409, APIConflictError, id='409'),
    pytest.param(999, APIError, id='999'),
])
async def test_failure_escalation_for_nonretryable_errors_by_default(
        settings, logger, looptime, kmock, calls_at, exits_at, assert_logs, status, exc_type):
    retries = Retries([123, 456])
    kmock['/url'] << status << timed(calls_at, exits_at)

    with pytest.raises(exc_type):
        await request('post', '/url', settings=settings, logger=logger, retries=retries)

    # Not marked as failure, no state change.
    assert retries.get_presleep() is None
    assert next(retries).attempt == 1

    # No backoffs or any side effects happened.
    assert looptime == 0
    assert calls_at == [0]
    assert exits_at == [0]
    assert_logs(prohibited=["attempt", "failed"])  # such errors are absolutely not of our business


async def test_failure_escalation_for_external_cancellations(
        settings, logger, looptime, kmock, calls_at, assert_logs):
    retries = Retries([123, 456])
    kmock['/url'] << 200 << timed(calls_at, [], delay=9999)  # responds way after the test

    with pytest.raises(TimeoutError):  # converted from CancelledError by asyncio.timeout()
        async with asyncio.timeout(10):
            await request('post', '/url', settings=settings, logger=logger, retries=retries)

    # Not marked as failure, no state change.
    assert retries.get_presleep() is None
    assert next(retries).attempt == 1

    # No backoffs or any side effects happened.
    assert looptime == 10
    assert calls_at == [0]
    assert_logs(prohibited=["attempt", "failed"])  # such errors are absolutely not of our business


@pytest.mark.parametrize('status, exc_type', [
    pytest.param(404, APINotFoundError, id='404'),
    pytest.param(409, APIConflictError, id='409'),
])
async def test_failure_backoffs_for_retryable_errors_by_override_but_nonretryable_by_default(
        settings, logger, looptime, kmock, calls_at, exits_at, assert_logs, status, exc_type):
    retries = Retries([123, 456], errors=(exc_type,))
    kmock['/url'] << status << timed(calls_at, exits_at)

    with pytest.raises(exc_type):
        await request('post', '/url', settings=settings, logger=logger, retries=retries)

    assert looptime == 123 + 456
    assert calls_at == [0, 123, 123 + 456]
    assert exits_at == [0, 123, 123 + 456]
    assert_logs([
        "Request attempt #1/3 failed; will retry",
        "Request attempt #2/3:",
        "Request attempt #2/3 failed; will retry",
        "Request attempt #3/3:",
        "Request attempt #3/3 failed; escalating",
    ])


async def test_failure_escalation_for_nonretryable_errors_by_override_but_retryable_by_default(
        settings, logger, looptime, calls_at, retryable_failure, assert_logs):
    exc_type, duration = retryable_failure
    retries = Retries([123, 456], errors=(APINotFoundError, APIConflictError))

    with pytest.raises(exc_type):
        await request('post', '/url', settings=settings, logger=logger, retries=retries)

    # Not marked as failure, no state change.
    assert retries.get_presleep() is None
    assert next(retries).attempt == 1

    # No backoffs or any side effects happened.
    assert looptime == duration
    assert calls_at == [0]
    assert_logs(prohibited=["attempt", "failed"])  # such errors are absolutely not of our business


async def test_failure_with_no_retries_escalates_immediately(
        settings, logger, looptime, calls_at, retryable_failure, assert_logs):
    exc_type, duration = retryable_failure
    retries = Retries([])

    with pytest.raises(exc_type):
        await request('post', '/url', settings=settings, logger=logger, retries=retries)

    assert looptime == duration
    assert calls_at == [0]
    assert_logs([
        "Request attempt #1/1 failed; escalating",
    ])


async def test_the_failure_and_recovery_scenario(
        settings, logger, looptime, kmock, calls_at, exits_at, assert_logs):
    retries = Retries([123, 456, 789])
    kmock['/url', :2] << 403 << timed(calls_at, exits_at, delay=7)
    kmock['/url'] << 200 << timed(calls_at, exits_at, delay=7)
    await request('post', '/url', settings=settings, logger=logger, retries=retries)

    assert next(retries).attempt == 1
    assert retries.get_presleep() is None

    assert looptime == 7 + 123 + 7 + 456 + 7
    assert calls_at == [0, 7 + 123, 7 + 123 + 7 + 456]
    assert exits_at == [7, 7 + 123 + 7, 7 + 123 + 7 + 456 + 7]
    assert_logs([
        "Request attempt #1/4 failed; will retry",
        "Request attempt #2/4:",
        "Request attempt #2/4 failed; will retry",
        "Request attempt #3/4:",
        "Request attempt #3/4 succeeded: ",
    ])


async def test_the_multi_failure_scenario_persists_the_state_across_calls(
        settings, logger, looptime, kmock, calls_at, exits_at, assert_logs):
    retries = Retries([123, 456])
    # NB: the slices are of all requests to the URL, not of those reaching the specific reaction.
    kmock['/url', 0:1] << 500 << timed(calls_at, exits_at)  # retry
    kmock['/url', 1:2] << 404 << timed(calls_at, exits_at)  # escalate as non-retryable
    kmock['/url', 2:3] << 500 << timed(calls_at, exits_at)  # retry
    kmock['/url', 3:4] << 409 << timed(calls_at, exits_at)  # escalate as non-retryable
    kmock['/url', 4:5] << 500 << timed(calls_at, exits_at)  # escalate due to no retries left

    with pytest.raises(APINotFoundError):
        await request('post', '/url', settings=settings, logger=logger, retries=retries)
    with pytest.raises(APIConflictError):
        await request('post', '/url', settings=settings, logger=logger, retries=retries)
    with pytest.raises(APIServerError):
        await request('post', '/url', settings=settings, logger=logger, retries=retries)

    assert next(retries).attempt == 4
    assert retries.get_presleep() is None

    assert looptime == 123 + 456
    assert calls_at == [0, 123, 123, 123 + 456, 123 + 456]
    assert exits_at == [0, 123, 123, 123 + 456, 123 + 456]
    assert_logs([
        "Request attempt #1/3 failed; will retry",
        "Request attempt #2/3:",  # 1st try: 404 interrupts
        "Request attempt #2/3:",  # 2nd try: retryable 500 continues
        "Request attempt #2/3 failed; will retry",
        "Request attempt #3/3:",  # 1st try: 409 interrupts
        "Request attempt #3/3:",  # 2nd try: retryable 500 escalates
        "Request attempt #3/3 failed; escalating",
    ])


async def test_logging_of_unlimited_or_unsized_retries_has_no_suffix(
        settings, logger, looptime, kmock, calls_at, exits_at, assert_logs):
    retries = Retries(v for v in [123])
    kmock['/url'] << 500 << timed(calls_at, exits_at)
    with pytest.raises(APIServerError):
        await request('post', '/url', settings=settings, logger=logger, retries=retries)
    assert looptime == 123
    assert calls_at == [0, 123]
    assert_logs([
        # NB: no size as in #1/2
        "Request attempt #1 failed; will retry",
        "Request attempt #2:",
        "Request attempt #2 failed; escalating",
    ])


async def test_logging_of_the_only_successful_attempt_is_absent(
        settings, logger, looptime, kmock, calls_at, exits_at, assert_logs):
    retries = Retries([123, 456])
    kmock['/url'] << 200 << timed(calls_at, exits_at)
    await request('post', '/url', settings=settings, logger=logger, retries=retries)
    assert looptime == 0
    assert calls_at == [0]
    assert_logs(prohibited=["attempt", "failed", "succeeded"])


@pytest.mark.parametrize('forced, min, max, expected', [
    pytest.param(False, None, None, 200, id='mixed-no-cap'),
    pytest.param(False, 250, None, 250, id='mixed-min'),
    pytest.param(False, None, 150, 150, id='mixed-max'),
    pytest.param(True, None, None, 200, id='forced-no-cap'),
    pytest.param(True, 250, None, 250, id='forced-min'),
    pytest.param(True, None, 150, 150, id='forced-max'),
    pytest.param(True, None, 123, 123, id='forced-equal'),
    pytest.param(True, None, 100, 100, id='forced-shorter'),
])
async def test_logging_of_backoff_override_when_different(
        settings, logger, looptime, kmock, calls_at, exits_at, assert_logs,
        forced, min, max, expected):
    retries = Retries([123])
    kmock['/url'] << 500 << kmock.headers({'Retry-After': '200'}) << timed(calls_at, exits_at)

    settings.networking.enforce_retry_after = forced
    settings.networking.min_retry_after = min
    settings.networking.max_retry_after = max
    with pytest.raises(APIServerError):
        await request('post', '/url', settings=settings, logger=logger, retries=retries)

    assert looptime == expected
    assert calls_at == [0, expected]
    assert_logs([f"Overriding the backoff 123s with the retry-after {expected}s from the server"])


async def test_logging_of_backoff_override_when_equal_but_enforced(
        settings, logger, looptime, kmock, calls_at, exits_at, assert_logs):
    retries = Retries([123])
    kmock['/url'] << 500 << kmock.headers({'Retry-After': '123'}) << timed(calls_at, exits_at)

    settings.networking.enforce_retry_after = True
    with pytest.raises(APIServerError):
        await request('post', '/url', settings=settings, logger=logger, retries=retries)

    assert looptime == 123
    assert calls_at == [0, 123]
    assert_logs(["Overriding the backoff 123s with the retry-after 123s from the server"])


async def test_no_logging_of_no_backoff_override(
        settings, logger, looptime, kmock, calls_at, exits_at, assert_logs):
    retries = Retries([123])
    kmock['/url'] << 500 << kmock.headers({'Retry-After': '100'}) << timed(calls_at, exits_at)

    with pytest.raises(APIServerError):
        await request('post', '/url', settings=settings, logger=logger, retries=retries)

    assert looptime == 123
    assert calls_at == [0, 123]
    assert_logs(prohibited=["Overriding", "retry-after"])


# The extensive matrix of possibilities is tested in the tracker's pure tests.
# Here, test only that the settings are indeed passed down to mark_failure() and have effect.
@pytest.mark.parametrize('force, min, max, expected_at', [
    pytest.param(False, None, None, [0, 2, 6, 12], id='mixed-no-cap'),
    pytest.param(False, 5, None, [0, 5, 10, 16], id='mixed-min-only'),
    pytest.param(False, None, 5, [0, 2, 6, 12], id='mixed-max-only'),
    pytest.param(False, 3, 5, [0, 3, 7, 13], id='mixed-min-max'),
    pytest.param(True, None, None, [0, 2, 4, 6], id='forced-no-cap'),
    pytest.param(True, 5, None, [0, 5, 10, 15], id='forced-min-only'),
    pytest.param(True, None, 1, [0, 1, 2, 3], id='forced-max-only'),
])
async def test_settings_apply_with_absent_retries(
        settings, logger, kmock, calls_at, exits_at, force, min, max, expected_at):
    settings.networking.error_backoffs = [2, 4, 6]
    settings.networking.enforce_retry_after = force
    settings.networking.min_retry_after = min
    settings.networking.max_retry_after = max
    kmock['/url'] << 500 << kmock.headers({'Retry-After': '2'}) << timed(calls_at, exits_at)
    with pytest.raises(APIServerError):
        await request('post', '/url', settings=settings, logger=logger)
    assert calls_at == expected_at


# todo: in a separate commit for the preloading
# async def test_preloading_disabled_for_streaming_requests()
# async def test_preloading_enabled_for_regular_requests()
# async def test_preloading_timeouts_raise_and_retry()  # the same as connection/initial timeouts
