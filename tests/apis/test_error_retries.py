import asyncio

import aiohttp.web
import freezegun
import pytest

from kopf._cogs.clients.api import request
from kopf._cogs.clients.errors import APIError

pytestmark = pytest.mark.usefixtures('fake_vault')


@pytest.fixture(autouse=True)
def sleep(mocker):
    """Do not let it actually sleep, even if it is a 0-sleep."""
    return mocker.patch('asyncio.sleep')


@pytest.fixture()
def request_fn(mocker):
    return mocker.patch('aiohttp.ClientSession.request')


async def test_regular_errors_escalate_without_retries(
        assert_logs, settings, logger, request_fn):
    request_fn.side_effect = Exception("boo")

    settings.networking.error_backoffs = [1, 2, 3]
    with pytest.raises(Exception) as err:
        await request('get', '/url', settings=settings, logger=logger)

    assert str(err.value) == "boo"
    assert request_fn.call_count == 1
    assert_logs(prohibited=["attempt", "escalating", "retry"])


# All client errors except explicitly retryable (403, 429).
@pytest.mark.parametrize('status', [400, 404, 409, 499, 666, 999])
async def test_permanent_errors_escalate_without_retries(
        assert_logs, settings, logger, kmock, status):
    kmock['get /url'] << {} << status

    settings.networking.error_backoffs = [1, 2, 3]
    with pytest.raises(APIError) as err:
        await request('get', '/url', settings=settings, logger=logger)

    assert err.value.status == status
    assert len(kmock) == 1
    assert_logs(prohibited=["attempt", "escalating", "retry"])


# All server errors, certain client errors (403, 429).
@pytest.mark.parametrize('status', [403, 429, 500, 503, 599])
async def test_temporary_errors_escalate_with_retries(
        assert_logs, settings, logger, kmock, status):
    kmock['get /url'] << {} << status

    settings.networking.error_backoffs = [0, 0, 0]
    with pytest.raises(APIError) as err:
        await request('get', '/url', settings=settings, logger=logger)

    assert err.value.status == status
    assert len(kmock) == 4
    assert_logs([
        "attempt #1/4 failed; will retry",
        "attempt #2/4 failed; will retry",
        "attempt #3/4 failed; will retry",
        "attempt #4/4 failed; escalating",
    ])


async def test_connection_errors_escalate_with_retries(assert_logs, settings, logger, request_fn):
    request_fn.side_effect = aiohttp.ClientConnectionError()

    settings.networking.error_backoffs = [0, 0, 0]
    with pytest.raises(aiohttp.ClientConnectionError):
        await request('get', '/url', settings=settings, logger=logger)

    assert request_fn.call_count == 4
    assert_logs([
        "attempt #1/4 failed; will retry",
        "attempt #2/4 failed; will retry",
        "attempt #3/4 failed; will retry",
        "attempt #4/4 failed; escalating",
    ])


async def test_timeout_errors_escalate_with_retries(assert_logs, settings, logger, request_fn):
    request_fn.side_effect = asyncio.TimeoutError()

    settings.networking.error_backoffs = [0, 0, 0]
    with pytest.raises(asyncio.TimeoutError):
        await request('get', '/url', settings=settings, logger=logger)

    assert request_fn.call_count == 4
    assert_logs([
        "attempt #1/4 failed; will retry",
        "attempt #2/4 failed; will retry",
        "attempt #3/4 failed; will retry",
        "attempt #4/4 failed; escalating",
    ])


async def test_retried_until_succeeded(assert_logs, settings, logger, kmock):
    api1 = kmock['get /url'][:2] << {} << 505
    api2 = kmock['get /url'] << {}

    settings.networking.error_backoffs = [0, 0, 0]
    await request('get', '/url', settings=settings, logger=logger)

    assert len(api1) == 2  # 2 failures, 1 success
    assert len(api2) == 1  # 1 success; the other one is not requested
    assert_logs([
        "attempt #1/4 failed; will retry",
        "attempt #2/4 failed; will retry",
        "attempt #3/4 succeeded",
    ], prohibited=[
        "attempt #4/4",
    ])


@pytest.mark.parametrize('backoffs, exp_calls', [
    ([], 1),
    ([0], 2),
    ([1], 2),
    ([0, 0], 3),
    ([1, 2], 3),
])
@pytest.mark.parametrize('status', [429, 500])
async def test_backoffs_as_lists(settings, logger, kmock, sleep, backoffs, exp_calls, status):
    kmock['get /url'][:4] << {} << status

    settings.networking.error_backoffs = backoffs
    with pytest.raises(APIError):
        await request('get', '/url', settings=settings, logger=logger)

    assert len(kmock) == exp_calls
    all_sleeps = [call.args[0] for call in sleep.call_args_list]
    assert all_sleeps == backoffs


async def test_backoffs_as_floats(settings, logger, kmock, sleep):
    kmock['get /url'] << {} << 500

    settings.networking.error_backoffs = 5.0
    with pytest.raises(APIError):
        await request('get', '/url', settings=settings, logger=logger)

    assert len(kmock) == 2
    all_sleeps = [call.args[0] for call in sleep.call_args_list]
    assert all_sleeps == [5.0]


async def test_backoffs_as_iterables(settings, logger, kmock, sleep):
    kmock['get /url'][:8] << {} << 500

    class Itr:
        def __iter__(self):
            return iter([1, 2, 3])

    settings.networking.error_backoffs = Itr()  # to be reused on every attempt
    with pytest.raises(APIError):
        await request('get', '/url', settings=settings, logger=logger)
    with pytest.raises(APIError):
        await request('get', '/url', settings=settings, logger=logger)

    assert len(kmock) == 8
    all_sleeps = [call.args[0] for call in sleep.call_args_list]
    assert all_sleeps == [1, 2, 3, 1, 2, 3]



@pytest.mark.parametrize('headers, payload', [
    pytest.param({'Retry-After': '10'}, {}, id='new-style'),
    pytest.param({}, {'kind': 'Status', 'details': {'retryAfterSeconds': 10}}, id='old-style'),
])
async def test_retry_after_overrides_backoffs_when_enforced(
        assert_logs, settings, logger, kmock, sleep, headers, payload):
    kmock['get /url'] << 429 << kmock.headers(headers) << payload

    settings.networking.enforce_retry_after = True
    settings.networking.error_backoffs = [5, 10, 15]
    with pytest.raises(APIError):
        await request('get', '/url', settings=settings, logger=logger)

    assert_logs([
        "Overriding the backoff 5s with the retry-after 10s",
        "attempt #1/4 failed; will retry",
        "Overriding the backoff 10s with the retry-after 10s",
        "attempt #2/4 failed; will retry",
        "Overriding the backoff 15s with the retry-after 10s",
        "attempt #3/4 failed",
        "attempt #4/4 failed; escalating",
    ])

    assert len(kmock) == 4
    all_sleeps = [call.args[0] for call in sleep.call_args_list]
    assert all_sleeps == [10, 10, 10]  # enforced retry-after


@pytest.mark.parametrize('headers, payload', [
    pytest.param({'Retry-After': '10'}, {}, id='new-style'),
    pytest.param({}, {'kind': 'Status', 'details': {'retryAfterSeconds': 10}}, id='old-style'),
])
async def test_retry_after_overrides_backoffs_when_longer(caplog,
        assert_logs, settings, logger, kmock, sleep, headers, payload):
    kmock['get /url'] << 429 << kmock.headers(headers) << payload

    settings.networking.error_backoffs = [5, 10, 15]
    with pytest.raises(APIError):
        await request('get', '/url', settings=settings, logger=logger)

    assert_logs([
        "Overriding the backoff 5s with the retry-after 10s",  # because retry-after is bigger
        "attempt #1/4 failed; will retry",
        "attempt #2/4 failed; will retry",
        "attempt #3/4 failed",
        "attempt #4/4 failed",
    ], prohibited=[
        "Overriding the backoff 10s with the retry-after 10s",
        "Overriding the backoff 15s with the retry-after 10s",
    ])

    assert len(kmock) == 4
    all_sleeps = [call.args[0] for call in sleep.call_args_list]
    assert all_sleeps == [10, 10, 15]  # never smaller than retry-after


@pytest.mark.parametrize('status, retry_after, expected', [
    pytest.param(429, '0', 0.1, id='too-many-requests-zero-floored'),
    pytest.param(429, '999999', 300, id='too-many-requests-capped'),
    pytest.param(503, '10', 10, id='server-unavailable'),
    pytest.param(503, '999999', 300, id='server-unavailable-capped'),
    pytest.param(403, '10', 10, id='forbidden'),
])
async def test_enforced_retry_after_is_obeyed_for_retried_errors(
        settings, logger, kmock, sleep, status, retry_after, expected):
    kmock['get /url'] << status << kmock.headers({'Retry-After': retry_after}) << {
        'kind': 'Status',
    }

    settings.networking.enforce_retry_after = True
    settings.networking.error_backoffs = [5]
    with pytest.raises(APIError):
        await request('get', '/url', settings=settings, logger=logger)

    assert [call.args[0] for call in sleep.call_args_list] == [expected]


@freezegun.freeze_time('2020-12-31T23:59:50Z')
@pytest.mark.parametrize('enforce_retry_after', [True, False])
@pytest.mark.parametrize('retry_after', [
    pytest.param('300', id='at-the-cap'),
    pytest.param('301', id='above-the-cap'),
    pytest.param('Sat, 02 Jan 2021 00:00:00 GMT', id='far-future-date'),
])
async def test_retry_after_is_capped(
        settings, logger, kmock, sleep, enforce_retry_after, retry_after):
    kmock['get /url'] << 429 << kmock.headers({'Retry-After': retry_after}) << {
        'kind': 'Status',
    }

    settings.networking.enforce_retry_after = enforce_retry_after
    settings.networking.error_backoffs = [5]
    with pytest.raises(APIError):
        await request('get', '/url', settings=settings, logger=logger)

    assert [call.args[0] for call in sleep.call_args_list] == [300]


@pytest.mark.parametrize('enforce_retry_after', [True, False])
@pytest.mark.parametrize('headers, min_retry_after, max_retry_after, expected', [
    pytest.param({'Retry-After': '999999'}, 0.1, 60, 60, id='lower-cap'),
    pytest.param({'Retry-After': '999999'}, 0.1, None, 999999, id='no-cap'),
    pytest.param({'Retry-After': '0'}, 1, 300, 1, id='raised-floor'),
    pytest.param({'Retry-After': '0'}, 0, 300, 0, id='zero-floor'),
    pytest.param({'Retry-After': '0'}, None, 300, 0, id='no-floor'),
    pytest.param({'Retry-After': '10'}, 1, 300, 10, id='above-floor'),
    pytest.param({'Retry-After': 'Wed, 21 Oct 2015 07:28:00 GMT'}, 1, 300, 1, id='past-date-floored'),
    pytest.param({}, 10, 300, 0, id='no-header-not-floored'),
])
async def test_retry_after_limits_are_configurable(
        settings, logger, kmock, sleep,
        enforce_retry_after, headers, min_retry_after, max_retry_after, expected):
    kmock['get /url'] << 429 << kmock.headers(headers) << {'kind': 'Status'}

    settings.networking.enforce_retry_after = enforce_retry_after
    settings.networking.min_retry_after = min_retry_after
    settings.networking.max_retry_after = max_retry_after
    settings.networking.error_backoffs = [0]  # so that our own backoff does not hide the limits
    with pytest.raises(APIError):
        await request('get', '/url', settings=settings, logger=logger)

    assert [call.args[0] for call in sleep.call_args_list] == [expected]


@pytest.mark.parametrize('enforce_retry_after, expected', [
    pytest.param(True, 0, id='enforced'),
    pytest.param(False, 5, id='not-enforced'),
])
@pytest.mark.parametrize('max_retry_after', [
    pytest.param(0, id='zero-limit'),
    pytest.param(-1, id='negative-limit'),
])
async def test_non_positive_retry_after_cap_means_no_server_delay(
        settings, logger, kmock, sleep, enforce_retry_after, max_retry_after, expected):
    kmock['get /url'] << 429 << kmock.headers({'Retry-After': '10'}) << {'kind': 'Status'}

    settings.networking.enforce_retry_after = enforce_retry_after
    settings.networking.max_retry_after = max_retry_after
    settings.networking.error_backoffs = [5]
    with pytest.raises(APIError):
        await request('get', '/url', settings=settings, logger=logger)

    assert [call.args[0] for call in sleep.call_args_list] == [expected]


@pytest.mark.parametrize('enforce_retry_after, expected', [
    pytest.param(True, 300, id='enforced'),
    pytest.param(False, 600, id='not-enforced'),
])
async def test_capped_retry_after_does_not_shorten_longer_own_backoff_unless_enforced(
        settings, logger, kmock, sleep, enforce_retry_after, expected):
    kmock['get /url'] << 429 << kmock.headers({'Retry-After': '999999'}) << {
        'kind': 'Status',
    }

    settings.networking.enforce_retry_after = enforce_retry_after
    settings.networking.error_backoffs = [600]
    with pytest.raises(APIError):
        await request('get', '/url', settings=settings, logger=logger)

    assert [call.args[0] for call in sleep.call_args_list] == [expected]


@pytest.mark.parametrize('min_retry_after, floored', [
    pytest.param(None, 0, id='no-floor'),
    pytest.param(0, 0, id='zero-floor'),
    pytest.param(0.1, 0.1, id='default-floor'),
])
@pytest.mark.parametrize('enforce_retry_after', [True, False])
@pytest.mark.parametrize('headers, payload', [
    pytest.param({'Retry-After': '0'}, {'kind': 'Status'}, id='new-style'),
    pytest.param({}, {'kind': 'Status', 'details': {'retryAfterSeconds': 0}}, id='old-style'),
])
async def test_zero_retry_after_is_floored_only_when_enforced(
        assert_logs, settings, logger, kmock, sleep, headers, payload,
        enforce_retry_after, min_retry_after, floored):
    kmock['get /url'] << 429 << kmock.headers(headers) << payload

    settings.networking.enforce_retry_after = enforce_retry_after
    settings.networking.min_retry_after = min_retry_after
    settings.networking.error_backoffs = [5]
    with pytest.raises(APIError):
        await request('get', '/url', settings=settings, logger=logger)

    expected = floored if enforce_retry_after else 5
    assert [call.args[0] for call in sleep.call_args_list] == [expected]
    override = f"Overriding the backoff 5s with the retry-after {floored}s"
    if enforce_retry_after:
        assert_logs([override])
    else:
        assert_logs(prohibited=[override])


@freezegun.freeze_time('2020-12-31T23:59:50Z')
async def test_future_retry_after_date_controls_the_sleep(
        settings, logger, kmock, sleep):
    kmock['get /url'] << 429 << kmock.headers({
        'Retry-After': 'Fri, 01 Jan 2021 00:00:00 GMT',
    }) << {'kind': 'Status'}

    settings.networking.enforce_retry_after = True
    settings.networking.error_backoffs = [5]
    with pytest.raises(APIError):
        await request('get', '/url', settings=settings, logger=logger)

    assert [call.args[0] for call in sleep.call_args_list] == [10]


async def test_per_call_backoffs_override_settings(settings, logger, kmock, sleep):
    kmock['get /url'] << {} << 500
    settings.networking.error_backoffs = [1, 2, 3, 4, 5]  # would be 6 attempts
    with pytest.raises(APIError):
        await request('get', '/url', settings=settings, logger=logger, backoffs=[0])
    assert len(kmock) == 2  # 1 initial + 1 retry from the override, not 6


async def test_none_backoffs_falls_back_to_settings(settings, logger, kmock, sleep):
    kmock['get /url'] << {} << 500
    settings.networking.error_backoffs = [0, 0, 0]
    with pytest.raises(APIError):
        await request('get', '/url', settings=settings, logger=logger, backoffs=None)
    assert len(kmock) == 4  # unchanged: 1 + 3 retries
