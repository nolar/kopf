"""
These tests cover the retries state tracker alone, regardless of how it is used.
I.e., the state and timing math only. In particular, but not limited to:
- generating the next attempt and its parameters,
- altering the state based on successes and failures,
- doing the timing math for pre-sleeps or backoffs.

The application of these states and this math is NOT tested here.
It is tested in the nearby ``test_retries_effects.py``.
"""
import asyncio
import itertools

import aiohttp
import pytest

from kopf._cogs.clients.api import DEFAULT_RETRYABLE_ERRORS, Attempt, Failure, Retries
from kopf._cogs.clients.errors import APIClientError, APIConflictError, APIError, \
                                      APIForbiddenError, APINotFoundError, APIServerError, \
                                      APITooManyRequestsError, APIUnauthorizedError


async def test_initial_state():
    await asyncio.sleep(123)  # so that the start time is not zero
    loop = asyncio.get_running_loop()
    retries = Retries([1, 2])
    assert retries.errors == DEFAULT_RETRYABLE_ERRORS
    assert retries.get_presleep() is None
    assert next(retries) == Attempt(attempt=1, started=loop.time())


@pytest.mark.parametrize('backoffs, expected', [
    pytest.param([1, 2, 3], 4, id='list'),
    pytest.param((1, 2), 3, id='tuple'),
    pytest.param([], 1, id='empty'),
    pytest.param(5, 2, id='int'),
    pytest.param(5.0, 2, id='float'),
    pytest.param((b for b in [1, 2, 3]), None, id='generator'),
])
async def test_retries_count(
        backoffs, expected):
    retries = Retries(backoffs)
    assert retries.count == expected


async def test_custom_errors_are_exposed():
    retries = Retries([], errors=(ValueError, KeyError))
    assert retries.errors == (ValueError, KeyError)


async def test_iteration_never_stops_until_success_or_failure():
    retries = Retries([])
    attempts = list(itertools.islice(retries, 100))
    assert len(attempts) == 100
    assert {attempt.attempt for attempt in attempts} == {1}


@pytest.mark.parametrize('exc', [
    pytest.param(aiohttp.ClientConnectionError(), id='ClientConnectionError'),
    pytest.param(aiohttp.ServerTimeoutError(), id='ServerTimeoutError'),
    pytest.param(APIServerError(status=999, headers={}), id='APIServerError'),
    pytest.param(APITooManyRequestsError(status=999, headers={}), id='APITooManyRequestsError'),
    pytest.param(APIForbiddenError(status=999, headers={}), id='APIForbiddenError'),
    pytest.param(TimeoutError(), id='TimeoutError'),
])
async def test_retryable_errors(
        exc):
    retries = Retries([1])
    failure = retries.mark_failure(exc)
    assert failure == Failure(original_backoff=1, adjusted_backoff=1, is_adjusted=False)
    assert next(retries).attempt == 2


@pytest.mark.parametrize('exc', [
    pytest.param(ValueError("boo"), id='ValueError'),
    pytest.param(RuntimeError("boo"), id='RuntimeError'),
    pytest.param(APIError(status=999, headers={}), id='APIError'),
    pytest.param(APIClientError(status=999, headers={}), id='APIClientError'),
    pytest.param(APINotFoundError(status=999, headers={}), id='APINotFoundError'),
    pytest.param(APIConflictError(status=999, headers={}), id='APIConflictError'),
    pytest.param(APIUnauthorizedError(status=999, headers={}), id='APIUnauthorizedError'),
])
async def test_nonretryable_errors(
        exc):
    retries = Retries([1])
    failure = retries.mark_failure(exc)
    assert failure == Failure(original_backoff=None, adjusted_backoff=None, is_adjusted=False)
    assert next(retries).attempt == 1


async def test_backoffs_in_order_then_escalation():
    retries = Retries([1, 2, 3])
    assert next(retries).attempt == 1

    failure = retries.mark_failure(TimeoutError())
    assert failure == Failure(original_backoff=1, adjusted_backoff=1, is_adjusted=False)
    assert next(retries).attempt == 2

    failure = retries.mark_failure(TimeoutError())
    assert failure == Failure(original_backoff=2, adjusted_backoff=2, is_adjusted=False)
    assert next(retries).attempt == 3

    failure = retries.mark_failure(TimeoutError())
    assert failure == Failure(original_backoff=3, adjusted_backoff=3, is_adjusted=False)
    assert next(retries).attempt == 4

    failure = retries.mark_failure(TimeoutError())
    assert failure == Failure(original_backoff=None, adjusted_backoff=None, is_adjusted=False)


async def test_empty_backoffs_escalate_at_once():
    retries = Retries([])
    failure = retries.mark_failure(TimeoutError())
    assert failure == Failure(original_backoff=None, adjusted_backoff=None, is_adjusted=False)
    assert retries.get_presleep() is None


async def test_single_number_backoff():
    retries = Retries(5)

    failure = retries.mark_failure(TimeoutError())
    assert failure == Failure(original_backoff=5, adjusted_backoff=5, is_adjusted=False)

    failure = retries.mark_failure(TimeoutError())
    assert failure == Failure(original_backoff=None, adjusted_backoff=None, is_adjusted=False)


async def test_infinite_generator_never_escalates():
    retries = Retries(itertools.repeat(7))
    for _ in range(100):
        failure = retries.mark_failure(TimeoutError())
        assert failure == Failure(original_backoff=7, adjusted_backoff=7, is_adjusted=False)


async def test_finite_generator_escalates_and_stays_depleted():
    retries = Retries(b for b in [1, 2])

    failure = retries.mark_failure(TimeoutError())
    assert failure == Failure(original_backoff=1, adjusted_backoff=1, is_adjusted=False)

    failure = retries.mark_failure(TimeoutError())
    assert failure == Failure(original_backoff=2, adjusted_backoff=2, is_adjusted=False)

    failure = retries.mark_failure(TimeoutError())
    assert failure == Failure(original_backoff=None, adjusted_backoff=None, is_adjusted=False)

    # A depleted generator cannot be restarted, so the next cycle escalates at once.
    retries.mark_success()
    failure = retries.mark_failure(TimeoutError())
    assert failure == Failure(original_backoff=None, adjusted_backoff=None, is_adjusted=False)


async def test_reiterable_escalates_and_restarts_after_success():

    class Itr:
        def __iter__(self):
            return iter([1, 2])

    retries = Retries(Itr())
    assert retries.count is None  # not sized, so unknown

    failure = retries.mark_failure(TimeoutError())
    assert failure == Failure(original_backoff=1, adjusted_backoff=1, is_adjusted=False)

    failure = retries.mark_failure(TimeoutError())
    assert failure == Failure(original_backoff=2, adjusted_backoff=2, is_adjusted=False)

    failure = retries.mark_failure(TimeoutError())
    assert failure == Failure(original_backoff=None, adjusted_backoff=None, is_adjusted=False)

    # Unlike generators, re-iterables restart from the beginning on every success.
    retries.mark_success()
    failure = retries.mark_failure(TimeoutError())
    assert failure == Failure(original_backoff=1, adjusted_backoff=1, is_adjusted=False)


@pytest.mark.parametrize('kwargs, exc', [
    pytest.param({}, ValueError(), id='unrelated-error'),
    pytest.param({'errors': (TimeoutError,)}, APIForbiddenError(status=999, headers={}), id='excluded-default'),
])
async def test_non_retryable_errors_escalate_without_side_effects(
        kwargs, exc):
    retries = Retries([1, 2, 3], **kwargs)
    retries.mark_failure(TimeoutError())
    assert next(retries).attempt == 2
    assert retries.get_presleep() == 1

    failure = retries.mark_failure(exc)
    assert failure == Failure(original_backoff=None, adjusted_backoff=None, is_adjusted=False)
    assert next(retries).attempt == 2
    assert retries.get_presleep() == 1

    # The backoffs are not consumed by the non-retryable error.
    failure = retries.mark_failure(TimeoutError())
    assert failure == Failure(original_backoff=2, adjusted_backoff=2, is_adjusted=False)


@pytest.mark.parametrize('cls', [
    APIError,
    APIClientError,
    APIServerError,
    APIForbiddenError,
    APINotFoundError,
    APIConflictError,
    APITooManyRequestsError,
])
@pytest.mark.parametrize('backoff, header, enforce, min_retry_after, max_retry_after, expected', [
    pytest.param(5, None, False, 0.123, None, (5, 5, False), id='no-header'),
    pytest.param(5, None, True, 0.123, None, (5, 5, False), id='no-header-enforced'),
    pytest.param(1, '10', False, None, None, (1, 10, True), id='longer'),
    pytest.param(5, '2', False, None, None, (5, 5, False), id='shorter'),
    pytest.param(5, '2', True, None, None, (5, 2, True), id='shorter-enforced'),
    pytest.param(5, '5', False, None, None, (5, 5, False), id='equal'),
    pytest.param(5, '5', True, None, None, (5, 5, True), id='equal-enforced'),
    pytest.param(1, '100', False, None, 30, (1, 30, True), id='capped'),
    pytest.param(1, '100', True, None, 30, (1, 30, True), id='capped-enforced'),
    pytest.param(5, '100', False, None, 2, (5, 5, False), id='cap-below-backoff'),
    pytest.param(5, '100', True, None, 2, (5, 2, True), id='cap-below-backoff-enforced'),
    pytest.param(1, '0', True, 0.123, None, (1, 0.123, True), id='floor-raises-zero-enforced'),
    pytest.param(0, '0', False, 0.123, None, (0, 0.123, True), id='floor-raises-zero-backoff-zero'),
    pytest.param(1, '0', False, 0.123, None, (1, 1, False), id='floor-hidden-by-backoff'),
    pytest.param(1, '2', True, 0.123, None, (1, 2, True), id='floor-below-value'),
    pytest.param(1, '0', True, None, None, (1, 0, True), id='no-floor-zero-enforced'),
    pytest.param(0, '0', False, None, None, (0, 0, False), id='no-floor-zero-backoff-zero'),
    pytest.param(1, '10', True, 0.123, 0, (1, 0, True), id='max-zero-beats-floor-enforced'),
    pytest.param(1, '10', False, 0.123, 0, (1, 1, False), id='max-zero'),
    pytest.param(1, '10', True, None, -1, (1, 0, True), id='negative-cap-enforced'),
    pytest.param(1, '10', False, None, -1, (1, 1, False), id='negative-cap'),
    pytest.param(1, '0', True, 5, 3, (1, 3, True), id='cap-beats-floor'),
    pytest.param(1, '0', True, -5, None, (1, 0, True), id='negative-floor'),
    pytest.param(1, '10', True, 0.123, 30, (1, 10, True), id='between-floor-and-cap'),
    pytest.param(1, '-5', True, None, None, (1, 0, True), id='negative-number-enforced'),
    pytest.param(1, '-5', True, 0.123, None, (1, 0.123, True), id='negative-number-floored'),
    pytest.param(1, '-5', False, None, None, (1, 1, False), id='negative-number'),
    pytest.param(1, 'Wed, 21 Oct 2015 07:28:00 GMT', True, None, None, (1, 0, True), id='past-date-enforced'),
    pytest.param(1, 'Wed, 21 Oct 2015 07:28:00 GMT', True, 0.123, None, (1, 0.123, True), id='past-date-floored'),
    pytest.param(1, 'Wed, 21 Oct 2015 07:28:00 GMT', False, None, None, (1, 1, False), id='past-date'),
])
async def test_retry_after_adjustments(
        cls, backoff, header, enforce,
        min_retry_after, max_retry_after, expected):
    headers = {} if header is None else {'Retry-After': header}
    retries = Retries([backoff], errors=(cls,))
    failure = retries.mark_failure(
        cls(status=999, headers=headers),
        enforce_retry_after=enforce,
        min_retry_after=min_retry_after,
        max_retry_after=max_retry_after,
    )
    assert failure == expected


async def test_retry_after_ignored_on_escalation():
    retries = Retries([])
    failure = retries.mark_failure(
        APITooManyRequestsError(status=999, headers={'Retry-After': '10'}),
        enforce_retry_after=True,
    )
    assert failure == Failure(original_backoff=None, adjusted_backoff=None, is_adjusted=False)
    assert retries.get_presleep() is None


async def test_presleep_counts_down_from_failure():
    retries = Retries([5])
    retries.mark_failure(TimeoutError())
    assert retries.get_presleep() == 5

    await asyncio.sleep(2)
    assert retries.get_presleep() == 3

    await asyncio.sleep(3)
    assert retries.get_presleep() is None

    await asyncio.sleep(1)
    assert retries.get_presleep() is None


async def test_presleep_cutoff_ignores_tiny_remainders():
    retries = Retries([5])
    retries.mark_failure(TimeoutError())

    await asyncio.sleep(4.98)
    assert retries.get_presleep() == pytest.approx(0.02)

    await asyncio.sleep(0.015)
    assert retries.get_presleep() is None  # would be 5-4.98-0.015=0.005, cut off 0.010


async def test_presleep_uses_adjusted_backoff():
    retries = Retries([1])
    retries.mark_failure(APITooManyRequestsError(status=999, headers={'Retry-After': '10'}))
    assert retries.get_presleep() == 10


async def test_presleep_counts_from_failure_not_attempt():
    retries = Retries([5])
    next(retries)
    await asyncio.sleep(10)  # a slow attempt
    retries.mark_failure(TimeoutError())
    assert retries.get_presleep() == 5


async def test_presleep_replaced_by_next_failure():
    retries = Retries([5, 2])
    retries.mark_failure(TimeoutError())
    assert retries.get_presleep() == 5

    retries.mark_failure(TimeoutError())
    assert retries.get_presleep() == 2


async def test_presleep_none_on_escalation():
    retries = Retries([5])
    retries.mark_failure(TimeoutError())
    assert retries.get_presleep() == 5

    retries.mark_failure(TimeoutError())
    assert retries.get_presleep() is None


async def test_success_resets_state():
    retries = Retries([1, 2, 3])
    retries.mark_failure(TimeoutError())
    retries.mark_failure(TimeoutError())
    assert next(retries).attempt == 3
    assert retries.get_presleep() == 2

    retries.mark_success()
    assert next(retries).attempt == 1
    assert retries.get_presleep() is None
    assert retries.count == 4

    failure = retries.mark_failure(TimeoutError())
    assert failure == Failure(original_backoff=1, adjusted_backoff=1, is_adjusted=False)


async def test_success_after_escalation_makes_it_reusable():
    retries = Retries([1])
    retries.mark_failure(TimeoutError())
    failure = retries.mark_failure(TimeoutError())
    assert failure == Failure(original_backoff=None, adjusted_backoff=None, is_adjusted=False)

    retries.mark_success()
    assert next(retries).attempt == 1

    failure = retries.mark_failure(TimeoutError())
    assert failure == Failure(original_backoff=1, adjusted_backoff=1, is_adjusted=False)
