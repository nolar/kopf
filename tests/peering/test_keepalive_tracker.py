"""
These tests cover only what the keep-alive tracker adds to the regular retries tracker:
- the peering-specific set of retryable errors,
- the never-ending backoffs (the last backoff is repeated forever),
- the limit on the number of attempts until the limit is reset.

The behaviour inherited from the regular tracker is tested in ``tests/apis/``.
"""
import itertools

import aiohttp
import pytest

from kopf._cogs.clients.api import Failure
from kopf._cogs.clients.errors import APIForbiddenError
from kopf._core.engines.peering import PEERING_TEMPORARY_ERRORS, KeepaliveRetries, \
                                       KeepaliveRetriesExceeded


async def test_initial_state():
    retries = KeepaliveRetries([1, 2, 3])
    assert retries.errors == PEERING_TEMPORARY_ERRORS
    assert retries.count is None  # even for sized backoffs
    assert retries.get_presleep() is None
    assert next(retries).attempt == 1


async def test_payload_errors_are_retried():
    retries = KeepaliveRetries([1])
    failure = retries.mark_failure(aiohttp.ClientPayloadError())
    assert failure == Failure(original_backoff=1, adjusted_backoff=1, is_adjusted=False)
    assert next(retries).attempt == 2


async def test_forbidden_errors_escalate():
    retries = KeepaliveRetries([1])
    failure = retries.mark_failure(APIForbiddenError(status=999, headers={}))
    assert failure == Failure(original_backoff=None, adjusted_backoff=None, is_adjusted=False)
    assert next(retries).attempt == 1


async def test_last_backoff_repeats_forever():
    retries = KeepaliveRetries([1, 2, 3])
    failures = [retries.mark_failure(TimeoutError()) for _ in range(100)]
    backoffs = [failure.original_backoff for failure in failures]
    assert backoffs == [1, 2] + [3] * 98


async def test_single_number_backoff_repeats_forever():
    retries = KeepaliveRetries(5)
    failures = [retries.mark_failure(TimeoutError()) for _ in range(100)]
    backoffs = [failure.original_backoff for failure in failures]
    assert backoffs == [5] * 100


async def test_finite_generator_repeats_its_last_value_forever():
    retries = KeepaliveRetries(b for b in [1, 2, 3])
    failures = [retries.mark_failure(TimeoutError()) for _ in range(100)]
    backoffs = [failure.original_backoff for failure in failures]
    assert backoffs == [1, 2] + [3] * 98


async def test_infinite_generator_is_used_as_is():
    retries = KeepaliveRetries(itertools.count(1))
    failures = [retries.mark_failure(TimeoutError()) for _ in range(100)]
    backoffs = [failure.original_backoff for failure in failures]
    assert backoffs == list(range(1, 101))


async def test_empty_backoffs_fall_back_to_a_safe_default_forever():
    retries = KeepaliveRetries([])
    failures = [retries.mark_failure(TimeoutError()) for _ in range(100)]
    backoffs = [failure.original_backoff for failure in failures]
    assert backoffs == [1] * 100


async def test_success_restarts_the_backoffs_from_the_beginning():
    retries = KeepaliveRetries([1, 2, 3])
    for _ in range(5):
        retries.mark_failure(TimeoutError())

    retries.mark_success()
    failures = [retries.mark_failure(TimeoutError()) for _ in range(5)]
    backoffs = [failure.original_backoff for failure in failures]
    assert backoffs == [1, 2, 3, 3, 3]


async def test_unlimited_attempts_by_default():
    retries = KeepaliveRetries([1])
    attempts = list(itertools.islice(retries, 100))
    assert len(attempts) == 100


@pytest.mark.parametrize('limit', [1, 2, 3])
async def test_limited_attempts_stop_with_an_exception(limit):
    retries = KeepaliveRetries([1])
    retries.set_limit(limit)
    for _ in range(limit):
        next(retries)

    # It keeps raising until the limit is reset, not only once.
    with pytest.raises(KeepaliveRetriesExceeded):
        next(retries)
    with pytest.raises(KeepaliveRetriesExceeded):
        next(retries)


async def test_zero_limit_stops_at_once():
    retries = KeepaliveRetries([1])
    retries.set_limit(0)
    with pytest.raises(KeepaliveRetriesExceeded):
        next(retries)


async def test_limit_is_renewed_when_set_again():
    retries = KeepaliveRetries([1])
    retries.set_limit(1)
    next(retries)
    with pytest.raises(KeepaliveRetriesExceeded):
        next(retries)

    retries.set_limit(1)
    next(retries)
    with pytest.raises(KeepaliveRetriesExceeded):
        next(retries)


async def test_limit_is_lifted_with_none():
    retries = KeepaliveRetries([1])
    retries.set_limit(1)
    next(retries)
    with pytest.raises(KeepaliveRetriesExceeded):
        next(retries)

    retries.set_limit(None)
    attempts = list(itertools.islice(retries, 100))
    assert len(attempts) == 100


async def test_limit_does_not_affect_the_failures_and_backoffs():
    retries = KeepaliveRetries([1, 2, 3])

    retries.set_limit(1)
    assert next(retries).attempt == 1
    failure = retries.mark_failure(TimeoutError())
    assert failure == Failure(original_backoff=1, adjusted_backoff=1, is_adjusted=False)
    with pytest.raises(KeepaliveRetriesExceeded):
        next(retries)
    assert retries.get_presleep() == 1  # still scheduled as before the limit

    retries.set_limit(1)
    assert next(retries).attempt == 2  # continues the counting
    failure = retries.mark_failure(TimeoutError())
    assert failure == Failure(original_backoff=2, adjusted_backoff=2, is_adjusted=False)
