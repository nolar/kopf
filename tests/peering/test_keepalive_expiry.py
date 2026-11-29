"""
The operator pauses when its own peering record expires and resumes on renewal.

The API is simulated with sequences of responses (failing, hanging, slow, or successful).
The request retries are disabled, so only the keep-alive's own 1-second retries happen.
"""
import asyncio
import contextlib

import kmock
import pytest

from kopf._cogs.aiokits.aiotoggles import Toggle
from kopf._core.engines.peering import keepalive

# To prevent overly smart request interpretation. We need raw http in these tests.
pytestmark = [pytest.mark.kmock(cls=kmock.RawHandler)]


@pytest.fixture(autouse=True)
def _peering_settings(settings):
    settings.peering.name = 'name0'
    settings.networking.error_backoffs = []


@pytest.fixture()
def record_expired():
    return Toggle()


@contextlib.asynccontextmanager
async def running_keepalive(*, settings, resource, namespace, record_expired):
    task = asyncio.create_task(keepalive(
        settings=settings,
        identity='id',
        resource=resource,
        namespace=namespace,
        record_expired=record_expired,
    ))
    try:
        yield
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


async def test_operator_is_not_paused_while_updates_succeed(
        kmock, settings, assert_logs, looptime, record_expired, peering_resource, peering_namespace):
    settings.peering.lifetime = 60
    kmock['patch'] << {}

    async with running_keepalive(settings=settings, record_expired=record_expired,
                                 resource=peering_resource, namespace=peering_namespace):
        await asyncio.sleep(600)

    assert record_expired.is_off()
    assert len(kmock) >= 600 // 55  # updates every 50-55 seconds with the lifetime of 60 seconds
    assert_logs(prohibited=["failed", "pausing", "resuming"])


async def test_operator_pauses_when_the_record_expires(
        kmock, settings, assert_logs, looptime, record_expired, peering_resource, peering_namespace):
    settings.peering.lifetime = 60
    kmock['patch'] << 503

    async with running_keepalive(settings=settings, record_expired=record_expired,
                                 resource=peering_resource, namespace=peering_namespace):
        await record_expired.wait_for(True)
        assert looptime == 60

        # It keeps trying while paused, so that it could resume once the API recovers.
        requests_till_pause = len(kmock)
        await asyncio.sleep(5)
        assert record_expired.is_on()
        assert len(kmock) > requests_till_pause

    assert_logs([
        r"Keeping the peering alive (in 'ns'|cluster-wide) failed; will retry in 1 second",
        r"Keeping the peering alive (in 'ns'|cluster-wide) did not succeed within "
        r"the peering lifetime; pausing the operator",
    ], prohibited=["resuming"])


async def test_hanging_update_is_cut_at_expiry_and_resumed_on_renewal(
        kmock, settings, assert_logs, looptime, record_expired, peering_resource, peering_namespace):
    settings.peering.lifetime = 60
    loop = asyncio.get_running_loop()
    start = loop.time()

    async def respond():
        if loop.time() - start < 60:
            await asyncio.sleep(1000)  # longer than the lifetime
        return {}

    kmock['patch'] << respond

    async with running_keepalive(settings=settings, record_expired=record_expired,
                                 resource=peering_resource, namespace=peering_namespace):
        await record_expired.wait_for(True)
        assert looptime == 60

        await record_expired.wait_for(False)
        assert looptime == 61  # the retry after 1 second

    assert_logs([
        r"Keeping the peering alive (in 'ns'|cluster-wide) did not succeed within "
        r"the peering lifetime; pausing the operator",
        r"Keeping the peering alive (in 'ns'|cluster-wide) has recovered; resuming",
    ])


async def test_slow_update_is_not_cut_while_paused(
        kmock, settings, assert_logs, looptime, record_expired, peering_resource, peering_namespace):
    settings.peering.lifetime = 60

    async def slow_success():
        await asyncio.sleep(180)  # longer than the lifetime
        return {}

    # Failures at 0s…59s; then slow successes.
    kmock['patch'][:60] << 503
    kmock['patch'] << slow_success

    async with running_keepalive(settings=settings, record_expired=record_expired,
                                 resource=peering_resource, namespace=peering_namespace):
        await record_expired.wait_for(True)
        assert looptime == 60

        await record_expired.wait_for(False)
        assert looptime == 241  # the retry after 1 second, then the slow update of 180 seconds

    assert_logs([
        r"Keeping the peering alive (in 'ns'|cluster-wide) did not succeed within "
        r"the peering lifetime; pausing the operator",
        r"Keeping the peering alive (in 'ns'|cluster-wide) has recovered; resuming",
    ])


async def test_expiry_is_counted_from_the_start_of_the_last_successful_update(
        kmock, settings, assert_logs, looptime, record_expired, peering_resource, peering_namespace):
    settings.peering.lifetime = 60

    async def slow_success():
        await asyncio.sleep(4)
        return {}

    # Failures at 0s, 1s, 2s; a slow success from 3s till 7s; failures from then on.
    kmock['patch'][:3] << 503
    kmock['patch'][:4] << slow_success  # the 4th, as indexes are per filter
    kmock['patch'] << 503

    async with running_keepalive(settings=settings, record_expired=record_expired,
                                 resource=peering_resource, namespace=peering_namespace):
        await record_expired.wait_for(True)

        # Neither 60 (counted from the start) nor 67 (counted from the end of the slow update).
        assert looptime == 63  # lifetime + 3 seconds for the initial failed attempts

    assert_logs([
        r"Keeping the peering alive (in 'ns'|cluster-wide) failed; will retry in 1 second",
        r"Keeping the peering alive (in 'ns'|cluster-wide) did not succeed within "
        r"the peering lifetime; pausing the operator",
    ], prohibited=["resuming"])
