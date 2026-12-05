"""
Whole-operator tests for safe peering keep-alive recovery.

The API is simulated with temporary outages. Event handling must continue during
a short outage while the record is safely alive, pause before the record can
expire during a longer outage, and resume after renewal.
"""
import asyncio
import contextlib
import datetime
import logging

import pytest
from kmock import Response

import kopf
from kopf._cogs.structs.credentials import ConnectionInfo, Vault, VaultKey
from kopf._cogs.structs.references import Resource

EXAMPLES = Resource('kopf.dev', 'v1', 'kopfexamples', namespaced=True)
PEERINGS = Resource('kopf.dev', 'v1', 'clusterkopfpeerings', namespaced=False)


@pytest.fixture()
def vault(kmock):
    return Vault({VaultKey('fixture'): ConnectionInfo(server=str(kmock.url))})


@pytest.fixture(autouse=True)
def api_resources(kmock, settings):
    settings.scanning.disabled = True
    settings.process.ultimate_exiting_timeout = None
    kmock.resources['v1/namespaces'] = {}
    kmock.resources['v1/events'] = {}
    kmock.resources['apiextensions.k8s.io/v1/customresourcedefinitions'] = {}
    kmock.resources['kopf.dev/v1/kopfexamples'] = {}
    kmock.resources['kopf.dev/v1/clusterkopfpeerings'] = {}
    for key in [
        'v1/namespaces',
        'v1/events',
        'apiextensions.k8s.io/v1/customresourcedefinitions',
        'kopf.dev/v1/kopfexamples',
        'kopf.dev/v1/clusterkopfpeerings',
    ]:
        kmock.resources[key].verbs = {'get', 'list', 'watch', 'patch', 'create', 'delete'}
    kmock.resources['kopf.dev/v1/kopfexamples'].kind = 'KopfExample'
    kmock.resources['kopf.dev/v1/kopfexamples'].namespaced = True
    kmock.resources['kopf.dev/v1/clusterkopfpeerings'].kind = 'ClusterKopfPeering'
    kmock.resources['kopf.dev/v1/clusterkopfpeerings'].namespaced = False


@pytest.fixture()
def run_operator(registry, settings, vault):
    @contextlib.asynccontextmanager
    async def running():
        stop_flag = asyncio.Event()
        task = asyncio.create_task(kopf.operator(
            registry=registry,
            settings=settings,
            vault=vault,
            standalone=False,
            clusterwide=True,
            stop_flag=stop_flag,
        ))
        try:
            yield task
        finally:
            stop_flag.set()
            await asyncio.wait([task], timeout=30)
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            await vault.close()

    return running


async def wait_for(condition, *, kmock, timeout: float = 60):
    deadline = asyncio.get_running_loop().time() + timeout
    while not condition():
        assert len(kmock) < 500, "The operator is hammering the API server."
        assert asyncio.get_running_loop().time() < deadline, "The condition was never met."
        await asyncio.sleep(0.1)


def outage(*, begin: float, end: float, status: int = 503, headers: dict[str, str] | None = None):
    def serve():
        now = asyncio.get_running_loop().time()
        if begin <= now < end:
            return Response(status=status, headers=headers, payload={
                'kind': 'Status',
                'code': status,
                'reason': 'Temporary',
                'message': 'Outage.',
            })
        raise NotImplementedError

    return serve


async def create_peering(kmock) -> None:
    await kmock.post(
        '/apis/kopf.dev/v1/clusterkopfpeerings',
        json={'metadata': {'name': 'default'}},
    )


async def sleep_until(when: float) -> None:
    await asyncio.sleep(when - asyncio.get_running_loop().time())


async def test_short_peering_outage_does_not_pause_event_handling(
        kmock, mocker, settings, registry, run_operator, caplog):
    seen: list[str] = []
    mocker.patch('random.randint', return_value=50)
    settings.peering.lifetime = 60
    settings.watching.reconnect_backoff = 5
    settings.networking.error_backoffs = []

    @kopf.on.event('kopf.dev', 'v1', 'kopfexamples', registry=registry)
    def fn(event, **_):
        seen.append(event['object']['metadata']['name'])

    await create_peering(kmock)
    t0 = asyncio.get_running_loop().time()
    kmock['patch', PEERINGS] << outage(begin=t0 + 29, end=t0 + 40)

    with caplog.at_level(logging.DEBUG):
        async with run_operator() as task:
            await sleep_until(t0 + 33)
            await kmock.post(
                '/apis/kopf.dev/v1/namespaces/ns/kopfexamples',
                json={'metadata': {'name': 'during-short-outage', 'namespace': 'ns'}},
            )
            await wait_for(
                lambda: 'during-short-outage' in seen or task.done(),
                kmock=kmock,
                timeout=15,
            )
            running = not task.done()

    assert running
    assert 'during-short-outage' in seen
    assert not any('pausing the operator' in rec.getMessage() for rec in caplog.records)


async def test_long_peering_outage_pauses_before_expiry_and_recovers(
        kmock, mocker, settings, registry, run_operator, caplog):
    seen: list[str] = []
    mocker.patch('random.randint', return_value=50)
    settings.peering.lifetime = 60
    settings.watching.reconnect_backoff = 5
    settings.networking.error_backoffs = []

    @kopf.on.event('kopf.dev', 'v1', 'kopfexamples', registry=registry)
    def fn(event, **_):
        seen.append(event['object']['metadata']['name'])

    await create_peering(kmock)
    t0 = asyncio.get_running_loop().time()
    kmock['patch', PEERINGS] << outage(begin=t0 + 29, end=t0 + 80)

    with caplog.at_level(logging.DEBUG):
        async with run_operator() as task:
            await sleep_until(t0 + 55)  # after the 50-second safety deadline
            await kmock.post(
                '/apis/kopf.dev/v1/namespaces/ns/kopfexamples',
                json={'metadata': {'name': 'during-long-outage', 'namespace': 'ns'}},
            )
            await sleep_until(t0 + 70)
            seen_during_outage = list(seen)
            running_during_outage = not task.done()

            await wait_for(
                lambda: 'during-long-outage' in seen or task.done(),
                kmock=kmock,
                timeout=40,
            )
            running_after_recovery = not task.done()

    assert running_during_outage and running_after_recovery
    assert 'during-long-outage' not in seen_during_outage
    assert 'during-long-outage' in seen
    assert any('pausing in' in rec.getMessage() and 'and retrying in' in rec.getMessage()
               for rec in caplog.records)
    assert any('has recovered; resuming' in rec.getMessage() for rec in caplog.records)


async def test_continuous_forbidden_errors_pause_and_recover_without_restarting_the_keepalive(
        kmock, mocker, settings, registry, run_operator, caplog):
    # E.g. during a cluster upgrade. Without request retries, every 403 reaches the keep-alive.
    seen: list[str] = []
    mocker.patch('random.randint', return_value=50)
    settings.peering.lifetime = 60
    settings.watching.reconnect_backoff = 5
    settings.networking.error_backoffs = []

    @kopf.on.event('kopf.dev', 'v1', 'kopfexamples', registry=registry)
    def fn(event, **_):
        seen.append(event['object']['metadata']['name'])

    await create_peering(kmock)
    t0 = asyncio.get_running_loop().time()
    kmock['patch', PEERINGS] << outage(begin=t0 + 29, end=t0 + 80, status=403)

    with caplog.at_level(logging.DEBUG):
        async with run_operator() as task:
            await sleep_until(t0 + 55)  # after the 50-second safety deadline
            await kmock.post(
                '/apis/kopf.dev/v1/namespaces/ns/kopfexamples',
                json={'metadata': {'name': 'during-forbidden', 'namespace': 'ns'}},
            )
            await sleep_until(t0 + 70)
            seen_during_outage = list(seen)
            running_during_outage = not task.done()

            await wait_for(
                lambda: 'during-forbidden' in seen or task.done(),
                kmock=kmock,
                timeout=40,
            )
            running_after_recovery = not task.done()

    messages = [rec.getMessage() for rec in caplog.records]
    assert running_during_outage and running_after_recovery
    assert 'during-forbidden' not in seen_during_outage
    assert 'during-forbidden' in seen
    assert any('Forbidden' in m or '403' in m for m in messages if 'Keep-alive' in m)
    assert not any('keep-alive' in m and 'ended' in m for m in messages)  # retried in place


async def test_long_retry_after_in_a_paused_request_is_cut_at_its_own_deadline(
        kmock, mocker, settings, registry, run_operator, caplog):
    # The request's own retry obeys the server's Retry-After. While paused, the attempt is cut
    # at its own deadline anyway, so a fresh record is written as soon as the API recovers.
    seen: list[str] = []
    mocker.patch('random.randint', return_value=50)
    settings.peering.lifetime = 60
    settings.watching.reconnect_backoff = 5
    settings.networking.error_backoffs = [1]

    @kopf.on.event('kopf.dev', 'v1', 'kopfexamples', registry=registry)
    def fn(event, **_):
        seen.append(event['object']['metadata']['name'])

    await create_peering(kmock)
    loop = asyncio.get_running_loop()
    t0 = loop.time()
    wall_t0 = datetime.datetime(2020, 1, 1, tzinfo=datetime.UTC)
    # Keep the timestamps in the real PATCH payloads in step with the virtual timeouts.
    clock = mocker.patch('kopf._core.engines.peering.datetime', wraps=datetime)
    clock.datetime.now.side_effect = lambda tz: wall_t0 + datetime.timedelta(seconds=loop.time() - t0)
    kmock['patch', PEERINGS] << outage(begin=t0 + 29, end=t0 + 80, status=429,
                                       headers={'Retry-After': '120'})

    with caplog.at_level(logging.DEBUG):
        async with run_operator() as task:
            await sleep_until(t0 + 55)  # paused: after the 50-second safety deadline
            await kmock.post(
                '/apis/kopf.dev/v1/namespaces/ns/kopfexamples',
                json={'metadata': {'name': 'during-retry-after', 'namespace': 'ns'}},
            )
            await sleep_until(t0 + 100)
            seen_before_the_cut = list(seen)

            # The paused attempt starts at ~51 and is cut at ~101; the next one succeeds.
            await sleep_until(t0 + 115)
            seen_after_the_cut = list(seen)
            running = not task.done()

    lastseen = [
        datetime.datetime.fromisoformat(record['lastseen'])
        for request in kmock['patch', PEERINGS]
        for record in request.data['status'].values()
        if record is not None  # The shutdown PATCH removes the record.
    ]
    assert running
    assert 'during-retry-after' not in seen_before_the_cut
    assert 'during-retry-after' in seen_after_the_cut
    # Initial write, active renewal, paused attempt, and the fresh write after its timeout.
    assert [(stamp - lastseen[0]).total_seconds() for stamp in lastseen] == [0, 30, 51, 103]


async def test_expiry_pause_cancels_a_watch_waiting_for_response_headers(
        kmock, mocker, settings, registry, run_operator):
    seen: list[str] = []
    mocker.patch('random.randint', return_value=50)
    settings.peering.lifetime = 60
    settings.watching.reconnect_backoff = 5
    settings.networking.error_backoffs = []

    @kopf.on.event('kopf.dev', 'v1', 'kopfexamples', registry=registry)
    def fn(event, **_):
        seen.append(event['object']['metadata']['name'])

    await create_peering(kmock)
    t0 = asyncio.get_running_loop().time()
    kmock['watch', EXAMPLES] << (lambda: asyncio.sleep(3600),)
    kmock['patch', PEERINGS] << outage(begin=t0 + 29, end=t0 + 80)

    async with run_operator() as task:
        await sleep_until(t0 + 20)
        await kmock.post(
            '/apis/kopf.dev/v1/namespaces/ns/kopfexamples',
            json={'metadata': {'name': 'waiting', 'namespace': 'ns'}},
        )
        await sleep_until(t0 + 49)
        assert seen == []

        await wait_for(lambda: 'waiting' in seen or task.done(), kmock=kmock, timeout=50)
        running = not task.done()

    assert running
    assert 'waiting' in seen
    assert len(kmock['watch', EXAMPLES]) == 2
