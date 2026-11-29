"""
Whole-operator tests for safe peering keep-alive recovery.

The API is simulated with temporary outages. Event handling must continue during
a short outage while the record is safely alive, pause before the record can
expire during a longer outage, and resume after renewal.
"""
import asyncio
import contextlib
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


def outage(*, begin: float, end: float):
    def serve():
        now = asyncio.get_running_loop().time()
        if begin <= now < end:
            return Response(status=503, payload={
                'kind': 'Status',
                'code': 503,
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
