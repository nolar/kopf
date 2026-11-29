"""
Whole-operator tests: temporary API errors must not stop the operator early.

These tests run the real operator (``kopf.operator()``) against the simulated API server
and let the server fail the way a real one does. They show what an operator does during
the outage and after it, not what the individual functions return.

The operator keeps running through temporary errors. It stops only when it cannot recover,
such as on authorization errors.
"""
import asyncio
import contextlib
import datetime
import email.utils
import logging

import pytest
from kmock import Response

import kopf
from kopf._cogs.clients import errors, watching
from kopf._cogs.structs.credentials import ConnectionInfo, Vault, VaultKey
from kopf._cogs.structs.references import Resource

EXAMPLES = Resource('kopf.dev', 'v1', 'kopfexamples', namespaced=True)


@pytest.fixture()
def vault(kmock):
    return Vault({VaultKey('fixture'): ConnectionInfo(server=str(kmock.url))})


@pytest.fixture(autouse=True)
def api_resources(kmock, settings):
    settings.scanning.disabled = True  # the discovered resources do not change in these tests
    settings.process.ultimate_exiting_timeout = None  # never SIGKILL the test process
    kmock.resources['v1/namespaces'] = {}
    kmock.resources['v1/events'] = {}
    kmock.resources['apiextensions.k8s.io/v1/customresourcedefinitions'] = {}
    kmock.resources['kopf.dev/v1/kopfexamples'] = {}
    kmock.resources['kopf.dev/v1/clusterkopfpeerings'] = {}
    for key in ['v1/namespaces', 'v1/events', 'apiextensions.k8s.io/v1/customresourcedefinitions',
                'kopf.dev/v1/kopfexamples', 'kopf.dev/v1/clusterkopfpeerings']:
        kmock.resources[key].verbs = {'get', 'list', 'watch', 'patch', 'create', 'delete'}
    kmock.resources['kopf.dev/v1/kopfexamples'].kind = 'KopfExample'
    kmock.resources['kopf.dev/v1/kopfexamples'].namespaced = True
    kmock.resources['kopf.dev/v1/clusterkopfpeerings'].kind = 'ClusterKopfPeering'
    kmock.resources['kopf.dev/v1/clusterkopfpeerings'].namespaced = False


@pytest.fixture()
def run_operator(registry, settings, vault):
    """Return an async context manager that runs the operator in the background."""

    @contextlib.asynccontextmanager
    async def running(standalone: bool = True):
        stop_flag = asyncio.Event()
        task = asyncio.create_task(kopf.operator(
            registry=registry, settings=settings, vault=vault,
            standalone=standalone, clusterwide=True, stop_flag=stop_flag))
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
    """Poll for a condition on the virtual clock, so that real I/O gets time to proceed."""
    deadline = asyncio.get_running_loop().time() + timeout
    while not condition():
        assert len(kmock) < 300, "The operator is hammering the API server."
        assert asyncio.get_running_loop().time() < deadline, "The condition was never met."
        await asyncio.sleep(0.1)


def once(payload, *, times: list[float] | None = None):
    """
    Serve the payload to the first matching request only.

    Later requests go to the next reaction, i.e. to the simulated API server itself.
    The loop time of every request is appended to ``times`` (if given).
    """
    served = False

    def serve():
        nonlocal served
        if times is not None:
            times.append(asyncio.get_running_loop().time())
        if served:
            return StopIteration  # kmock: "this reaction does not apply", try the next one
        served = True
        return payload

    return serve


HTTP_DATE = object()  # a marker: the Retry-After header is an HTTP date, built in the test


def http_date(seconds_ahead: int) -> str:
    when = datetime.datetime.now(datetime.UTC) + datetime.timedelta(seconds=seconds_ahead)
    return email.utils.format_datetime(when, usegmt=True)


@pytest.mark.parametrize('code', [404, 429, 503])
async def test_watch_continues_after_an_error_event_in_the_stream(
        kmock, registry, run_operator, looptime, caplog, code):
    seen: list[str] = []

    @kopf.on.event('kopf.dev', 'v1', 'kopfexamples', registry=registry)
    def fn(event, **_):
        seen.append(event['object']['metadata']['name'])

    kmock['watch', EXAMPLES] << once((
        {'type': 'ADDED', 'object': {'metadata': {'name': 'before', 'namespace': 'ns',
                                                  'resourceVersion': '101'}}},
        {'type': 'ERROR', 'object': {'kind': 'Status', 'code': code, 'reason': 'Temporary',
                                     'message': 'Temporarily unavailable.'}},
    ))

    with caplog.at_level(logging.DEBUG):
        async with run_operator() as task:
            await wait_for(lambda: len(kmock['watch', EXAMPLES]) >= 2 or task.done(), kmock=kmock)
            await asyncio.sleep(1)
            await kmock.post('/apis/kopf.dev/v1/namespaces/ns/kopfexamples',
                             json={'metadata': {'name': 'after', 'namespace': 'ns'}})
            await wait_for(lambda: 'after' in seen or task.done(), kmock=kmock)
            running = not task.done()

    assert running  # the operator did not stop
    assert seen == ['before', 'after']
    assert len(kmock['list', EXAMPLES]) == 1  # no new listing: the stream resumes where it was
    assert len(kmock['watch', EXAMPLES]) == 2
    assert kmock['watch', EXAMPLES][1].params['resourceVersion'] == '101'
    assert any('failed; reconnecting' in rec.getMessage() for rec in caplog.records)
    assert not [rec for rec in caplog.records if rec.levelno >= logging.ERROR]


@pytest.mark.parametrize('status', [429, 503])
@pytest.mark.parametrize('headers, details, expected', [
    pytest.param({'Retry-After': '30'}, {}, 30, id='seconds'),
    pytest.param(HTTP_DATE, {}, 30, id='http-date'),
    pytest.param({}, {'retryAfterSeconds': 30}, 30, id='status-details'),
])
async def test_retry_after_of_a_failed_watch_request_is_obeyed(
        kmock, registry, run_operator, looptime, status, headers, details, expected):
    times: list[float] = []
    if headers is HTTP_DATE:  # built now, not at collection, so that the 30 s are not used up
        headers = {'Retry-After': http_date(expected)}

    @kopf.on.event('kopf.dev', 'v1', 'kopfexamples', registry=registry)
    def fn(**_):
        pass

    kmock['watch', EXAMPLES] << once(Response(
        status=status, headers=headers,
        payload={'kind': 'Status', 'code': status, 'reason': 'Temporary', 'details': details},
    ), times=times)

    async with run_operator() as task:
        await wait_for(lambda: len(times) >= 2 or task.done(), kmock=kmock, timeout=1000)
        running = not task.done()

    assert running  # the operator did not stop
    assert expected - 1 <= times[1] - times[0] <= expected + 1


@pytest.mark.parametrize('code', [429, 503])
@pytest.mark.parametrize('requested, max_retry_after, expected', [
    pytest.param(30, 300, 30, id='below-the-limit'),
    pytest.param(99999, 300, 300, id='default-limit'),
    pytest.param(99999, 60, 60, id='lower-limit'),
])
async def test_retry_after_in_an_error_event_is_obeyed_up_to_configured_limit(
        kmock, settings, registry, run_operator, looptime,
        code, requested, max_retry_after, expected):
    times: list[float] = []

    @kopf.on.event('kopf.dev', 'v1', 'kopfexamples', registry=registry)
    def fn(**_):
        pass

    kmock['watch', EXAMPLES] << once((
        {'type': 'ERROR', 'object': {'kind': 'Status', 'code': code, 'reason': 'Temporary',
                                     'details': {'retryAfterSeconds': requested}}},
    ), times=times)
    settings.networking.max_retry_after = max_retry_after

    async with run_operator() as task:
        await wait_for(lambda: len(times) >= 2 or task.done(), kmock=kmock, timeout=1000)
        running = not task.done()

    assert running  # the operator did not stop
    assert expected - 1 <= times[1] - times[0] <= expected + 1


@pytest.mark.parametrize('where', ['in-stream', 'http-response'])
async def test_authorization_errors_of_a_watch_stop_the_operator(
        kmock, settings, registry, run_operator, looptime, where):
    settings.networking.error_backoffs = []  # no retries inside the request

    @kopf.on.event('kopf.dev', 'v1', 'kopfexamples', registry=registry)
    def fn(**_):
        pass

    status = {'kind': 'Status', 'code': 403, 'reason': 'Forbidden', 'message': 'Forbidden.'}
    kmock['watch', EXAMPLES] << once(
        ({'type': 'ERROR', 'object': status},) if where == 'in-stream' else
        Response(status=403, payload=status)
    )

    async with run_operator() as task:
        await wait_for(task.done, kmock=kmock, timeout=100)

    assert task.done()  # the restart with fresh credentials is the only way to recover
    expected = watching.WatchingError if where == 'in-stream' else errors.APIForbiddenError
    assert isinstance(task.exception(), expected)
    assert len(kmock['watch', EXAMPLES]) == 1


async def test_http_retry_after_longer_than_the_inactivity_timeout_is_cut_short(
        kmock, settings, registry, run_operator, looptime, caplog):
    """
    A known limit, pinned on purpose: the watch reconnects when the inactivity timer fires.

    The server asks to wait for more than a day. The request's own retries obey it up to the
    configured maximum, but the wait runs inside the request, which is inside the inactivity
    timer, so the timer fires first and the watch reconnects after
    ``settings.watching.inactivity_timeout`` seconds. The rest of the Retry-After is not waited.
    For in-stream error events, the reconnect loop obeys the configured maximum
    (see ``test_retry_after_in_an_error_event_is_obeyed_up_to_configured_limit``).

    If the limit is lifted, this test must change together with the fix.
    """
    times: list[float] = []

    @kopf.on.event('kopf.dev', 'v1', 'kopfexamples', registry=registry)
    def fn(**_):
        pass

    kmock['watch', EXAMPLES] << once(Response(
        status=503, headers={'Retry-After': '99999'},
        payload={'kind': 'Status', 'code': 503, 'reason': 'Temporary', 'message': 'Outage.'},
    ), times=times)

    with caplog.at_level(logging.DEBUG):
        async with run_operator() as task:
            await wait_for(lambda: len(times) >= 2 or task.done(), kmock=kmock, timeout=1000)
            running = not task.done()

    assert running  # the operator did not stop
    assert times[1] - times[0] == pytest.approx(settings.watching.inactivity_timeout, abs=1)
    assert any('is inactive, reconnecting' in rec.getMessage() for rec in caplog.records)
