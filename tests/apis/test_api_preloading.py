"""
These tests cover the preloading of the response bodies inside the retrying cycle.

A slow body is simulated by a stream with an empty first chunk and a pause after it:
the status and headers come immediately, the body itself comes a few seconds later.
So, the time when the request returns shows whether the body was preloaded or not.
A read timeout in the middle of such a body shows whether its errors are retried.

A corrupted body is simulated by declaring a gzip encoding for a non-gzipped body:
the status and headers are parsed fine, but the body fails when read and decoded.
"""
import asyncio

import aiohttp
import pytest

from kopf._cogs.clients.api import delete, get, patch, post, request, stream

pytestmark = pytest.mark.usefixtures('fake_vault')


async def test_preloading_reads_the_body_inside_the_request(
        kmock, settings, logger, looptime):
    kmock['/url'] << (b"", lambda: asyncio.sleep(5), {"a": 1})

    response = await request('get', '/url', settings=settings, logger=logger, preload=True)

    assert looptime == 5
    async with response:  # only when dealing with raw responses not via wrappers
        assert response.content.at_eof()
        assert await response.read() == b'{"a": 1}\n'
    assert looptime == 5  # no extra reading


@pytest.mark.parametrize('kwargs', [
    pytest.param({}, id='default'),
    pytest.param({'preload': False}, id='explicit'),
])
async def test_preloading_is_disabled(
        kmock, settings, logger, looptime, kwargs):
    kmock['/url'] << (b"", lambda: asyncio.sleep(5), {"a": 1})

    response = await request('get', '/url', settings=settings, logger=logger, **kwargs)

    assert looptime == 0
    async with response:  # only when dealing with raw responses not via wrappers
        assert not response.content.at_eof()
        assert await response.read() == b'{"a": 1}\n'
    assert looptime == 5  # read by the caller


async def test_preloaded_read_errors_are_retried(
        kmock, settings, logger, looptime):
    kmock['/url'][:1] << (b"", lambda: asyncio.sleep(5), {"a": 1})
    kmock['/url'] << {"c": 3}
    settings.networking.request_timeout = 1
    settings.networking.error_backoffs = [10]

    response = await request('get', '/url', settings=settings, logger=logger, preload=True)

    async with response:  # only when dealing with raw responses not via wrappers
        assert await response.json() == {"c": 3}

    assert len(kmock) == 2
    assert looptime == 1 + 10  # the read timeout + the backoff


async def test_unpreloaded_read_errors_are_not_retried(
        kmock, settings, logger, looptime):
    kmock['/url'][:1] << (b"", lambda: asyncio.sleep(5), {"a": 1})
    kmock['/url'] << {"c": 3}
    settings.networking.request_timeout = 1
    settings.networking.error_backoffs = [10]

    response = await request('get', '/url', settings=settings, logger=logger, preload=False)

    assert looptime == 0
    async with response:  # only when dealing with raw responses not via wrappers
        with pytest.raises(TimeoutError):
            await response.read()
    assert len(kmock) == 1
    assert looptime == 1  # the read timeout, no backoff


@pytest.mark.parametrize('status', [200, 400])
async def test_preloaded_payload_errors_are_retried(
        kmock, settings, logger, looptime, status):
    gzip = kmock.headers({'Content-Encoding': 'gzip'})  # but not gzipped: a corrupted body
    kmock['/url'][:1] << status << gzip << b'{"a": 1}'
    kmock['/url'] << {"c": 3}
    settings.networking.error_backoffs = [10]

    response = await request('get', '/url', settings=settings, logger=logger, preload=True)

    async with response:
        assert await response.json() == {"c": 3}

    assert len(kmock) == 2
    assert looptime == 10  # the backoff only


async def test_unpreloaded_payload_errors_in_regular_responses_are_not_retried(
        kmock, settings, logger, looptime):
    gzip = kmock.headers({'Content-Encoding': 'gzip'})  # but not gzipped: a corrupted body
    kmock['/url'][:1] << gzip << b'{"a": 1}'
    kmock['/url'] << {"c": 3}
    settings.networking.error_backoffs = [10]

    response = await request('get', '/url', settings=settings, logger=logger, preload=False)

    async with response:
        with pytest.raises(aiohttp.ClientPayloadError):
            await response.read()
    assert len(kmock) == 1
    assert looptime == 0  # no backoff


async def test_unpreloaded_payload_errors_in_error_responses_are_not_retried(
        kmock, settings, logger, looptime):
    gzip = kmock.headers({'Content-Encoding': 'gzip'})  # but not gzipped: a corrupted body
    kmock['/url'][:1] << 400 << gzip << b'{"a": 1}'
    kmock['/url'] << {"c": 3}
    settings.networking.error_backoffs = [10]

    with pytest.raises(aiohttp.ClientPayloadError):
        await request('get', '/url', settings=settings, logger=logger, preload=False)

    assert len(kmock) == 1
    assert looptime == 0  # no backoff


@pytest.mark.parametrize('fn, kwargs', [
    pytest.param(get, {}, id='get-by-default'),
    pytest.param(post, {'idempotent': True}, id='post-explicitly'),
    pytest.param(patch, {'idempotent': True}, id='patch-explicitly'),
    pytest.param(delete, {'idempotent': True}, id='delete-explicitly'),
])
async def test_idempotent_requests_retry_the_read_errors(
        kmock, settings, logger, looptime, fn, kwargs):
    json = kmock.headers({'Content-Type': 'application/json'})
    kmock['/url'][:1] << json << (b"", lambda: asyncio.sleep(5), {"a": 1})
    kmock['/url'] << {"c": 3}
    settings.networking.request_timeout = 1
    settings.networking.error_backoffs = [10]

    result = await fn('/url', settings=settings, logger=logger, **kwargs)

    assert result == {"c": 3}
    assert len(kmock) == 2
    assert looptime == 1 + 10  # the read timeout + the backoff


@pytest.mark.parametrize('fn, kwargs', [
    pytest.param(get, {'idempotent': False}, id='get-explicitly'),
    pytest.param(post, {}, id='post-by-default'),
    pytest.param(patch, {}, id='patch-by-default'),
    pytest.param(delete, {}, id='delete-by-default'),
])
async def test_nonidempotent_requests_escalate_the_read_errors(
        kmock, settings, logger, looptime, fn, kwargs):
    json = kmock.headers({'Content-Type': 'application/json'})
    kmock['/url'][:1] << json << (b"", lambda: asyncio.sleep(5), {"a": 1})
    kmock['/url'] << {"c": 3}
    settings.networking.request_timeout = 1
    settings.networking.error_backoffs = [10]

    with pytest.raises(TimeoutError):
        await fn('/url', settings=settings, logger=logger, **kwargs)

    assert len(kmock) == 1  # not repeated, though the operation was performed
    assert looptime == 1  # the read timeout, no backoff


async def test_streams_are_not_preloaded(
        kmock, settings, logger, looptime):
    kmock['/url'] << ({"a": 1}, lambda: asyncio.sleep(5), {"b": 2})

    items_at = []
    async for item in stream('/url', settings=settings, logger=logger):
        items_at.append((float(looptime), item))

    # With preloading enabled, this stream here would be empty (drained by preloading).
    assert items_at == [(0, {"a": 1}), (5, {"b": 2})]
