import asyncio
import collections.abc
import itertools
import json
import ssl
import urllib.parse
from collections.abc import AsyncGenerator, AsyncIterator, Iterable
from typing import Any

import aiohttp

from kopf._cogs.aiokits import aiotasks
from kopf._cogs.clients import auth, errors
from kopf._cogs.configs import configuration
from kopf._cogs.helpers import typedefs


@auth.authenticated
async def get_default_namespace(
        *,
        context: auth.APIContext | None = None,
) -> str | None:
    if context is None:
        raise RuntimeError("API instance is not injected by the decorator.")
    return context.default_namespace


@auth.authenticated
async def read_sslcert(
        *,
        context: auth.APIContext | None = None,
) -> tuple[str, bytes]:
    if context is None:
        raise RuntimeError("API instance is not injected by the decorator.")

    parsed = urllib.parse.urlparse(context.server)
    host = parsed.hostname or ''  # NB: it cannot be None/empty in our case.
    port = parsed.port or 443
    loop = asyncio.get_running_loop()
    cert = await loop.run_in_executor(None, ssl.get_server_certificate, (host, port))
    return host, cert.encode('ascii')


@auth.authenticated
async def request(
        method: str,
        url: str,  # relative to the server/api root.
        *,
        settings: configuration.OperatorSettings,
        payload: object | None = None,
        headers: dict[str, str] | None = None,
        timeout: aiohttp.ClientTimeout | None = None,
        backoffs: float | Iterable[float] | None = None,
        context: auth.APIContext | None = None,  # injected by the decorator
        logger: typedefs.Logger,
        preload: bool = False,  # read the body inside the retrying cycle: to retry its I/O errors
) -> aiohttp.ClientResponse:
    if context is None:  # for type-checking!
        raise RuntimeError("API instance is not injected by the decorator.")

    if '://' not in url:
        url = context.server.rstrip('/') + '/' + url.lstrip('/')

    if timeout is None:
        timeout = aiohttp.ClientTimeout(
            total=settings.networking.request_timeout,
            sock_connect=settings.networking.connect_timeout,
        )

    effective = backoffs if backoffs is not None else settings.networking.error_backoffs
    effective = effective if isinstance(effective, collections.abc.Iterable) else [effective]
    count = len(effective) + 1 if isinstance(effective, collections.abc.Sized) else None
    backoff: float | None
    for retry, backoff in enumerate(itertools.chain(effective, itertools.repeat(None)), start=1):
        idx = f"#{retry}/{count}" if count is not None else f"#{retry}"
        what = f"{method.upper()} {url}"
        try:
            if retry > 1:
                logger.debug(f"Request attempt {idx}: {what}")

            response = await context.session.request(
                method=method,
                url=url,
                json=payload,
                headers=headers,
                timeout=timeout,
            )
            await errors.check_response(response)  # but do not parse it!

            # We want to catch & retry (sometimes) corrupted/incomplete response or read timeouts.
            # For this, preload the response inside the retrying cycle, not outside in e.g. patch().
            # But only for idempotent requests: otherwise, the operation is already performed
            # (the status is 2xx), and repeating it can cause side effects, e.g. duplicates.
            if preload:
                try:
                    await response.read()
                except BaseException:  # including CancelledError from asyncio.timeout()
                    response.close()
                    raise

        # aiohttp raises a generic error if the session/transport is closed, so we try to guess.
        # NB: "session closed" will reset the retry counter and do the full cycle with the new creds.
        except RuntimeError as e:
            if context.session.closed:
                # TODO: find a way to gracefully replace the active session in the existing context,
                #       so that all ongoing requests would switch to the new session & credentials.
                logger.error(f"Request attempt {idx} failed; TCP closed; will re-authenticate: {what}")
                raise errors.APISessionClosed("Session is closed.") from e
            raise

        # During k8s upgrades, API might throw 403 Forbidden. Use retries for this error as well.
        except (aiohttp.ClientConnectionError, aiohttp.ClientPayloadError, errors.APIServerError,
                TimeoutError, errors.APIForbiddenError, errors.APITooManyRequestsError) as e:

            # Truncated/corrupted bodies are retried only for idempotent requests: otherwise,
            # the operation might have been performed and repeating it can cause side effects.
            if isinstance(e, aiohttp.ClientPayloadError) and not preload:
                raise

            # If we are asked to retry later, do so, and obey the requested backoff.
            if isinstance(e, errors.APIError):
                retry_after = e.retry_after
                if retry_after is not None and backoff is not None:
                    adjusted_backoff = errors.get_retry_delay(
                        backoff=backoff,
                        retry_after=retry_after,
                        enforce_retry_after=settings.networking.enforce_retry_after,
                        min_retry_after=settings.networking.min_retry_after,
                        max_retry_after=settings.networking.max_retry_after,
                    )
                    if settings.networking.enforce_retry_after or adjusted_backoff != backoff:
                        logger.debug(f"Overriding the backoff {backoff}s "
                                     f"with the retry-after {adjusted_backoff}s "
                                     f"from the server: {what}")
                    backoff = adjusted_backoff

            if '[SSL: APPLICATION_DATA_AFTER_CLOSE_NOTIFY]' in str(e):  # for ClientOSError
                logger.error(f"Request attempt {idx} failed; SSL closed; will re-authenticate: {what}")
                raise errors.APISessionClosed("SSL data stream is closed.") from e
            elif backoff is None:  # the last or the only attempt.
                logger.error(f"Request attempt {idx} failed; escalating: {what} -> {e!r}")
                raise
            else:
                logger.error(f"Request attempt {idx} failed; will retry: {what} -> {e!r}")
                await asyncio.sleep(backoff)  # non-awakable! but still cancellable.
        else:
            if retry > 1:
                logger.debug(f"Request attempt {idx} succeeded: {what}")
            return response

    raise RuntimeError("Broken retryable routine.")  # impossible, but needed for type-checking.


async def get(
        url: str,  # relative to the server/api root.
        *,
        settings: configuration.OperatorSettings,
        payload: object | None = None,
        headers: dict[str, str] | None = None,
        timeout: aiohttp.ClientTimeout | None = None,
        idempotent: bool = True,
        logger: typedefs.Logger,
) -> Any:
    response = await request(
        method='get',
        url=url,
        payload=payload,
        headers=headers,
        timeout=timeout,
        settings=settings,
        logger=logger,
        preload=idempotent,
    )
    async with response:
        return await response.json()


async def post(
        url: str,  # relative to the server/api root.
        *,
        settings: configuration.OperatorSettings,
        payload: object | None = None,
        headers: dict[str, str] | None = None,
        timeout: aiohttp.ClientTimeout | None = None,
        backoffs: float | Iterable[float] | None = None,
        idempotent: bool = False,
        logger: typedefs.Logger,
) -> Any:
    response = await request(
        method='post',
        url=url,
        payload=payload,
        headers=headers,
        timeout=timeout,
        backoffs=backoffs,
        settings=settings,
        logger=logger,
        preload=idempotent,
    )
    async with response:
        return await response.json()


async def patch(
        url: str,  # relative to the server/api root.
        *,
        settings: configuration.OperatorSettings,
        payload: object | None = None,
        headers: dict[str, str] | None = None,
        timeout: aiohttp.ClientTimeout | None = None,
        idempotent: bool = False,
        logger: typedefs.Logger,
) -> Any:
    response = await request(
        method='patch',
        url=url,
        payload=payload,
        headers=headers,
        timeout=timeout,
        settings=settings,
        logger=logger,
        preload=idempotent,
    )
    async with response:
        return await response.json()


async def delete(
        url: str,  # relative to the server/api root.
        *,
        settings: configuration.OperatorSettings,
        payload: object | None = None,
        headers: dict[str, str] | None = None,
        timeout: aiohttp.ClientTimeout | None = None,
        idempotent: bool = False,
        logger: typedefs.Logger,
) -> Any:
    response = await request(
        method='delete',
        url=url,
        payload=payload,
        headers=headers,
        timeout=timeout,
        settings=settings,
        logger=logger,
        preload=idempotent,
    )
    async with response:
        return await response.json()


async def stream(
        url: str,  # relative to the server/api root.
        *,
        settings: configuration.OperatorSettings,
        payload: object | None = None,
        headers: dict[str, str] | None = None,
        timeout: aiohttp.ClientTimeout | None = None,
        stopper: aiotasks.Future | None = None,
        logger: typedefs.Logger,
) -> AsyncGenerator[Any, None]:
    # This dirty trickery is for cases when the server thinks too slowly before
    # sending the headers, but the stopper is already set during the initial wait.
    # NB: the task is taken here: the done-callbacks run outside of any task.
    # The callback can be already scheduled when the request finishes, so it is ignored then.
    task = asyncio.current_task()
    assert task is not None  # for type-checkers; this is `async def`, so always in a task.
    requesting = True
    cancelled_by_stopper = False

    def request_cancel_callback(_: aiotasks.Future) -> None:
        nonlocal cancelled_by_stopper
        if requesting:
            cancelled_by_stopper = True
            task.cancel()

    if stopper is not None and not stopper.done():
        stopper.add_done_callback(request_cancel_callback)
    try:
        response = await request(
            method='get',
            url=url,
            payload=payload,
            headers=headers,
            timeout=timeout,
            settings=settings,
            logger=logger,
            preload=False,  # the body is endless; it is read & parsed line by line below
        )
    except asyncio.CancelledError:
        if cancelled_by_stopper and task.uncancel() == 0:
            return
        else:
            raise  # triggered not by the stopper, escalate
    finally:
        requesting = False
        if stopper is not None:
            stopper.remove_done_callback(request_cancel_callback)

    # Do not proceed if managed to avoid the cancellation somehow, but got here.
    if stopper is not None and stopper.done():
        response.close()
        return

    # Once the headers were sent & received, the stopper works slightly differently:
    # it closes the response instead of cancelling the already performed request.
    def response_close_callback(_: aiotasks.Future) -> None:
        response.close()

    if stopper is not None:
        stopper.add_done_callback(response_close_callback)
    try:
        async with response:
            async for line in iter_jsonlines(response.content):
                yield json.loads(line.decode('utf-8'))
    except aiohttp.ClientConnectionError:
        if stopper is not None and stopper.done():
            pass
        else:
            raise  # triggered not by the stopper, escalate
    finally:
        if stopper is not None:
            stopper.remove_done_callback(response_close_callback)


async def iter_jsonlines(
        content: aiohttp.StreamReader,
        chunk_size: int = 1024 * 1024,
) -> AsyncIterator[bytes]:
    """
    Iterate line by line over the response's content.

    Usage:

    .. code-block:: python

        async for line in _iter_lines(response.content):
            pass

    This is an equivalent of:

    .. code-block:: python

        async for line in response.content:
            pass

    Except that the aiohttp's line iteration fails if the accumulated buffer
    length is above 2**17 bytes, i.e. 128 KB (`aiohttp.streams.DEFAULT_LIMIT`
    for the buffer's low-watermark, multiplied by 2 for the high-watermark).
    Kubernetes secrets and other fields can be much longer, up to MBs in length.

    The chunk size of 1MB is an empirical guess for keeping the memory footprint
    reasonably low on a huge number of small lines (limited to 1 MB in total),
    while ensuring the near-instant reads of the huge lines (can be a problem
    with a small chunk size due to too many iterations).

    .. seealso::
        https://github.com/zalando-incubator/kopf/issues/275
    """

    # Minimize the memory footprint by keeping at most 2 copies of a yielded line in memory
    # (in the buffer and as a yielded value), and at most 1 copy of other lines (in the buffer).
    buffer = b''
    async for data in content.iter_chunked(chunk_size):
        buffer += data
        del data

        start = 0
        index = buffer.find(b'\n', start)
        while index >= 0:
            line = buffer[start:index]
            if line:
                yield line
            del line
            start = index + 1
            index = buffer.find(b'\n', start)

        if start > 0:
            buffer = buffer[start:]

    if buffer:
        yield buffer
