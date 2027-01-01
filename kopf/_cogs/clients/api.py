import asyncio
import collections.abc
import json
import ssl
import urllib.parse
from collections.abc import AsyncGenerator, AsyncIterator, Iterable, Iterator
from typing import Any, NamedTuple

import aiohttp

from kopf._cogs.aiokits import aiotasks
from kopf._cogs.clients import auth, errors
from kopf._cogs.configs import configuration
from kopf._cogs.helpers import typedefs

DEFAULT_RETRYABLE_ERRORS = (
    aiohttp.ClientConnectionError,
    errors.APIServerError,
    errors.APITooManyRequestsError,

    # During k8s upgrades, API might throw 403 Forbidden. Use retries for this error as well.
    errors.APIForbiddenError,

    # NB: It is aiohttp's I/O timeout, not the timeout of the request if it is in asyncio.timeout().
    #     That one manifests itself as a cancellation inside the context manager (CancelledError).
    TimeoutError,

    # Connection interrupted halfway, or compressed content corrupted, or other payload corruption.
    # This error is retried only for idempotent requests, raised otherwise (but we catch them all).
    aiohttp.ClientPayloadError,
)


class Attempt(NamedTuple):
    attempt: int  # the number of the attempt; 1 for the first try (not zero!)
    started: float  # not used in math, informational (for tests & debugging)


class Failure(NamedTuple):
    original_backoff: float | None
    adjusted_backoff: float | None
    is_adjusted: bool


# todo: RetryTracker? BackoffTracker?
class Retries(collections.abc.Iterator[Attempt]):
    """
    A state tracker for API attempts & retries & backoffs.

    Useful if there is a need to share the retries/backoffs with proper logging
    and sleeping across multiple attempts with some action in-between, which is
    unrelated to the API client. Example: ``peering.py::keepalive()``.

    Any success resets the state and makes it reusable for following attempts.
    """

    # Persistent configuration as created.
    _backoffs: Iterable[float]
    _errors: tuple[type[Exception], ...]
    _count: int | None  # None means an unsized generator/iterator

    # Dynamic runtime state for every cycle; reset on success.
    _backoffs_iter: Iterator[float]  # reset on every success
    _failure_count: int  # how many attempts have failed (starts with 0)
    _scheduled_at: float | None  # when is the current attempt scheduled; None=asap

    def __init__(
            self,
            backoffs: float | Iterable[float],
            *,
            errors: tuple[type[Exception], ...] = DEFAULT_RETRYABLE_ERRORS,
    ) -> None:
        super().__init__()
        backoffs = backoffs if isinstance(backoffs, collections.abc.Iterable) else [backoffs]
        self._backoffs = backoffs
        self._errors = errors
        self._count = len(backoffs) + 1 if isinstance(backoffs, collections.abc.Sized) else None
        self.mark_success()  # fill the runtime state as if reset anew

    # TODO: it does not move the state forward, so not a real iterator (because infinite).
    #       -> turn this into .attempt and `while retries.can_run():…`
    #           or maybe: `while (attempt := retries.attempt) is not None: …`?
    def __next__(self) -> Attempt:
        now = asyncio.get_running_loop().time()
        return Attempt(attempt=self._failure_count + 1, started=now)

    @property
    def errors(self) -> tuple[type[Exception], ...]:
        """Which errors to retry with this tracker (can vary)."""
        return self._errors

    @property
    def count(self) -> int | None:
        """How many attempts are there, if known; None if unknown/unlimited."""
        return self._count

    def get_presleep(self) -> float | None:
        """
        How long to sleep before the pending retry.

        This is a leftover from the previous attempt's backoff
        that was not used in full and was interrupted (maybe a few times).

        Usually API requests sleep this before trying, but some other routines
        (like peering keep-alive) can sleep it even before trying the request,
        so that they send the freshest payload with ISO timestamps in it.
        """
        # 0.01 threshold is to remove asyncio's possible early wake-ups or floating point errors.
        # The logs like "sleeps 0.00000015s" are useless noise (we also cut to 1-2 decimal digits).
        now = asyncio.get_running_loop().time()
        presleep = self._scheduled_at - now if self._scheduled_at is not None else None
        presleep = None if presleep is None or presleep <= 1e-2 else presleep
        return presleep

    def mark_success(self) -> None:
        """Register an API success. Resets the state of the tracker."""
        # A success resets the whole state to the initial one, making it ready for reuse.
        self._failure_count = 0
        self._scheduled_at = None  # the 1st try goes asap
        self._backoffs_iter = iter(self._backoffs)

    def mark_failure(
            self,
            exc: Exception,
            /,
            enforce_retry_after: bool = False,  # from settings.networking.enforce_retry_after
            min_retry_after: float | None = None,  # from settings.networking.min_retry_after
            max_retry_after: float | None = None,  # from settings.networking.max_retry_after
    ) -> Failure:
        """Register an API failure. Return the backoffs, or None to escalate."""

        # Only retry our declared retryable errors, escalate on unrelated ones.
        if not isinstance(exc, self._errors):
            return Failure(original_backoff=None, adjusted_backoff=None, is_adjusted=False)

        # For N backoffs, there are N+1 attempts. None ensures that the last attempt escalates:
        # [try1, backoff1, try2, backoff2, try3, None] - 2 backoffs, 3 attempts.
        try:
            original_backoff = next(self._backoffs_iter)
        except StopIteration:
            original_backoff = None  # convention: do not backoff, escalate instead

        # If we are asked to retry later, do so, and obey the requested backoff.
        is_adjusted = False
        adjusted_backoff = original_backoff
        if original_backoff is not None and isinstance(exc, errors.APIError):
            if (retry_after := exc.retry_after) is not None:
                if min_retry_after is not None:
                    retry_after = max(0, max(retry_after, min_retry_after))  # never negative
                if max_retry_after is not None:
                    retry_after = max(0, min(retry_after, max_retry_after))  # never negative
                adjusted_backoff = retry_after if enforce_retry_after else max(original_backoff, retry_after)
                is_adjusted = enforce_retry_after or adjusted_backoff != original_backoff

        # Fixate the time of the next retry. In case we backoff for too long and are interrupted
        # during the sleep by e.g. keep-alive deadline timeouts, we still wait until this time.
        # In other words, external interruptions do not break our persisted backoff state.
        now = asyncio.get_running_loop().time()
        self._scheduled_at = None if adjusted_backoff is None else now + adjusted_backoff

        self._failure_count += 1
        return Failure(original_backoff=original_backoff, adjusted_backoff=adjusted_backoff, is_adjusted=is_adjusted)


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
        retries: Retries | None = None,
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

    retries = retries if retries is not None else Retries(settings.networking.error_backoffs)
    for attempt in retries:
        idx = f"#{attempt.attempt}/{retries.count}" if retries.count is not None else f"#{attempt.attempt}"
        what = f"{method.upper()} {url}"
        try:
            presleep = retries.get_presleep()
            if presleep:
                logger.debug(f"Request attempt {idx} waits the remaining {presleep:.1f} seconds "
                             "from the previous backoff.")
                await asyncio.sleep(presleep)

            if 'default/kopfpeerings/default' in url:  # todo: remove; only for debuggin
                if attempt.attempt <= 3: #1..3 fail, 4 succeeds
                    # raise TimeoutError("boo")
                    raise errors.APINotFoundError(status=404, headers={})
                    raise errors.APIServerError(status=511, headers={})
                    # raise errors.APIForbiddenError(status=403, headers={})
            if attempt.attempt > 1:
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

        except retries.errors as e:

            # Truncated/corrupted bodies are retried only for idempotent requests: otherwise,
            # the operation might have been performed and repeating it can cause side effects.
            if isinstance(e, aiohttp.ClientPayloadError) and not preload:
                raise

            # Exclude this re-auth error from backoffs (and failure tracking for that regard).
            if '[SSL: APPLICATION_DATA_AFTER_CLOSE_NOTIFY]' in str(e):  # for ClientOSError
                logger.error(f"Request attempt {idx} failed; SSL closed; will re-authenticate: {what}")
                raise errors.APISessionClosed("SSL data stream is closed.") from e

            # todo: turn it into a context manager, which catches & suppresses the relevant exceptions itself,
            #       ignores & escalates others.
            original_backoff, adjusted_backoff, is_adjusted = retries.mark_failure(
                e,
                enforce_retry_after=settings.networking.enforce_retry_after,
                min_retry_after=settings.networking.min_retry_after,
                max_retry_after=settings.networking.max_retry_after,
            )
            if is_adjusted and original_backoff is not None and adjusted_backoff is not None:
                logger.debug(f"Overriding the backoff {original_backoff}s "
                             f"with the retry-after {adjusted_backoff}s "
                             f"from the server: {what}")
            if adjusted_backoff is None:  # the last or the only attempt.
                logger.error(f"Request attempt {idx} failed; escalating: {what} -> {e!r}")
                raise
            else:
                logger.error(f"Request attempt {idx} failed; will retry: {what} -> {e!r}")
                await asyncio.sleep(adjusted_backoff)  # non-awakable! but still cancellable.
        else:
            # todo: turn it into a context manager, which catches & suppresses the relevant exceptions itself,
            #       ignores & escalates others. the ctx manager should return the current Attempt?
            retries.mark_success()
            if attempt.attempt > 1:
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
        retries: Retries | None = None,
        idempotent: bool = True,
        logger: typedefs.Logger,
) -> Any:
    response = await request(
        method='get',
        url=url,
        payload=payload,
        headers=headers,
        timeout=timeout,
        retries=retries,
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
        retries: Retries | None = None,
        idempotent: bool = False,
        logger: typedefs.Logger,
) -> Any:
    response = await request(
        method='post',
        url=url,
        payload=payload,
        headers=headers,
        timeout=timeout,
        retries=retries,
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
        retries: Retries | None = None,
        idempotent: bool = False,
        logger: typedefs.Logger,
) -> Any:
    response = await request(
        method='patch',
        url=url,
        payload=payload,
        headers=headers,
        timeout=timeout,
        retries=retries,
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
        retries: Retries | None = None,
        idempotent: bool = False,
        logger: typedefs.Logger,
) -> Any:
    response = await request(
        method='delete',
        url=url,
        payload=payload,
        headers=headers,
        timeout=timeout,
        retries=retries,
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
        retries: Retries | None = None,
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
            retries=retries,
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
