"""
Peer monitoring: knowing which other operators are running,
and exchanging the basic signals with them.

The main use-case is to suppress all deployed operators when a developer starts
a dev-/debug-mode operator for the same cluster on their workstation ---
to avoid any double-processing.

See also: ``kopf freeze`` & ``kopf resume`` CLI commands for the same purpose.

WARNING: There are **NO** per-object locks between the operators,
so only one operator should be functional for the cluster,
i.e. only one with the highest priority running.
If the operator sees the violations of this constraint, it will print a warning
pointing to another same-priority operator, but will continue to function.

The "signals" exchanged are only the keep-alives from the operator being alive,
and detection of other operators hard termination
(by timeout rather than by clear exit).

Peer monitoring covers both the in-cluster operators running,
and the dev-mode operators running in the dev workstations.

For this, special CRDs ``kind: ClusterKopfPeering`` & ``kind: KopfPeering``
should be registered in the cluster, and their ``status`` field is used
by all the operators to sync their keep-alive info.

The namespace-bound operators (e.g. ``--namespace=…``) report their individual
namespaces are part of the payload, can see all other cluster and namespaced
operators (even from the different namespaces), and behave accordingly.

The CRD is not applied automatically, so you have to deploy it explicitly.
To disable the peers monitoring, use the ``--standalone`` CLI option.
"""

import asyncio
import datetime
import getpass
import logging
import os
import random
from collections.abc import Iterable
from typing import Any, Iterator, NamedTuple, NewType, NoReturn, cast

import aiohttp
import iso8601

from kopf._cogs.aiokits import aiotasks, aiotime, aiotoggles
from kopf._cogs.clients import api, errors, patching
from kopf._cogs.configs import configuration
from kopf._cogs.helpers import hostnames
from kopf._cogs.structs import bodies, patches, references

logger = logging.getLogger(__name__)

# todo: aiohttp.ClientPayloadError is never escalated at all; add it there?
# HTTP 401 is excluded on purpose: 401 escalates only after re-authentication fails.
PEERING_TEMPORARY_ERRORS = (

    # Special case: 403s are common when a K8s API component reloads/upgrades, so we retry normally.
    # But for the peering CRD, 403s is terminal: no permission (there is no API server behind it).
    # Escalate, let the pod die, and let the developers/devops fix the permissions.
    *[exc for exc in api.DEFAULT_RETRYABLE_ERRORS if not issubclass(exc, errors.APIForbiddenError)],

    # Special case: normally, a request with corrupted/incomplete response is non-retryable
    # since it can cause side effects. For peering, we tolerate it and go to the next cycle.
    aiohttp.ClientPayloadError,
)

Identity = NewType('Identity', str)


# The class used to represent a peer in the parsed peers list (for convenience).
# The extra fields are for easier calculation when and if the peer is dead to the moment.
class Peer:

    def __init__(
            self,
            *,
            identity: Identity,
            priority: int = 0,
            lifetime: int = 60,
            lastseen: str | None = None,
            **_: Any,  # for the forward-compatibility with the new fields
    ):
        super().__init__()
        self.identity = identity
        self.priority = priority
        self.lifetime = datetime.timedelta(seconds=int(lifetime))
        self.lastseen = (iso8601.parse_date(lastseen) if lastseen is not None else
                         datetime.datetime.now(datetime.UTC))
        self.deadline = self.lastseen + self.lifetime
        self.is_dead = self.deadline <= datetime.datetime.now(datetime.UTC)

    def __repr__(self) -> str:
        clsname = self.__class__.__name__
        options = ", ".join(f"{key!s}={val!r}" for key, val in self.as_dict().items())
        return f"<{clsname} {self.identity}: {options}>"

    def as_dict(self) -> dict[str, Any]:
        # Only the non-calculated and non-identifying fields.
        return {
            'priority': int(self.priority),
            'lifetime': int(self.lifetime.total_seconds()),
            'lastseen': str(self.lastseen.isoformat()),
        }


async def process_peering_event(
        *,
        raw_event: bodies.RawEvent,
        namespace: references.Namespace,
        resource: references.Resource,
        identity: Identity,
        settings: configuration.OperatorSettings,
        autoclean: bool = True,
        stream_pressure: asyncio.Event | None = None,  # None for tests
        conflicts_found: aiotoggles.Toggle | None = None,  # None for tests & observation
        # Must be accepted whether used or not -- as passed by watcher()/worker().
        # NB: processing_mode is queueing.ProcessingMode, but it causes a module-level violation
        # (a lower level engine imports the higher level reactor), but we simply do not care here.
        # Otherwise, move the enum into cogs or intents — both are lower levels than engines.
        processing_mode: Any | None = None,  # None means doing everything
) -> None:
    """
    Handle a single update of the peers by us or by other operators.

    When an operator with a higher priority appears, pause this operator.
    When conflicting operators disappear or become presumably dead,
    resume the event handling in the current operator (un-pause it).
    """
    body: bodies.RawBody = raw_event['object']
    meta: bodies.RawMeta = raw_event['object']['metadata']

    # Silently ignore the peering objects which are not ours to worry.
    if meta.get('name') != settings.peering.name:
        return

    # Find if we are still the highest priority operator.
    # Never treat our own stale record as a dead peer to clean: after a process pause or a
    # network outage, a delayed watch event can arrive right after our own fresh keep-alive
    # and would otherwise purge the record that we have just written.
    pairs = cast(dict[str, dict[str, Any]], body.get('status', {}))
    peers = [Peer(identity=Identity(opid), **opinfo) for opid, opinfo in pairs.items()]
    dead_peers = [peer for peer in peers if peer.is_dead and peer.identity != identity]
    live_peers = [peer for peer in peers if not peer.is_dead and peer.identity != identity]
    prio_peers = [peer for peer in live_peers if peer.priority > settings.peering.priority]
    same_peers = [peer for peer in live_peers if peer.priority == settings.peering.priority]

    where = f"in {namespace!r}" if namespace else "cluster-wide"
    if autoclean and dead_peers:
        try:
            await clean(peers=dead_peers, settings=settings, resource=resource, namespace=namespace)
        except PEERING_TEMPORARY_ERRORS as e:
            logger.warning(f"Cleaning the dead peers {where} failed; will retry later: {e!r}")

    if conflicts_found is None:
        pass

    elif prio_peers:
        if conflicts_found.is_off():
            logger.info(f"Pausing operations in favour of {prio_peers}.")
            await conflicts_found.turn_to(True)

    elif same_peers and not settings.watching.shard_selectors:
        logger.warning(f"Possibly conflicting operators with the same priority: {same_peers}.")
        if conflicts_found.is_off():
            logger.warning(f"Pausing all operators, including self: {peers}")
            await conflicts_found.turn_to(True)

    else:
        if conflicts_found.is_on():
            logger.info(f"Resuming operations after the pause. Conflicting operators with the same priority are gone.")
            await conflicts_found.turn_to(False)

    # Either wait for external updates (and exit when they arrive), or until the blocking peers
    # are expected to expire, and force the immediate re-evaluation by a certain change of self.
    # This incurs an extra PATCH request besides usual keepalives, but in the complete silence
    # from other peers that existed a moment earlier, this should not be a problem.
    now = datetime.datetime.now(datetime.UTC)
    delays = [(peer.deadline - now).total_seconds() for peer in same_peers + prio_peers]
    unslept = await aiotime.sleep(delays, wakeup=stream_pressure)
    if unslept is None and delays:
        try:
            await touch(
                identity=identity,
                settings=settings,
                resource=resource,
                namespace=namespace,
            )
        except PEERING_TEMPORARY_ERRORS as e:
            logger.warning(f"Touching the expired peers {where} failed; will retry later: {e!r}")


class KeepaliveRetriesExceeded(Exception):
    """
    An internal signaler to escape out of the retries tracker back into
    the keep-alive eternal cycle. Normally, ``StopIteration`` might work,
    but this brings uncertainty to the result of the API patch/request() call:
    at the end of the for-cycle, we exit, but no meaningful response can exist.
    For this reason, the API routines must work until succeeded or failed.
    It is easier to escalate with an expected exception and catch it below.
    """
    pass


class KeepaliveRetries(api.Retries):
    """
    Unlike regular retries/backoffs, keep-alive never ends. This leads to:
    - The last seen backoff is used forever after depletion of the settings.
    - The keepalive backoffs are thus "unsized", so it logs #i instead of #i/n.
    - It gives at most 1 "internal" retry before escalation (in the API client),
      but resets on every attempt with a renewed payload (deadline timestamps).
    """
    _remaining: int | None  # None means unlimited, i.e. regular backoffs

    def __init__(self, backoffs: float | Iterable[float]) -> None:
        super().__init__(backoffs, errors=PEERING_TEMPORARY_ERRORS)
        self._remaining = None
        self._count = None  # we are unsized, we know this in advance

    def __next__(self) -> api.Attempt:
        # Is it limited and the limit is reached? Then stop trying until the limit reset.
        if self._remaining is not None and self._remaining == 0:
            raise KeepaliveRetriesExceeded
        if self._remaining is not None:
            self._remaining -= 1
        return super().__next__()

    def set_limit(self, limit: int | None, /) -> None:
        self._remaining = limit

    def mark_success(self) -> None:
        super().mark_success()
        self._backoffs_iter = self._iter_repeat_last(self._backoffs_iter)

    @staticmethod
    def _iter_repeat_last(source: Iterable[float]) -> Iterator[float]:
        # Empty backoffs semantically mean "no backoffs", thus "no retries". For regular API calls,
        # it means escalating after the first attempt if failed, which is fine. However, we cannot
        # flood the API with requests with no backoffs in an ever-running non-escalating keep-alive.
        # So, fall back to some minimal safety backoff: 1s.
        lastseen: float = 1
        for value in source:
            if value is not None:
                lastseen = value
            yield lastseen
        while True:
            yield lastseen


# We might not use all of them, but having them together at hand is helpful for debugging.
class KeepaliveTimes(NamedTuple):
    started: float  # when was our record timestamped (matches the payload in ISO UTC time)
    refresh: float  # when to start refreshing in advance, at 50-60% lifetime
    give_up: float  # when to give up and pause, at lifetime-10s or 80% lifetime
    expires: float  # when standbys believe we are offline, at 100% lifetime by definition


async def keepalive(
        *,
        namespace: references.Namespace,
        resource: references.Resource,
        identity: Identity,
        settings: configuration.OperatorSettings,
        record_expired: aiotoggles.Toggle,
) -> NoReturn:
    """
    An ever-running coroutine to regularly send our own keep-alive status for the peers.
    """
    loop = asyncio.get_running_loop()
    where = f"in {namespace!r}" if namespace else "cluster-wide"

    # Track the retrying state across multiple attempts, while escalating with errors.
    # However, the payload (our deadline) changes on every attempt using the freshest possible time.
    retries = KeepaliveRetries(settings.networking.error_backoffs)

    # The last posted record, as seen & treated by other peers. None means no single success yet.
    posted: KeepaliveTimes | None = None

    # Was there a preceding failure/deadline? Affects the log phrasing only, not the logic.
    # Mainly for this case: when mandatory=True, we start paused but outage=False, then we resume.
    outage = False

    try:
        while True:
            # Optional: sleep until the next scheduled attempt (respecting backoffs & Retry-After).
            # so that we send the freshest possible timestamp in the payload. If not pre-slept here,
            # it will pre-sleep inside the request, but the payload will be older than it could be.
            # NB: strictly before the `actual` timestamps are captured!
            # todo: simulate this config, see if it logs & sleeps as expected, the ts must be fresh
            presleep = retries.get_presleep()
            if presleep:
                logger.debug(f"Keep-alive pre-sleeps {presleep}s.")  # todo: remove these logs, only for debugging
            await asyncio.sleep(retries.get_presleep() or 0)

            # Grant internal (API client's) attempts on every external (keep-alive's) cycle.
            retries.set_limit(1)

            # "Current" is what we are trying to post in this cycle, in at most one attempt.
            # Timestamps are in the loop's time, though the value posted is the ISO UTC timestamp.
            # A little jitter is added to evenly distribute the keep-alives over time.
            lifetime = settings.peering.lifetime
            actual = KeepaliveTimes(
                started=(now := loop.time()),
                refresh=now + lifetime * random.randint(50, 60) / 100,
                give_up=now + lifetime - min(10, lifetime / 5),
                expires=now + lifetime,
            )

            # Whatever is the current backoff, cut at the safety margin (10s or 20% of lifetime) —
            # the payload expires then, it makes no sense to post the expired payload anymore.
            # if last_expires is not None and last_expires > curr_started:  # not yet expired?
            if record_expired.is_off() and posted is not None:
                deadline = min(posted.give_up, actual.give_up)  # even if in the past => timeout & pause instantly
            else:
                deadline = actual.give_up  # pre-paused or 1st time, the last deadline does not matter

            try:
                async with asyncio.timeout_at(deadline):
                    await touch(
                        lifetime=lifetime,
                        identity=identity,
                        settings=settings,
                        resource=resource,
                        namespace=namespace,
                        retries=retries,  # shared across attempts
                    )

                # If we were suspended and just woke up, escalate too, even if touch() passed.
                # The payload could have been delivered, but it is expired by now.
                # todo: is it needed? or do we just post a new payload asap? this branch adds extra hacky testing.
                if loop.time() >= actual.give_up:
                    raise TimeoutError("An internal timeout for success after deadline. Users do not see it.")

            # We expect this: an exit after the 1st attempt without returning any fake response.
            # Do nothing: go to the next iteration with newer timestamps. See `KeepaliveRetries`.
            except KeepaliveRetriesExceeded:
                pass

            # Our last active record is about to expire in the eyes of the standby operators.
            # They will activate soon. So, we must pause beforehand until our record refreshes.
            # Note that aiohttp's I/O timeout errors are retried internally in api.request().
            except TimeoutError:
                # todo: reconsider: do not pause on code path (TimeoutError),
                #               pause on the state instead (now >= deadline).
                #               maybe recover in the same place with the same logic, too.
                logger.debug("Peering has reached the deadline of the record expiration. Retrying.")  #todo: remove
                if record_expired.is_off():
                    logger.warning(f"Keep-alive {where} failed to refresh within the safety margin. "
                                   "Pausing the streaming events intake.")
                    await record_expired.turn_to(True)
                outage = True  # affects the log phrasing at recovery, not the logic

            else:
                # todo: how do we deal with 404s? why did we suppress this before?
                # 404s are non-retryable and escalate from API calls, but the keep-alive treats them as a semi-success.
                # This would keep the backoffs from the past errors. Instead, reset the state as if patched normally.
                retries.mark_success()

                # Do some preparations for the resuming (if happening) strictly before the `posted=actual` update.
                # "Skew" is an assumption of the clock skew between operators (should not be big for timed logic).
                # "Wait" is the assumption of how fast our update reaches the standbys and they react (i.e., turn off).
                assert posted is not actual, "Peering code is corrupted: calculate the delay before the rollover."
                skew, wait = 2.0, 2.0  # the same for simplicity, but can differ (if later made configurable)
                standbys_maybe_active = posted is None or loop.time() >= posted.expires - skew
                resume_delay = wait if standbys_maybe_active else 0

                # On success, remember the timestamps as seen and interpreted by other peers, but in our local time.
                posted = actual

                # Restore the normal functioning of the operator. But give the standbys some fair time to react.
                # NB: We cannot log or say that we are resuming the events intake: there could be other blockers.
                if record_expired.is_on():
                    when = f"in {resume_delay:.1f} seconds" if resume_delay else "now"
                    if outage:  # beware the different log levels
                        logger.info(f"Keep-alive {where} has recovered from an outage; resuming {when}.")
                    else:
                        logger.debug(f"Keep-alive {where} has published the record; resuming {when}.")
                    await asyncio.sleep(resume_delay)
                    await record_expired.turn_to(False)
                outage = False

                # Sleep peacefully until the next graceful refresh.
                # Skip the sleep if already past the refresh time, and go straight to new posting.
                logger.debug(f"Keep-alive sleeps {actual.refresh - loop.time():.2f}s till refresh."
                             f" The plan was {actual.refresh - actual.started:.2f}s.")  # todo: rephrase/remove?
                await asyncio.sleep(actual.refresh - loop.time())

    finally:
        # At exit, use the regular multi-retry backoffs, not the single-try keepalive ones.
        # But continue the existing backoffs if they were started by the main cycle, in order to respect the server.
        retries.set_limit(None)
        try:
            # Only remove our record if we have posted one at all, and only if it is still alive.
            # Cap the removal attempts at the record auto-expiration, no need to try beyond that.
            if posted is not None and posted.expires > loop.time():
                # todo: shield() protects against timeout. why is shield() here at all?
                #       shielding explained here: https://github.com/nolar/kopf/issues/114
                #       check if the issue remains at all: do e2e tests freeze after the previous e2e?
                # NB: Timeout must be strictly inside shielding! Otherwise it is ignored.
                await asyncio.shield(asyncio.wait_for(
                    touch(
                        identity=identity,
                        settings=settings,
                        resource=resource,
                        namespace=namespace,
                        lifetime=0,
                        retries=retries,  # shared across attempts
                    ),
                    timeout=posted.expires - loop.time(),
                ))
        except TimeoutError:
            logger.warning("Couldn't remove self from the peering. Ignoring. "
                           "Our record has expired on its own.")
        except asyncio.CancelledError:
            pass  # cancellations are treated as normal exiting
        except Exception:
            logger.exception(f"Couldn't remove self from the peering. Ignoring. "
                             "The keep-alive is exiting and can do nothing about it.")


async def touch(
        *,
        identity: Identity,
        settings: configuration.OperatorSettings,
        resource: references.Resource,
        namespace: references.Namespace,
        lifetime: int | None = None,
        retries: api.Retries | None = None,
) -> None:
    name = settings.peering.name
    peer = Peer(
        identity=identity,
        priority=settings.peering.priority,
        lifetime=settings.peering.lifetime if lifetime is None else lifetime,
    )

    patch = patches.Patch()
    patch |= {'status': {identity: None if peer.is_dead else peer.as_dict()}}
    rsp, remaining_patch = await patching.patch_obj(
        settings=settings,
        resource=resource,
        namespace=namespace,
        name=name,
        patch=patch,
        retries=retries,
        idempotent=True,  # the merge-patch only (re)sets the values; repeating it is harmless
        logger=logger,
        silent=True,
    )

    if not settings.peering.stealth or rsp is None:
        where = f"in {namespace!r}" if namespace else "cluster-wide"
        result = "not found" if rsp is None else "ok"
        logger.debug(f"Keep-alive in {name!r} {where}: {result}.")


async def clean(
        *,
        peers: Iterable[Peer],
        settings: configuration.OperatorSettings,
        resource: references.Resource,
        namespace: references.Namespace,
) -> None:
    name = settings.peering.name
    patch = patches.Patch()
    patch |= {'status': {peer.identity: None for peer in peers}}
    await patching.patch_obj(
        settings=settings,
        resource=resource,
        namespace=namespace,
        name=name,
        patch=patch,
        idempotent=True,  # the merge-patch only removes the keys; repeating it is harmless
        logger=logger,
        silent=True,
    )


def detect_own_id(*, manual: bool) -> Identity:
    """
    Detect or generate the id for ourselves, i.e. the executing operator.

    It is constructed easy to detect in which pod it is running
    (if in the cluster), or who runs the operator (if not in the cluster,
    i.e. in the dev-mode), and how long ago was it started.

    The pod id can be specified by:

    .. code-block:: yaml

        env:
        - name: POD_ID
          valueFrom:
            fieldRef:
              fieldPath: metadata.name

    Used in the :mod:`kopf._core.reactor.queueing` when the reactor starts,
    but is kept here, close to the rest of the peering logic.
    """

    pod = os.environ.get('POD_ID', None)
    if pod is not None:
        return Identity(pod)

    user = getpass.getuser()
    host = hostnames.get_descriptive_hostname()
    now = datetime.datetime.now(datetime.UTC).strftime("%Y%m%d%H%M%S")
    rnd = ''.join(random.choices('abcdefhijklmnopqrstuvwxyz0123456789', k=3))
    return Identity(f'{user}@{host}' if manual else f'{user}@{host}/{now}/{rnd}')


def guess_selectors(settings: configuration.OperatorSettings) -> Iterable[references.Selector]:
    if settings.peering.standalone:
        return []
    elif settings.peering.clusterwide:
        return [references.CLUSTER_PEERINGS_K, references.CLUSTER_PEERINGS_Z]
    elif settings.peering.namespaced:
        return [references.NAMESPACED_PEERINGS_K, references.NAMESPACED_PEERINGS_Z]
    else:
        raise TypeError("Unidentified peering mode (none of standalone/cluster/namespaced).")


async def touch_command(
        *,
        lifetime: int | None,
        insights: references.Insights,
        identity: Identity,
        settings: configuration.OperatorSettings,
) -> None:

    await asyncio.wait({
        asyncio.create_task(insights.ready_namespaces.wait()),
        asyncio.create_task(insights.ready_resources.wait()),
    })

    selectors = guess_selectors(settings=settings)
    resources = [insights.backbone[s] for s in selectors if s in insights.backbone]
    if not resources:
        raise RuntimeError(f"Cannot find the peering resource for {selectors}.")

    await aiotasks.wait({
        aiotasks.create_guarded_task(
            name="peering command", finishable=True, logger=logger,
            coro=touch(
                namespace=namespace,
                resource=resource,
                identity=identity,
                settings=settings,
                lifetime=lifetime),
        )
        for namespace in insights.namespaces
        for resource in resources
    })
