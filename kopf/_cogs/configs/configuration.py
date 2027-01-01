"""
All configuration flags, options, settings to fine-tune an operator.

All settings are grouped semantically just for convenience
(instead of a flat mega-object with all the values in it).

The individual groups or settings can eventually be moved or regrouped within
the root object, while keeping the legacy names for backward compatibility.

.. note::

    There is a discussion on usage of such words as "configuration",
    "preferences", "settings", "options", "properties" in the internet:

    * https://stackoverflow.com/q/2074384/857383
    * https://qr.ae/pNvt40
    * etc.

    In this framework, they are called *"settings"* (plural).
    Combined, they form a *"configuration"* (singular).

    Some of the settings are flags, some are scalars, some are optional,
    some are not (but all of them have reasonable defaults).

    Regardless of the exact class and module names, all of these terms can be
    used interchangeably --- but so that it is understandable what is meant.
"""
import concurrent.futures
import dataclasses
import logging
import warnings
from collections.abc import Iterable

from kopf._cogs.configs import arrays, diffbase, progress
from kopf._cogs.structs import reviews


@dataclasses.dataclass
class ProcessSettings:
    """
    Settings for Kopf's OS processes: e.g. when started via CLI as ``kopf run``.
    """

    ultimate_exiting_timeout: float | None = 10 * 60
    """
    How long to wait for the graceful exit before SIGKILL'ing the operator.

    This is the last resort to make the operator exit instead of getting stuck
    at exiting due to the framework's bugs, operator's bugs, threads left,
    daemons not exiting, etc.

    The countdown goes from when a graceful signal arrives (SIGTERM/SIGINT),
    regardless of what is happening in the graceful exiting routine.

    Measured in seconds. Set to ``None`` to disable (on your own risk).

    The default is 10 minutes --- high enough for all common sense cases,
    and higher than K8s pods' ``terminationGracePeriodSeconds`` ---
    to let K8s kill the operator's pod instead, if it can.
    """


@dataclasses.dataclass
class PostingSettings:

    enabled: bool = True
    """
    Whether log messages should be sent as Kubernetes Events for an object.
    The events can be seen in ``kubectl describe`` output for the object.

    This also affects ``kopf.event()`` and similar functions
    (``kopf.info()``, ``kopf.warn()``, ``kopf.exception()``).
    """

    loggers: bool = False
    """
    Whether log messages from the loggers should be posted as K8s Events.

    If true, the log messages from the regular loggers (such as
    those used in the handlers) are posted as K8s Events. If false (the default),
    only explicitly called event-posting routines are posted (e.g. ``kopf.event()``).
    """

    level: int = logging.INFO
    """
    The minimum level of logging events that will be posted as K8s Events.
    The default is ``logging.INFO`` (i.e. all info, warnings, and errors are posted).

    This also affects ``kopf.event()`` and similar functions
    (``kopf.info()``, ``kopf.warn()``, ``kopf.exception()``).
    """

    default_backoffs: float | Iterable[float] = (1, 1, 2, 3, 5, 8, 13, 21)
    """
    Backoffs (seconds) for retrying failed event posts from explicit calls
    to ``kopf.event()`` / ``kopf.info()`` / ``kopf.warn()`` / ``kopf.exception()``
    when no per-call ``backoffs=`` is given.

    A scalar means a single fixed delay; an iterable's length is the number
    of retries. Mirrors :attr:`NetworkingSettings.error_backoffs`, and
    replaces it for event-posting requests.
    """

    logging_backoffs: float | Iterable[float] = (1, 1, 2, 3, 5)
    """
    Backoffs (seconds) for retrying failed event posts generated implicitly
    from logger messages (e.g. ``logger.info(...)`` in handlers). Shorter than
    :attr:`default_backoffs` because logging-originated events are high-volume.

    Mind that implicit log-events are disabled by default to prevent cluster
    overloading under load. Set ``settings.posting.loggers=True`` to enable.
    """

    worker_limit: int | None = None
    """
    How many event-posting workers can run simultaneously.
    If ``None``, there is no limit to the number of workers (as many as needed).

    Settings this to a value lower than ``settings.queueing.worker_limit``
    might lead to blocking the K8s-event posting for some objects
    until other objects' event are posted (and retried as needed),
    but will not block the processing of the object-related stream-events.
    """

    idle_timeout: float = 1.0
    """
    How soon an idle K8s-event-posting worker exits if no new events are posted.

    This settings prevents resource leakage for dormant or deleted/gone objects.
    """

    reporting_component: str = 'kopf'
    reporting_instance: str = 'dev'
    event_name_prefix: str = 'kopf-event-'


@dataclasses.dataclass
class PeeringSettings:

    name: str = 'default'
    """
    The name of the peering object to use.
    Distinct peering objects are isolated peering neighbourhoods,
    i.e. operators in one of them are not visible to operators in others.
    """

    stealth: bool = False
    """
    Whether this operator should log its keep-alives.

    In some cases, it might be undesired to log regular keep-alives while
    they actually happen (to keep the logs clean and readable).

    Note that some occasions are logged unconditionally:

    * those affecting the operator's behaviour, such as pauses/resumes;
    * those requiring human intervention, such as absence of a peering object
      in the auto-detection mode (to make the peering mandatory or standalone).
    """

    priority: int = 0
    """
    The operator's priority to use. The operators with lower priority pause
    when they see operators with higher or the same priority --
    to avoid double-processing and double-handling of the resources.
    """

    _lifetime: int = 60

    @property
    def lifetime(self) -> int:
        """
        For how long (in seconds) the operator's record is considered actual
        by other operators before assuming that the corresponding operator
        is not functioning and the paused state should be re-evaluated.

        The peered operators will update their records as long as they
        are running, at 50-60% of the lifetime measured from the record's
        timestamp, leaving time to retry before the records expire.
        The lifetime is rounded down to whole seconds, and must be at least 1s.

        Note that it is the lifetime of the current operator. For operators that
        do not communicate their lifetime (broken?), it is always assumed to be
        60 seconds regardless of this operator's configuration (hard-coded).
        """
        return self._lifetime

    @lifetime.setter
    def lifetime(self, value: int) -> None:
        lifetime = int(value)
        if lifetime < 1:
            raise ValueError(f"The peering lifetime must be at least 1 second, got {value!r}.")
        self._lifetime = lifetime

    mandatory: bool = False
    """
    Is peering mandatory for this operator, or optional? If it is mandatory,
    the operator will fail to run in the absence of the peering CRD or object.
    If optional, it will continue in the standalone mode (i.e. without peering).
    """

    standalone: bool = False
    """
    Should the operator be forced to run without peering even if it exists?
    Normally, operator automatically detect the peering objects named "default",
    and run with peering enabled if they exist, or standalone if absent.
    But they can be forced to either mode (standalone or mandatory peering).
    """

    clusterwide: bool = False
    """
    Should the peering be clusterwide or namespaced?

    Usually, the peering has the same mode as the operator, using the peering
    objects either in the served namespaces or cluster-wide accordingly.

    In exceptional cases, the peering can mismatch the operator's mode:
    e.g. using the cluster-wide peering while the operator is namespaced.
    """

    @property
    def namespaced(self) -> bool:
        """ An inverse of ``clusterwide``, for code readability. """
        return not self.clusterwide

    @namespaced.setter
    def namespaced(self, value: bool) -> None:
        self.clusterwide = not value


@dataclasses.dataclass
class WatchingSettings:

    server_timeout: float | None = None
    """
    The maximum duration of one streaming request. Patched in some tests.
    If ``None``, then obey the server-side timeouts (they seem to be random).
    """

    client_timeout: float | None = None
    """
    An HTTP/HTTPS session timeout to use in watch requests.
    """

    connect_timeout: float | None = None
    """
    An HTTP/HTTPS connection timeout to use in watch requests.
    """

    reconnect_backoff: float = 0.1
    """
    How long should a pause be between watch requests (to prevent API flooding).
    """

    inactivity_timeout: float = 70.0
    """
    How long to wait for any event (including bookmarks) from the watch stream
    before considering the stream dead and reconnecting. Kubernetes sends
    bookmark events every 60 seconds and caches the events for 75 seconds,
    so the default of 70 seconds allows for reasonable jitter while still
    detecting dead streams and reconnecting while the events are in memory.
    """

    chunk_size: int | None = None
    """
    The size of a single chunk for the initial listing of resources.

    Before Kopf starts a watch-stream, it lists the pre-existing resources.
    For large clusters, that can cause a huge spike in memory usage both
    in Kopf and in the API server side. To optimize that, Kopf can retrieve
    the list in chunks of size N instead of everything at once.

    The chunking also applies to the initial listing of CRDs and namespaces.

    The optimal value depends on your cluster configuration:
    smaller chunks mean less memory usage, but more API requests as a downside;
    bigger chunks mean fewer API requests, but bigger spikes in memory usage.
    Split the chunks so that the list is retrieved and processed in <= 5 minutes
    before going to the regular watching — the default timeout of Kubernetes.

    ``None`` (the default) means retrieving the entire list without chunking.
    A zero is passed through to Kubernetes as is and, as observed,
    also means no chunking, i.e., the whole list is returned, same as ``None``.

    See: https://kubernetes.io/docs/reference/using-api/api-concepts/#retrieving-large-results-sets-in-chunks
    """

    initial_streaming: bool = False
    """
    Whether to fetch the initial list via streaming or fetching.

    If disabled (the default), Kopf fetches the initial list of objects
    via the GET operations, optionally chunked, and then switches
    to the watch-streaming starting from the version reported by the list.

    If enabled, Kopf skips the listing operation entirely, and instead
    uses the server-side initial streaming (API: ``sendInitialEvents=true``).
    See more: https://kubernetes.io/docs/reference/using-api/api-concepts/#streaming-lists

    The initial list streaming is available since Kubernetes 1.34,
    which is fresh as of September 2026 (only a year old), hence not a default.
    Kopf might make this way of initializing the list a default later.

    Note: Kopf enforces its own conventional ``type=None`` on all the initial
    events, disregarding and overriding ``type='ADDED'`` from Kubernetes
    until the first bookmark event. This is important to some internals of Kopf.
    """

    label_selectors: arrays.SelectorMapping[str] = dataclasses.field(
        default_factory=arrays.SelectorMapping)
    """
    A set of label selectors for server-side filtering.

    The selectors are applied to all watch-streams of matching resources
    regardless of what other client-side filters exist on the handlers.

    Several selectors can apply to a single resource, e.g., a group selector,
    a version selector, plus a name-specific or category-specific selector.
    In that case, all applicable selectors join by the boolean "and".

    The exact syntax is Kubernetes-specific and is passed through to the API.
    See more at: https://kubernetes.io/docs/concepts/overview/working-with-objects/labels/#label-selectors
    """

    field_selectors: arrays.SelectorMapping[str] = dataclasses.field(
        default_factory=arrays.SelectorMapping)
    """
    A set of field selectors for server-side filtering.

    The selectors are applied to all watch-streams of matching resources
    regardless of what other client-side filters exist on the handlers.

    Several selectors can apply to a single resource, e.g., a group selector,
    a version selector, plus a name-specific or category-specific selector.
    In that case, all applicable selectors join by the boolean "and".

    The exact syntax is Kubernetes-specific and is passed through to the API.
    See more at: https://kubernetes.io/docs/concepts/overview/working-with-objects/field-selectors/
    """

    shard_selectors: arrays.SelectorMapping[str] = dataclasses.field(
        default_factory=arrays.SelectorMapping)
    """
    Shard selectors for server-side filtering.

    Sample values for the 50/50 split by uid:
    ``"shardRange(object.metadata.uid, '0x0000000000000000', '0x8000000000000000')"`` or
    ``"shardRange(object.metadata.uid, '0x8000000000000000', '0x10000000000000000')"``.
    See more at: https://kubernetes.io/docs/reference/using-api/api-concepts/#sharded-list-and-watch

    Useful only in the context of having a swarm of operators working
    on the same cluster. It is the responsibility of an operator developer or
    an infra engineer to ensure that all the space of hashes is fully covered,
    no gaps were left.

    Available only as an alpha-feature since Kubernetes 1.36 (Aug'2026).
    On earlier versions or if the feature gate is disabled (the default),
    the filter is ignored by the server side.

    If several selectors apply, the first found is used
    (with Python's ordered dicts, that means the first defined one).

    # TODO: decide how do we do with the meta-resources:

    Meta-resources, i.e., those defining the operator's setup,
    such as CRDs and namespaces, are never sharded.

    Meta-resources, i.e., those defining the operator's setup,
    such as CRDs and namespaces, are sharded the same way as other resources
    if their sharding selectors are configured.
    This allows making the operator blind to and/or focused on specific sets
    of namespaces regardless of labels or name-glob patterns.

    :doc:`Peering <peering>`, if enabled and configured, usually pauses
    the conflicting operators working at the same time with the same priority.
    If those operators have sharding set for any resource, they keep running.
    Operators with lower priorities are paused as before.
    """


@dataclasses.dataclass
class QueueingSettings:
    """
    Settings for how raw events are batched and processed.
    """

    worker_limit: int | None = None
    """
    How many workers can run simultaneously on the per-object event queue.
    If ``None``, there is no limit to the number of workers (as many as needed).
    """

    idle_timeout: float = 5.0
    """
    How soon an idle worker exits and lets the garbage collector purge itself
    if no new events arrive from the watch-stream for that resource object.
    """

    exit_timeout: float = 2.0
    """
    How soon a worker is canceled when the parent watcher is going to exit.
    This is the time given to the worker to deplete and process the queue.
    """

    error_delays: Iterable[float] = (1, 1, 2, 3, 5, 8, 13, 21, 34, 55, 89, 144, 233, 377, 610)
    """
    Backoff intervals in case of unexpected errors in the framework.

    For more information on error throttling, see :ref:`error-throttling`.
    """

    _batch_window: float = 0.1  # deprecated

    @property
    def batch_window(self) -> float:
        """ Deprecated and affects nothing. """
        warnings.warn("Time-based event batching was removed. Please stop configuring it.",
                      DeprecationWarning)
        return self._batch_window

    @batch_window.setter
    def batch_window(self, value: float) -> None:
        warnings.warn("Time-based event batching was removed. Please stop configuring it.",
                      DeprecationWarning)
        self._batch_window = value


@dataclasses.dataclass
class ScanningSettings:
    """
    Settings for dynamic runtime observation of the cluster's setup.
    """

    disabled: bool = False
    """
    Whether the dynamic monitoring for resources/namespaces should be disabled.

    If enabled (the default), then the operator will try to observe
    the namespaces and custom resources, and will gracefully start/stop
    the watch streams for them (also the peering activities, if applicable).
    This requires the RBAC permissions to list/watch the V1 namespaces and CRDs.

    If disabled or if enabled but the permission is not granted, then only
    the specific namespaces will be served, with namespace patterns ignored;
    and only the resources detected at startup will be served, with added CRDs
    or CRD versions being ignored, and the deleted CRDs causing failures.

    The default mode is good enough for most cases, unless the strict
    (non-dynamic) mode is intended --- to prevent the warnings in the logs.
    """


@dataclasses.dataclass
class AdmissionSettings:

    server: reviews.WebhookServerProtocol | None = None
    """
    A way of accepting admission requests from Kubernetes.

    In production, a `kopf.WebhookServer` is sufficient.
    In development, a tunnel from the cluster to the operator might be needed.

    If no server is configured (the default), then no server is started.
    If admission handlers are detected with no server configured,
    an error is raised and the operator fails to start (with a hint).

    Kopf provides several webhook configs, servers, and tunnels out of the box
    (they also serve as examples for implementing custom tunnels).
    `kopf.WebhookServer`,
    `kopf.WebhookK3dServer`, `kopf.WebhookMinikubeServer`, `kopf.WebhookDockerDesktopServer`,
    `kopf.WebhookNgrokTunnel`, `kopf.WebhookInletsTunnel`.

    .. seealso::
        :doc:`/admission`.
    """

    managed: str | None = None
    """
    The names of managed ``[Validating/Mutating]WebhookConfiguration`` objects.

    If not set (the default), Kopf does not manage the configuration and
    expects that the requests come from a manually pre-created configuration.

    If set, Kopf creates the validating/mutating configurations objects with
    this name and continuously keeps them up to date with the currently served
    resources and client configs as they change at runtime.
    All existing webhooks in these configuration objects are overwritten.

    This feature requires the ``patch`` and ``create`` RBAC verbs
    for ``admissionregistration.k8s.io``'s resources (:doc:`/admission`).
    """


@dataclasses.dataclass
class ExecutionSettings:
    """
    Settings for synchronous handlers execution (e.g. thread-/process-pools).
    """

    default_backoff: float = 60
    """
    The duration to postpone the retry of arbitrary errors (except Kopf's ones).

    Each handler can set its own backoff with the ``backoff`` parameter.

    :class:`kopf.TemporaryError` has its own hard-coded default of 60 seconds,
    which can be overridden explicitly with ``kopf.TemporaryError(…, delay=…)``.
    """

    executor: concurrent.futures.Executor = dataclasses.field(
        default_factory=concurrent.futures.ThreadPoolExecutor)
    """
    The executor to be used for synchronous handler invocation.

    It can be changed at runtime (e.g. to reset the pool size). Already running
    handlers (specific invocations) will continue with their original executors.
    """

    _max_workers: int | None = None

    @property
    def max_workers(self) -> int | None:
        """
        How many threads/processes are dedicated to handler execution.

        It can be changed at runtime (the threads/processes are not terminated).
        """
        return self._max_workers

    @max_workers.setter
    def max_workers(self, value: int) -> None:
        if value < 1:
            raise ValueError("Can't set thread pool limit lower than 1.")
        self._max_workers = value

        if hasattr(self.executor, '_max_workers'):
            self.executor._max_workers = value
        else:
            raise TypeError("Current executor does not support `max_workers`.")


@dataclasses.dataclass
class NetworkingSettings:

    request_timeout: float | None = 5 * 60  # == aiohttp.client.DEFAULT_TIMEOUT
    """
    A timeout for the entire duration of an API request (in seconds).

    The timeout is applied only to short atomic requests.
    For watch-streams, use one of ``settings.watching.client_timeout``
    or ``settings.watching.server_timeout``.
    """

    connect_timeout: float | None = None
    """
    A timeout for the connection & handshake of an API request (in seconds).
    """

    error_backoffs: float | Iterable[float] = (1, 1, 2, 3, 5, 8, 13, 21)
    """
    How many times and with which delays (seconds) to retry the API errors.

    There is no safety flooring: zero means hitting the API with no backoff
    and is interpreted as the developer's explicit intention (no safeguards).

    In peering keep-alive, the last value is used eternally until success.
    If that last or the only value is 0, it can cause API flooding.
    For safety, never use 0, prefer 0.1 as the floor, but the choice is yours. 

    For more information on the API errors retrying, see :doc:`api-retrying`.
    """

    enforce_retry_after: bool = False
    """
    Whether to honor the retry-after header over the configured error backoffs.

    If ``True``, the retry-after is used always, regardless of the error backoff
    of the current request attempt (e.g., for the HTTP 429 Too Many Requests).

    If ``False``, the error backoff is used if longer than the retry-after.

    Regardless of the setting, the retry-after is always the minimum backoff
    (the request attempt never awaits shorter than what the server asked for),
    within ``min_retry_after`` and ``max_retry_after``.
    """

    min_retry_after: float | None = 0.1
    """
    The shortest server-suggested retry-after to obey (in seconds).

    Applies only to server-side retry-after headers, not to configured backoffs.

    This is to prevent API flooding if the server responds with the past dates
    (that is already the server's error, but we do not want to make it worse).
    This should not happen normally. ``None`` disables the flooring.
    """

    max_retry_after: float | None = 5 * 60
    """
    The longest server-suggested retry-after to obey (in seconds).

    Applies only to server-side retry-after headers, not to configured backoffs.

    Longer retry-after values are reduced to this limit, so that misinterpreted
    or misparsed server responses cannot stall the operator. This should not
    happen normally. ``None`` disables the limit.
    """

    trust_env: bool = False
    """
    Whether to respect the proxy-related environment variables and ``~/.netrc``.

    If ``True``, the ``HTTP_PROXY``, ``HTTPS_PROXY``, ``NO_PROXY`` environment
    variables and the ``~/.netrc`` file are used by the HTTP client session.

    If ``False`` (default), the environment variables and the ``~/.netrc`` file
    are ignored, and the HTTP client session connects directly to the server.
    """


@dataclasses.dataclass
class PersistenceSettings:

    finalizer: str = 'kopf.zalando.org/KopfFinalizerMarker'
    """
    A string marker to be added to the list of finalizers to block the object
    from being deleted without the framework's or operator's permission.
    """

    progress_storage: progress.ProgressStorage = dataclasses.field(
        default_factory=progress.SmartProgressStorage)
    """
    How to persist the handlers' state between multiple handling cycles.
    """

    diffbase_storage: diffbase.DiffBaseStorage = dataclasses.field(
        default_factory=diffbase.AnnotationsDiffBaseStorage)
    """
    How the resource's essence (non-technical, contentful fields) is stored.
    """

    consistency_timeout: float = 5.0
    """
    For how long a patched resource version is awaited (seconds).

    Setting this to zero disables the consistency tracking (semantically:
    the resource is deemed consistent instantly on patching), which might cause
    duplicate execution of stateful handlers (on-create/update/delete/resume)
    under high load or in combination with patching by third-party API clients.
    The same can happen if the timeout is too low for a high-load cluster.

    See :ref:`consistency` for detailed explanation.
    """


@dataclasses.dataclass
class BackgroundSettings:
    """
    Settings for background routines in general, daemons & timers specifically.
    """

    cancellation_polling: float = 60
    """
    How often (in seconds) to poll the status of an exiting daemon/timer
    when it has no cancellation timeout set (i.e. when it is assumed to
    exit gracefully on its own, but it does not).
    """

    instant_exit_timeout: float | None = None
    """
    For how long (in seconds) to wait for a daemon/timer to exit instantly.

    If they continue running after the stopper is set for longer than this time,
    then external polling is initiated via the resource's persistence storages,
    as for regular handlers.

    The "instant exit" timeout is neither combined with any other timeouts, nor
    deducted from any other timeouts, such as the daemon cancellation timeout.

    So, keep the timeout low: 0.001, 0.01, or 0.1 are good enough; 1.0 is risky.
    Big delays can cause slower operator reaction to the resource deletion
    or operator exiting, but can reduce the amount of unnecessary patches.

    If the timeout is not set (the default), then a limited amount of zero-time
    asyncio event loop cycles is used instead.
    """

    instant_exit_zero_time_cycles: int | None = 10
    """
    How many asyncio cycles to give to a daemon/timer to exit instantly.

    There is a speed-up hack to let the daemons/timers exit instantly,
    without external patching & polling. For this, ``asyncio.sleep(0)`` is used
    to give control back to the event loop and their coroutines. However,
    the daemons/timers can do extra ``await`` calls (even zero-time) before
    actually exiting, which prematurely returns the control flow back
    to the daemon-stopper coroutine.

    This configuration value is a maximum amount of zero-time ``await`` calls
    that can happen before exiting: both in the daemon and in the framework.

    If the daemons/timers coroutines exit earlier, extra cycles are not used.
    If they continue running after that, then external polling is initiated
    via the resource's persistence storages, as for regular handlers.

    All of this happens with zero delays, so no slowdown is expected
    (but a bit of CPU will be consumed).

    If an "instant exit" timeout is set, the zero-time cycles are not used.

    PS: The default value is a rough guess on a typical code complexity.
    """


@dataclasses.dataclass
class OperatorSettings:
    process: ProcessSettings = dataclasses.field(default_factory=ProcessSettings)
    posting: PostingSettings = dataclasses.field(default_factory=PostingSettings)
    peering: PeeringSettings = dataclasses.field(default_factory=PeeringSettings)
    watching: WatchingSettings = dataclasses.field(default_factory=WatchingSettings)
    queueing: QueueingSettings = dataclasses.field(default_factory=QueueingSettings)
    scanning: ScanningSettings = dataclasses.field(default_factory=ScanningSettings)
    admission: AdmissionSettings =dataclasses.field(default_factory=AdmissionSettings)
    execution: ExecutionSettings = dataclasses.field(default_factory=ExecutionSettings)
    background: BackgroundSettings = dataclasses.field(default_factory=BackgroundSettings)
    networking: NetworkingSettings = dataclasses.field(default_factory=NetworkingSettings)
    persistence: PersistenceSettings = dataclasses.field(default_factory=PersistenceSettings)

    @property
    def batching(self) -> QueueingSettings:
        warnings.warn("Batching settings are now queueing settings. "
                      "Please rename `settings.batching` -> `settings.queueing`",
                      DeprecationWarning)
        return self.queueing
