import pytest

from kopf._cogs.clients.errors import APIError, APITooManyRequestsError
from kopf._cogs.clients.watching import Bookmark, infinite_watch

STREAM_WITH_UNKNOWN_EVENT = (
    {'type': 'ADDED', 'object': {'spec': 'a'}},
    {'type': 'UNKNOWN', 'object': {}},
    {'type': 'ADDED', 'object': {'spec': 'b'}},
)
STREAM_WITH_ERROR_410GONE = (
    {'type': 'ADDED', 'object': {'spec': 'a'}},
    {'type': 'ERROR', 'object': {'code': 410}},
    {'type': 'ADDED', 'object': {'spec': 'b'}},
)


class SampleException(Exception):
    pass


async def test_exception_escalates(kmock, settings, resource, namespace, enforced_session, mocker):
    enforced_session.request = mocker.Mock(side_effect=SampleException())
    kmock['watch', resource, kmock.namespace(namespace)] << ()

    events = []
    with pytest.raises(SampleException):
        async for event in infinite_watch(settings=settings,
                                          resource=resource,
                                          namespace=namespace,
                                          _iterations=1):
            events.append(event)

    assert len(events) == 0


async def test_infinite_watch_never_exits_normally(kmock, settings, resource, namespace):
    kmock['watch', resource, kmock.namespace(namespace)] << iter(STREAM_WITH_ERROR_410GONE)
    kmock['watch', resource, kmock.namespace(namespace)] << iter(STREAM_WITH_UNKNOWN_EVENT)
    kmock['watch', resource, kmock.namespace(namespace)] << 555

    events = []
    with pytest.raises(APIError) as e:
        async for event in infinite_watch(settings=settings,
                                          resource=resource,
                                          namespace=namespace):
            events.append(event)

    assert e.value.status == 555

    assert len(events) == 5
    assert events[0] == Bookmark.LISTED
    assert events[1]['object']['spec'] == 'a'
    assert events[2] == Bookmark.LISTED
    assert events[3]['object']['spec'] == 'a'
    assert events[4]['object']['spec'] == 'b'


async def test_too_many_requests_exception_old_style(
        kmock, settings, resource, namespace, enforced_session, mocker):

    exc = APITooManyRequestsError({
        "apiVersion": "v1",
        "code": 666,  # must be irrelevant, purely informational
        "status": "Failure",
        "details": {
            "retryAfterSeconds": 1,
        }
    }, status=429, headers={})
    enforced_session.request = mocker.Mock(side_effect=exc)
    kmock['watch', resource, kmock.namespace(namespace)] << ()

    events = []
    async for event in infinite_watch(settings=settings,
                                      resource=resource,
                                      namespace=namespace,
                                      _iterations=1):
        events.append(event)

    assert len(events) == 0


async def test_too_many_requests_exception_new_style(
        settings, resource, kmock, namespace, enforced_session, mocker):

    headers = {'Retry-After': '1'}
    exc = APITooManyRequestsError("Too many requests.", status=429, headers=headers)
    enforced_session.request = mocker.Mock(side_effect=exc)
    kmock['watch', resource, kmock.namespace(namespace)] << ()

    events = []
    async for event in infinite_watch(settings=settings,
                                      resource=resource,
                                      namespace=namespace,
                                      _iterations=1):
        events.append(event)

    assert len(events) == 0


async def test_chunked_listing_restarts_on_410gone(kmock, settings, resource, namespace):
    settings.watching.chunk_size = 1
    settings.watching.reconnect_backoff = 0
    kmock['list', resource, kmock.namespace(namespace), :1] << {
        'items': [{'spec': 'p1'}],
        'metadata': {'resourceVersion': 'v1', 'continue': 'token1'},
    }
    kmock['list', resource, kmock.namespace(namespace), :2] << 410 << {
        'kind': 'Status', 'apiVersion': 'v1', 'status': 'Failure',
        'reason': 'Expired', 'code': 410, 'message': 'Continue token expired',
    }
    kmock['list', resource, kmock.namespace(namespace), :3] << {
        'items': [{'spec': 'p1'}],
        'metadata': {'resourceVersion': 'v2', 'continue': 'token2'},
    }
    kmock['list', resource, kmock.namespace(namespace), :4] << {
        'items': [{'spec': 'p2'}],
        'metadata': {'resourceVersion': 'v2', 'continue': ''},
    }
    kmock['watch', resource, kmock.namespace(namespace)] << iter(STREAM_WITH_ERROR_410GONE)

    events = [event async for event in infinite_watch(settings=settings,
                                                      resource=resource,
                                                      namespace=namespace,
                                                      _iterations=2)]

    assert len(kmock['list']) == 4
    assert kmock['list', 0].params == {'limit': '1'}
    assert kmock['list', 1].params == {'limit': '1', 'continue': 'token1'}
    assert kmock['list', 2].params == {'limit': '1'}
    assert kmock['list', 3].params == {'limit': '1', 'continue': 'token2'}
    assert len(kmock['watch']) == 1
    assert kmock['watch', 0].params['resourceVersion'] == 'v2'
    assert events == [
        {'type': None, 'object': {'spec': 'p1'}},
        {'type': None, 'object': {'spec': 'p1'}},
        {'type': None, 'object': {'spec': 'p2'}},
        Bookmark.LISTED,
        {'type': 'ADDED', 'object': {'spec': 'a'}},
    ]
