import pytest

from kopf._cogs.clients.errors import get_reconnect_backoff
from kopf._core.engines.peering import get_safety_margin


@pytest.mark.parametrize('lifetime, expected', [
    pytest.param(60, 10, id='long-lifetime'),
    pytest.param(50, 10, id='at-fixed-margin'),
    pytest.param(10, 2, id='short-lifetime'),
    pytest.param(3, 0.6, id='very-short-lifetime'),
    pytest.param(1, 0.2, id='one-second-lifetime'),
    pytest.param(0.5, 0.2, id='fractional-truncated-lifetime'),
    pytest.param(0, 0.2, id='zero-lifetime'),
    pytest.param(-1, 0.2, id='negative-lifetime'),
])
def test_safety_margin(lifetime, expected):
    assert get_safety_margin(lifetime) == expected


@pytest.mark.parametrize(
    'base, previous, retry_after, enforce, max_retry_after, expected',
    [
        pytest.param(5, 0, None, False, 300, (5, 5), id='first'),
        pytest.param(5, 5, None, False, 300, (10, 10), id='growing'),
        pytest.param(5, 10, None, False, 300, (10, 10), id='at-growth-limit'),
        pytest.param(20, 0, None, False, 300, (20, 20), id='base-above-growth-limit'),
        pytest.param(0, 0, None, False, 300, (0.1, 0.1), id='minimum'),
        pytest.param(5, 0, 0, True, 300, (5, 0.1), id='enforced-zero-minimum'),
        pytest.param(5, 0, 999999, True, 60, (5, 60), id='configured-limit'),
        pytest.param(5, 0, 999999, True, None, (5, 999999), id='no-limit'),
    ],
)
def test_reconnect_backoff(
        base, previous, retry_after, enforce, max_retry_after, expected):
    actual = get_reconnect_backoff(
        base=base,
        previous=previous,
        retry_after=retry_after,
        enforce_retry_after=enforce,
        max_retry_after=max_retry_after,
    )
    assert actual == expected
