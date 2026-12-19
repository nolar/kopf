import pytest

import kopf


@pytest.mark.parametrize('value, expected', [
    (1, 1),
    (2, 2),
    (60, 60),
    (3600, 3600),
    (1.0, 1),
    (1.9, 1),
    (33.7, 33),
])
async def test_lifetime_accepts_and_rounds_down_whole_seconds(value, expected):
    settings = kopf.OperatorSettings()
    settings.peering.lifetime = value
    assert settings.peering.lifetime == expected
    assert isinstance(settings.peering.lifetime, int)


@pytest.mark.parametrize('value', [0, -1, -60, 0.0, 0.5, 0.999, -0.5])
async def test_lifetime_rejects_values_below_one_second(value):
    settings = kopf.OperatorSettings()
    settings.peering.lifetime = 33
    with pytest.raises(ValueError, match=r"at least 1 second"):
        settings.peering.lifetime = value
    assert settings.peering.lifetime == 33
