import random

from moneymaker.timing import Reservoir


def test_reservoir_keeps_everything_until_full():
    """Below its size, a reservoir should be the plain list of values appended."""
    r = Reservoir(size=5)
    for v in [3.0, 1.0, 2.0]:
        r.append(v)
    assert r == [3.0, 1.0, 2.0] and r.seen == 3
    assert Reservoir() == [] and not Reservoir()


def test_reservoir_caps_size_and_keeps_an_unbiased_sample():
    """Past its size, it should hold size values whose percentiles track the full stream."""
    r = Reservoir(size=2000, rng=random.Random(7))
    for i in range(100_000):
        r.append(float(i))
    assert len(r) == 2000 and r.seen == 100_000
    ordered = sorted(r)
    assert abs(ordered[1000] - 50_000) < 3_000
    assert abs(ordered[int(0.99 * 1999)] - 99_000) < 1_000
