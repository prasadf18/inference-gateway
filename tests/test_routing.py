import random

from gateway.routing import Route, choose


def test_no_canary_always_stable():
    r = Route(stable="v1")
    assert all(not choose(r, x).canary for x in (0, 50, 99.9))


def test_zero_percent_canary_never_picked():
    r = Route(stable="v1", canary="v2", canary_pct=0)
    assert not choose(r, 0).canary


def test_hundred_percent_canary_always_picked():
    r = Route(stable="v1", canary="v2", canary_pct=100)
    assert all(choose(r, x).canary for x in (0, 50, 99.99))


def test_canary_share_matches_percentage():
    r = Route(stable="v1", canary="v2", canary_pct=10)
    rng = random.Random(42)
    n = 50_000
    hits = sum(choose(r, rng.random() * 100).canary for _ in range(n))
    assert abs(hits / n - 0.10) < 0.01


def test_pick_remembers_stable_for_fallback():
    p = choose(Route(stable="v1", canary="v2", canary_pct=100), 0)
    assert (p.version, p.stable) == ("v2", "v1")
