"""Subscription plans: rate limit and scheduling priority per tenant."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Plan:
    name: str
    rate: float  # sustained requests per second
    burst: int  # bucket size
    priority: int  # lower number = served first when the gateway is saturated


PLANS: dict[str, Plan] = {
    "free": Plan("free", rate=5, burst=10, priority=2),
    "pro": Plan("pro", rate=100, burst=200, priority=1),
    "enterprise": Plan("enterprise", rate=2000, burst=4000, priority=0),
}

MODELS = ("asr", "llm", "tts")
