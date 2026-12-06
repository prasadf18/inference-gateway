"""Load test for the gateway.

Scenarios (env SCENARIO):
  mixed       200 tenants across free/pro/enterprise: shows rate limiting and
              priority behaviour under realistic skew. (default)
  enterprise  only the enterprise tenants: measures raw gateway throughput and
              latency without rate-limit rejections.

Traffic mix: 60% LLM chat, 25% ASR, 15% TTS.

    locust -f loadtest/locustfile.py --headless -u 400 -r 100 -t 60s \
           --host http://localhost:8080 --csv loadtest/results/mixed
"""

import os
import random

from locust import FastHttpUser, between, task

SCENARIO = os.environ.get("SCENARIO", "mixed")

# Keys seeded by sql/postgres/001_schema.sql: sk_load_<tenant_id>, tenant plan rule:
# i % 10 == 0 -> enterprise, i % 3 == 0 -> pro, else free.
if SCENARIO == "enterprise":
    TENANTS = [i for i in range(1, 201) if i % 10 == 0]
else:
    TENANTS = list(range(1, 201))

PROMPTS = [
    "Summarise the key points of this document in two sentences.",
    "Translate this sentence into Hindi and explain the grammar.",
    "What is the difference between a process and a thread?",
    "Draft a polite reply declining the meeting invitation.",
]


class ApiUser(FastHttpUser):
    wait_time = between(0.0, 0.05)

    def on_start(self):
        tenant = random.choice(TENANTS)
        self.client.headers["Authorization"] = f"Bearer sk_load_{tenant}"

    def _post(self, name, path, body):
        # 429 is expected behaviour for free-tier tenants; don't count it as a failure.
        with self.client.post(path, json=body, name=name, catch_response=True) as r:
            if r.status_code in (200, 429):
                r.success()
            else:
                r.failure(f"{r.status_code}: {r.text[:120]}")

    @task(60)
    def llm(self):
        self._post(
            "llm_chat",
            "/v1/llm/chat",
            {"messages": [{"role": "user", "content": random.choice(PROMPTS)}], "max_tokens": 64},
        )

    @task(25)
    def asr(self):
        self._post("asr", "/v1/asr", {"audio_seconds": round(random.uniform(1, 10), 1)})

    @task(15)
    def tts(self):
        self._post("tts", "/v1/tts", {"text": "Namaste, this is a short test sentence."})
