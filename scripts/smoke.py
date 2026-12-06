"""End-to-end smoke test against a running stack (`docker compose up`).

Exercises every protocol and the main gateway behaviours, and exits non-zero
on the first failure.
    python scripts/smoke.py
"""

import asyncio
import json
import pathlib
import sys

import httpx

sys.path.insert(0, str(pathlib.Path(__file__).parent.parent))

BASE = "http://localhost:8080"
ADMIN = {"x-admin-token": "dev-admin-token"}
FREE, PRO, ENT = "sk_free_demo", "sk_pro_demo", "sk_ent_demo"


def h(key):
    return {"Authorization": f"Bearer {key}"}


def check(name, cond, extra=""):
    print(f"{'PASS' if cond else 'FAIL'}  {name} {extra}")
    if not cond:
        sys.exit(1)


async def main():
    async with httpx.AsyncClient(base_url=BASE, timeout=30) as c:
        r = await c.get("/readyz")
        check("readyz", r.status_code == 200)

        r = await c.post("/v1/llm/chat", json={"messages": [{"role": "user", "content": "hi"}]})
        check("missing key -> 401", r.status_code == 401)
        r = await c.post("/v1/llm/chat", headers=h("bogus"),
                         json={"messages": [{"role": "user", "content": "hi"}]})
        check("bad key -> 401", r.status_code == 401)

        r = await c.post("/v1/llm/chat", headers=h(ENT),
                         json={"messages": [{"role": "user", "content": "hello there"}]})
        check("llm chat", r.status_code == 200 and "text" in r.json(), r.headers.get("x-model-version"))
        r = await c.post("/v1/asr", headers=h(ENT), json={"audio_seconds": 4})
        check("asr", r.status_code == 200 and "text" in r.json())
        r = await c.post("/v1/tts", headers=h(ENT), json={"text": "namaste"})
        check("tts", r.status_code == 200 and r.json()["audio_bytes"] > 0)
        r = await c.post("/v1/asr", headers=h(ENT), json={"audio_seconds": -1})
        check("validation -> 422", r.status_code == 422)

        # Free plan: burst of 10 then 429 with Retry-After.
        burst = await asyncio.gather(
            *[c.post("/v1/tts", headers=h(FREE), json={"text": "x"}) for _ in range(25)]
        )
        codes = sorted(r.status_code for r in burst)
        check("free plan rate limited", 429 in codes and 200 in codes,
              f"{codes.count(200)}x200 {codes.count(429)}x429")
        r = await c.post("/v1/tts", headers=h(FREE), json={"text": "x"})
        check("429 has Retry-After", r.status_code == 429 and "retry-after" in r.headers)

        r = await c.get("/admin/routes")
        check("admin needs token", r.status_code == 403)

        # Canary: 100% to v2 -> responses served by v2.
        await c.put("/admin/routes/tts", headers=ADMIN,
                    json={"stable": "v1", "canary": "v2", "canary_pct": 100})
        await asyncio.sleep(2.2)  # route cache TTL
        r = await c.post("/v1/tts", headers=h(ENT), json={"text": "canary"})
        check("canary routes to v2", r.headers.get("x-model-version") == "v2")

        # Break v2 in the model fleet: the gateway must fall back to v1 and the
        # client must still see a success.
        httpx.post("http://localhost:9100/_chaos", json={"v2_error_rate": 1.0})
        r = await c.post("/v1/tts", headers=h(ENT), json={"text": "canary is broken"})
        check("canary failure falls back to stable",
              r.status_code == 200 and r.headers.get("x-model-version") == "v1")
        httpx.post("http://localhost:9100/_chaos", json={"v2_error_rate": 0})

        await c.put("/admin/routes/tts", headers=ADMIN, json={"stable": "v1"})  # reset
        await asyncio.sleep(2.2)
        r = await c.post("/v1/tts", headers=h(ENT), json={"text": "back to stable"})
        check("reset to stable", r.headers.get("x-model-version") == "v1")

    # WebSocket streaming
    import websockets

    async with websockets.connect(f"ws://localhost:8080/v1/llm/stream?api_key={ENT}") as ws:
        await ws.send(json.dumps({"messages": [{"role": "user", "content": "stream"}], "max_tokens": 16}))
        tokens, done = 0, False
        while not done:
            msg = json.loads(await ws.recv())
            done = msg.get("done", False)
            tokens += "token" in msg
        check("websocket streaming", tokens > 0 and done, f"{tokens} tokens")

    # gRPC
    try:
        import grpc

        from gateway.proto import inference_pb2 as pb
        from gateway.proto import inference_pb2_grpc as pb_grpc
    except ImportError:
        print("SKIP  gRPC (generate stubs: python -m grpc_tools.protoc -I. --python_out=. "
              "--grpc_python_out=. gateway/proto/inference.proto)")
        return
    async with grpc.aio.insecure_channel("localhost:50051") as ch:
        stub = pb_grpc.InferenceStub(ch)
        md = (("x-api-key", ENT),)
        res = await stub.Infer(pb.InferRequest(model="tts", payload_json='{"text":"grpc"}'), metadata=md)
        check("grpc unary", json.loads(res.body_json)["audio_bytes"] > 0)
        n = 0
        async for tok in stub.StreamLLM(
            pb.InferRequest(model="llm", payload_json='{"messages":[{"role":"user","content":"x"}]}'),
            metadata=md,
        ):
            n += not tok.done
        check("grpc streaming", n > 0, f"{n} tokens")
        try:
            await stub.Infer(pb.InferRequest(model="tts", payload_json="{}"), metadata=(("x-api-key", "bad"),))
            check("grpc bad key rejected", False)
        except grpc.aio.AioRpcError as e:
            check("grpc bad key rejected", e.code() == grpc.StatusCode.UNAUTHENTICATED)

    print("\nALL SMOKE CHECKS PASSED")


if __name__ == "__main__":
    asyncio.run(main())
