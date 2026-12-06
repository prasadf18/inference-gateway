"""gRPC front-end. Same pipeline as HTTP, so auth/limits/canary all apply."""

import json
from contextlib import aclosing

import grpc

from gateway.proto import inference_pb2 as pb
from gateway.proto import inference_pb2_grpc as pb_grpc

from .errors import GatewayError
from .security import extract_key
from .service import Gateway

_CODES = {
    400: grpc.StatusCode.INVALID_ARGUMENT,
    401: grpc.StatusCode.UNAUTHENTICATED,
    403: grpc.StatusCode.PERMISSION_DENIED,
    404: grpc.StatusCode.NOT_FOUND,
    429: grpc.StatusCode.RESOURCE_EXHAUSTED,
    502: grpc.StatusCode.UNAVAILABLE,
    503: grpc.StatusCode.UNAVAILABLE,
    504: grpc.StatusCode.DEADLINE_EXCEEDED,
}


class InferenceService(pb_grpc.InferenceServicer):
    def __init__(self, gw: Gateway):
        self.gw = gw

    async def _ident(self, context):
        md = {k: v for k, v in context.invocation_metadata()}
        try:
            return await self.gw.authenticate(extract_key(md))
        except GatewayError as exc:
            await context.abort(_CODES.get(exc.status, grpc.StatusCode.INTERNAL), exc.message)

    @staticmethod
    def _payload(request, context):
        try:
            return json.loads(request.payload_json or "{}")
        except json.JSONDecodeError:
            return None

    async def Infer(self, request, context):
        ident = await self._ident(context)
        payload = self._payload(request, context)
        if payload is None:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "payload_json is not valid JSON")
        try:
            res = await self.gw.infer(ident, request.model, payload, "grpc")
        except GatewayError as exc:
            await context.abort(_CODES.get(exc.status, grpc.StatusCode.INTERNAL), exc.message)
        return pb.InferResponse(
            body_json=json.dumps(res.body), version=res.version, request_id=res.request_id
        )

    async def StreamLLM(self, request, context):
        ident = await self._ident(context)
        payload = self._payload(request, context)
        if payload is None:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "payload_json is not valid JSON")
        try:
            async with aclosing(self.gw.infer_stream(ident, "llm", payload, "grpc")) as stream:
                async for chunk in stream:
                    yield pb.Token(
                        text=chunk.get("token", ""),
                        done=bool(chunk.get("done")),
                        output_tokens=chunk.get("output_tokens", 0),
                    )
        except GatewayError as exc:
            await context.abort(_CODES.get(exc.status, grpc.StatusCode.INTERNAL), exc.message)


async def start_grpc(gw: Gateway, port: int) -> grpc.aio.Server:
    server = grpc.aio.server(options=[("grpc.so_reuseport", 1)])
    pb_grpc.add_InferenceServicer_to_server(InferenceService(gw), server)
    server.add_insecure_port(f"[::]:{port}")
    await server.start()
    return server
