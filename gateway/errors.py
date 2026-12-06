class GatewayError(Exception):
    """An error that maps cleanly to an HTTP status, a gRPC code and a JSON body."""

    def __init__(
        self,
        status: int,
        code: str,
        message: str,
        headers: dict[str, str] | None = None,
    ):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.headers = headers or {}
        self.request_id: str | None = None

    def body(self) -> dict:
        return {"error": {"code": self.code, "message": self.message}}


class UpstreamError(Exception):
    """The model fleet failed. `status` is what the gateway should surface."""

    def __init__(self, status: int, code: str, message: str):
        super().__init__(message)
        self.status = status
        self.code = code
