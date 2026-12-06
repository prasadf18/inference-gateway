FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PROMETHEUS_MULTIPROC_DIR=/tmp/prom

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY gateway gateway
COPY mockmodels mockmodels
COPY workers workers

# Generate gRPC stubs at build time so they never drift from the .proto.
RUN python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. gateway/proto/inference.proto

EXPOSE 8000 50051
CMD ["sh", "-c", "rm -rf $PROMETHEUS_MULTIPROC_DIR && mkdir -p $PROMETHEUS_MULTIPROC_DIR && exec uvicorn gateway.main:app --host 0.0.0.0 --port 8000 --workers ${WORKERS:-2} --loop uvloop --http httptools --no-access-log"]
