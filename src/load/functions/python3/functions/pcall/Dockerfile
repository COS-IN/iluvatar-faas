ARG ACTION_BASE=iluvatar-action-base:latest
FROM ${ACTION_BASE}

COPY iluvatar_rpc.proto /app/iluvatar_rpc.proto
RUN python3 -m pip install --no-cache-dir grpcio-tools \
    && python3 -m grpc_tools.protoc \
        -I/app \
        --python_out=/app \
        --grpc_python_out=/app \
        /app/iluvatar_rpc.proto \
    && python3 -m pip uninstall -y grpcio-tools \
    && rm -f /app/iluvatar_rpc.proto
