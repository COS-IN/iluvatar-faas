#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PY3_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
REPO_ROOT="$(cd "${PY3_DIR}/../../../.." && pwd)"
PROTO_SRC="${REPO_ROOT}/src/Ilúvatar/iluvatar_rpc/src/rpc/iluvatar_rpc.proto"

TAG="docker.io/local/pcall-iluvatar-action:latest"
BASE_TAG="iluvatar-pcall-base:latest"
SERVER="http"

for arg in "$@"; do
  case "$arg" in
    --tag=*) TAG="${arg#*=}" ;;
    --server=*) SERVER="${arg#*=}" ;;
    *) echo "Unknown arg: $arg" >&2; exit 1 ;;
  esac
done

DOCKER=(docker)
if ! docker info >/dev/null 2>&1; then
  DOCKER=(sudo docker)
fi

cleanup() {
  rm -f "${SCRIPT_DIR}/server.py" \
        "${SCRIPT_DIR}/gunicorn.conf.py" \
        "${SCRIPT_DIR}/Dockerfile.cpu"
}
trap cleanup EXIT

cp "${PROTO_SRC}" "${SCRIPT_DIR}/iluvatar_rpc.proto"
cp "${PY3_DIR}/gunicorn.conf.py" "${SCRIPT_DIR}/gunicorn.conf.py"
if [[ "${SERVER}" == "http" ]]; then
  cp "${PY3_DIR}/server.py" "${SCRIPT_DIR}/server.py"
elif [[ "${SERVER}" == "unix" ]]; then
  cp "${PY3_DIR}/socket_server.py" "${SCRIPT_DIR}/server.py"
else
  echo "Invalid --server=${SERVER} (expected http or unix)" >&2
  exit 1
fi
cp "${PY3_DIR}/Dockerfile.cpu" "${SCRIPT_DIR}/Dockerfile.cpu"

"${DOCKER[@]}" build -f "${SCRIPT_DIR}/Dockerfile.cpu" -t "${BASE_TAG}" "${SCRIPT_DIR}"
"${DOCKER[@]}" build --build-arg "ACTION_BASE=${BASE_TAG}" -f "${SCRIPT_DIR}/Dockerfile" -t "${TAG}" "${SCRIPT_DIR}"
echo "Built ${TAG}"
