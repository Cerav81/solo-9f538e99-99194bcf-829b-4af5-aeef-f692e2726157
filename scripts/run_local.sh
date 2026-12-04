#!/usr/bin/env bash
# 本地双进程启动（不需要 Docker）：
#   模拟 API Server : http://127.0.0.1:8001  （/docs 可看模拟 K8s API）
#   控制器演练台     : http://127.0.0.1:8000  （/docs 填配置、推进时钟、跑轮次）
#
# 用法：
#   python -m venv .venv && .venv/bin/pip install -r requirements.txt
#   ./scripts/run_local.sh
# 然后另开终端运行自测：
#   .venv/bin/python scripts/self_test.py --base-url http://127.0.0.1:8000 \
#       --api-base http://127.0.0.1:8001 --restart-endpoint
# （注意：远程模式下“重启控制器”走 /api/controller/restart 进程内重载；
#   要验证真实进程重启，请直接运行不带参数的 scripts/self_test.py，它会自行拉起进程。）
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

PYTHON="${PYTHON:-python3}"
export DRILL_DB_DIR="${DRILL_DB_DIR:-$ROOT/data}"
mkdir -p "$DRILL_DB_DIR"

cleanup() {
  echo " stopping services..."
  kill "${API_PID:-}" "${CTL_PID:-}" 2>/dev/null || true
}
trap cleanup EXIT INT TERM

echo "starting simulated K8s API on http://127.0.0.1:8001 ..."
DRILL_API_DB="$DRILL_DB_DIR/k8s_api.db" \
  "$PYTHON" -m uvicorn app.api_server:app --host 127.0.0.1 --port "${API_PORT:-8001}" \
  > "$DRILL_DB_DIR/api_server.log" 2>&1 &
API_PID=$!

echo "starting controller on http://127.0.0.1:8000/docs ..."
DRILL_CONTROLLER_DB="$DRILL_DB_DIR/controller.db" \
K8S_API_BASE_URL="http://127.0.0.1:${API_PORT:-8001}" \
  "$PYTHON" -m uvicorn app.main:app --host 127.0.0.1 --port "${CTL_PORT:-8000}" \
  > "$DRILL_DB_DIR/controller.log" 2>&1 &
CTL_PID=$!

echo "both started. logs: $DRILL_DB_DIR/{api_server,controller}.log ; Ctrl-C to stop."
wait -n "$API_PID" "$CTL_PID"
