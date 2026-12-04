"""运行配置：全部可通过环境变量覆盖，便于本地脚本与 Docker Compose 使用。"""

from __future__ import annotations

import os
from pathlib import Path


def _path(name: str, default: str) -> Path:
    return Path(os.environ.get(name, default))


DB_DIR: Path = _path("DRILL_DB_DIR", str(Path(__file__).resolve().parent.parent / "data"))
CONTROLLER_DB: Path = _path("DRILL_CONTROLLER_DB", str(DB_DIR / "controller.db"))
API_DB: Path = _path("DRILL_API_DB", str(DB_DIR / "k8s_api.db"))

# 控制器访问“模拟 Kubernetes API Server”的基址。
# 本地双进程：http://127.0.0.1:8001；Compose：http://api:8001
K8S_API_BASE_URL: str = os.environ.get("K8S_API_BASE_URL", "http://127.0.0.1:8001").rstrip("/")

HTTP_TIMEOUT_SECONDS: float = float(os.environ.get("DRILL_HTTP_TIMEOUT", "10"))

# 演练默认场景：2026 年纽约秋季拨回日（11 月第一个周日 = 2026-11-01）
DEFAULT_TIMEZONE = "America/New_York"
DEFAULT_LOCAL_TIME = "01:30"
DEFAULT_DATES = ["2026-11-01"]
DEFAULT_INITIAL_CLOCK = "2026-11-01T04:00:00+00:00"
DEFAULT_OUTAGE_START = "2026-11-01T05:00:00+00:00"   # 停摆开始（覆盖第一次 01:30=05:30Z 前）
DEFAULT_OUTAGE_END = "2026-11-01T07:30:00+00:00"     # 恢复（覆盖第二次 01:30=06:30Z 之后）
DEFAULT_CATCHUP_DEADLINE = "2026-11-01T12:00:00+00:00"  # 补跑截止时刻
DEFAULT_NAMESPACE = "inspection"
