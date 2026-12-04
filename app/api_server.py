"""模拟 Kubernetes API Server（Batch/v1 Job）。

仅实现演练需要的最小表面：

* ``GET  /health``
* ``GET  /apis/batch/v1/namespaces/{ns}/jobs``（支持 ``labelSelector``）
* ``POST /apis/batch/v1/namespaces/{ns}/jobs``（按 name 与 slot 标签双重去重）
* ``GET  /apis/batch/v1/namespaces/{ns}/jobs/{name}``
* ``DELETE /apis/batch/v1/namespaces/{ns}/jobs/{name}``（巡检 Job 清理入口）
* ``POST /sim/reset``、``GET /sim/jobs``、``GET /sim/requests``（演练核对用）

它是**独立进程/容器**，控制器通过 HTTP 调用它；调用额度由控制器每轮计数。
"""

from __future__ import annotations

import re
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from fastapi.middleware.cors import CORSMiddleware

from . import settings
from .k8s_store import JobAlreadyExists, K8sStore

_LABEL_SLOT = "drill/slot-uid"
_NAME_RE = re.compile(r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")

store = K8sStore(settings.API_DB)


@asynccontextmanager
async def lifespan(app: FastAPI):
    store.init_schema()
    store.log_request("STARTUP", "/", 200, f"simulated k8s api ready, db={settings.API_DB}")
    yield


app = FastAPI(
    title="模拟 Kubernetes API Server — CronJob 补跑演练",
    version="1.0.0",
    description=(
        "本地演练用的 K8s Batch/v1 Job API 替身。控制器（app.main）通过 HTTP 调用本服务；"
        "所有请求与 Job 持久化在独立 SQLite 文件中。"
    ),
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.middleware("http")
async def log_requests(request: Request, call_next):
    try:
        response = await call_next(request)
        status = response.status_code
    except Exception as exc:  # noqa: BLE001
        store.log_request(request.method, request.url.path, 500, repr(exc))
        raise
    if request.url.path.startswith(("/apis/", "/sim/")):
        store.log_request(request.method, request.url.path, status)
    return response


def _k8s_error(status: int, reason: str, message: str, code: int | None = None) -> JSONResponse:
    return JSONResponse(
        status_code=status,
        content={
            "kind": "Status",
            "apiVersion": "v1",
            "metadata": {},
            "status": "Failure",
            "reason": reason,
            "message": message,
            "code": code or status,
        },
    )


@app.get("/health", tags=["模拟 API"])
def health() -> dict[str, Any]:
    return {"status": "ok", "service": "simulated-k8s-api", "jobs": store.count()}


@app.get("/sim/state", tags=["演练核对"])
def sim_state() -> dict[str, Any]:
    return {"jobs_count": store.count(), "jobs": store.list_jobs(), "requests": store.list_requests()}


@app.get("/sim/jobs", tags=["演练核对"])
def sim_jobs(namespace: str | None = None) -> dict[str, Any]:
    jobs = store.list_jobs(namespace=namespace)
    return {"count": len(jobs), "items": jobs}


@app.get("/sim/requests", tags=["演练核对"])
def sim_requests() -> dict[str, Any]:
    reqs = store.list_requests()
    return {"count": len(reqs), "items": reqs}


@app.post("/sim/reset", tags=["演练核对"])
def sim_reset() -> dict[str, Any]:
    store.reset()
    store.log_request("POST", "/sim/reset", 200, "all jobs and request logs cleared")
    return {"reset": True, "jobs_count": store.count()}


@app.get("/apis/batch/v1/namespaces/{namespace}/jobs", tags=["K8s API"])
def list_jobs(namespace: str, labelSelector: str | None = None) -> dict[str, Any]:
    items = store.list_jobs(namespace=namespace, label_selector=labelSelector)
    return {
        "apiVersion": "batch/v1",
        "kind": "JobList",
        "metadata": {"resourceVersion": "1"},
        "items": items,
    }


@app.post("/apis/batch/v1/namespaces/{namespace}/jobs", tags=["K8s API"])
async def create_job(namespace: str, request: Request) -> JSONResponse:
    try:
        body = await request.json()
    except Exception:  # noqa: BLE001
        return _k8s_error(400, "BadRequest", "request body must be JSON")

    metadata = body.get("metadata") or {}
    name = metadata.get("name")
    if not name or not _NAME_RE.match(name) or len(name) > 63:
        return _k8s_error(
            422, "Invalid",
            f"Job name {name!r} 不符合 K8s 命名规则（小写字母/数字/连字符，<=63）",
        )
    if metadata.get("namespace") and metadata["namespace"] != namespace:
        return _k8s_error(422, "Invalid", "metadata.namespace 与路径 namespace 不一致")
    labels = metadata.get("labels") or {}
    if not labels.get(_LABEL_SLOT):
        return _k8s_error(422, "Invalid", f"缺少标签 {_LABEL_SLOT}（演练幂等键）")

    # 以路径 namespace 为准落库
    body.setdefault("metadata", {})["namespace"] = namespace
    try:
        job = store.insert_job(body)
    except JobAlreadyExists as exc:
        return _k8s_error(
            409, "AlreadyExists",
            f"Job {exc.name} 已存在（slot={exc.slot_uid}）；每个计划点最多一个 Job",
        )
    except ValueError as exc:
        return _k8s_error(422, "Invalid", str(exc))

    return JSONResponse(status_code=201, content=job)


@app.get("/apis/batch/v1/namespaces/{namespace}/jobs/{name}", tags=["K8s API"])
def get_job(namespace: str, name: str) -> JSONResponse:
    job = store.get_job(name)
    if job is None or job.get("metadata", {}).get("namespace") != namespace:
        return _k8s_error(404, "NotFound", f"Job {name} not found in namespace {namespace}")
    return JSONResponse(status_code=200, content=job)


@app.delete("/apis/batch/v1/namespaces/{namespace}/jobs/{name}", tags=["K8s API"])
def delete_job(namespace: str, name: str) -> JSONResponse:
    """删除指定 Job（K8s 风格：不存在也返回成功的 Delete 状态对象）。"""
    job = store.get_job(name)
    if job is None or job.get("metadata", {}).get("namespace") != namespace:
        # 与真实 K8s 一致：DELETE 不存在对象返回 404，由调用方决定如何对账
        return _k8s_error(404, "NotFound", f"Job {name} not found in namespace {namespace}")
    removed = store.delete_job(name)
    status_code = 200 if removed else 404
    return JSONResponse(
        status_code=status_code,
        content={
            "kind": "Status",
            "apiVersion": "v1",
            "status": "Success" if removed else "Failure",
            "details": {"name": name, "kind": "jobs"},
        },
    )
