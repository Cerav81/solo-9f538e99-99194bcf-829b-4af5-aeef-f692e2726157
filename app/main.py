"""CronJob 补跑演练控制器 —— FastAPI 应用（/docs 是值班员的操作面）。

标准操作顺序（也写进 README）：

1. ``POST /api/drill/config`` 在 /docs 中填写/确认停摆区间与补跑时限（默认即
   2026-11-01 纽约秋季拨回日的双 01:30 场景），提交后生成两个 UTC 计划点；
2. ``POST /api/clock/advance`` 把虚拟时钟推进到停摆区间终点（恢复时刻）之后；
3. （可选）``POST /api/fault`` 注入“未落库断开”或“丢回执”；
4. ``POST /api/controller/round`` 每轮设置 API 调用额度并执行对账补跑；
   额度用尽就再发起下一轮；
5. 故障后可 ``POST /api/controller/restart``（进程内重载）或在 Compose 中
   ``docker compose restart controller``（真实进程重启，SQLite 状态保留）；
6. ``GET /api/slots``、``GET /api/rounds/{id}``、``GET /api/calls``、
   ``GET /api/overview`` 查看各计划点建成情况与各轮调用台账。
"""

from __future__ import annotations

import os
import threading
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Any

import httpx
from fastapi import Body, FastAPI, HTTPException
from fastapi.responses import PlainTextResponse

from . import settings
from .cleanup import run_cleanup_batch
from .controller_db import ControllerStore
from .k8s_client import DrillK8sClient
from .reconcile import run_round
from .schemas import (
    CleanupBatchIn,
    ClockAdvanceIn,
    DrillConfigIn,
    FaultIn,
    RoundIn,
)
from .timeplan import build_plan, describe_slot, parse_iso_utc, to_iso_utc

store = ControllerStore(settings.CONTROLLER_DB)
client = DrillK8sClient(settings.K8S_API_BASE_URL, store)

# 补跑轮次与清理批次共用的进程内动作锁：二者都会改计划点状态/调 API，
# 串行化后可保证“已存档计划点不会再被补跑建成 Job”，即使两个请求同时到达。
_action_lock = threading.RLock()


@asynccontextmanager
async def lifespan(app: FastAPI):
    store.init_schema()
    store.add_event(
        "controller_startup",
        detail=f"pid={os.getpid()} db={settings.CONTROLLER_DB} api={settings.K8S_API_BASE_URL}",
    )
    yield
    client.close()
    store.close()


app = FastAPI(
    title="纽约 01:30 CronJob 补跑演练 · 控制器",
    version="1.0.0",
    description=(
        "FastAPI + SQLite 的本地 CronJob 补跑演练台。\n\n"
        "**场景**：纽约 America/New_York 每天 01:30 的 Kubernetes 巡检；"
        "2026-11-01 秋季拨回，当天两个 01:30 分别对应 05:30Z(EDT) 与 06:30Z(EST)。\n\n"
        "**流程**：配置停摆区间/补跑时限 → 推进时钟 → （可选）注入故障 → 按额度跑恢复轮次 "
        "→ 查询计划点与调用台账。"
    ),
    openapi_tags=[
        {"name": "概览", "description": "服务信息与健康检查"},
        {"name": "演练控制", "description": "初始化/重置演练场景：填写停摆区间与补跑时限"},
        {"name": "时钟", "description": "手动推进演练用虚拟时钟"},
        {"name": "故障注入", "description": "模拟创建请求未落库断开 / 建成后丢回执"},
        {"name": "控制器轮次", "description": "按 API Server 调用额度执行恢复轮次、重启控制器"},
        {"name": "Job 批量清理", "description": "按计划点 ID 批量清理已完成巡检 Job（先存档后删除，可模拟存档失败）"},
        {"name": "查询", "description": "计划点建成状态、轮次与逐次 API 调用台账、Markdown 报告"},
        {"name": "K8s API", "description": "被模拟的 Kubernetes Batch/v1 Job API"},
        {"name": "模拟 API", "description": "模拟 API Server 自身健康检查"},
        {"name": "演练核对", "description": "直接核对模拟 API 中的 Job 与请求日志"},
    ],
    lifespan=lifespan,
)

# /docs 中 POST /api/drill/config 的预填示例（值班员可直接改停摆区间与补跑时限）
CONFIG_DOC_EXAMPLE: dict[str, Any] = {
    "timezone": "America/New_York",
    "local_time": "01:30",
    "dates": ["2026-11-01"],
    "initial_clock": "2026-11-01T04:00:00Z",
    "outage_start": "2026-11-01T05:00:00Z",
    "outage_end": "2026-11-01T07:30:00Z",
    "catchup_deadline": "2026-11-01T12:00:00Z",
    "namespace": "inspection",
}


# --------------------------------------------------------------------------- helpers
def _outage_view(cfg: dict[str, Any] | None, now_iso: str | None) -> dict[str, Any]:
    if not cfg or not now_iso:
        return {}
    now = parse_iso_utc(now_iso)
    start = parse_iso_utc(cfg["outage_start_utc"])
    end = parse_iso_utc(cfg["outage_end_utc"])
    return {
        "outage_start_utc": cfg["outage_start_utc"],
        "outage_end_utc": cfg["outage_end_utc"],
        "catchup_deadline_utc": cfg["catchup_deadline_utc"],
        "clock_utc": now_iso,
        "in_outage": start <= now < end,
        "recovered": now >= end,
        "past_deadline": now > parse_iso_utc(cfg["catchup_deadline_utc"]),
    }


def _config_payload(body: DrillConfigIn) -> dict[str, Any]:
    try:
        initial = parse_iso_utc(body.initial_clock)
        outage_start = parse_iso_utc(body.outage_start)
        outage_end = parse_iso_utc(body.outage_end)
        deadline = parse_iso_utc(body.catchup_deadline)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=f"时间格式无法解析: {exc}") from exc

    if outage_start >= outage_end:
        raise HTTPException(status_code=422, detail="outage_start 必须早于 outage_end")
    if deadline < outage_end:
        # 允许 deadline 早于恢复时刻（用于演示全部过期跳过），但给出明确字段语义即可。
        pass
    try:
        plan = build_plan(body.timezone, body.local_time, body.dates)
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=422, detail=f"计划生成失败: {exc}") from exc
    if not plan:
        raise HTTPException(status_code=422, detail="给定日期没有生成任何计划点")

    return {
        "timezone": body.timezone,
        "local_time": body.local_time,
        "dates": body.dates,
        "namespace": body.namespace,
        "initial_clock_utc": to_iso_utc(initial),
        "outage_start_utc": to_iso_utc(outage_start),
        "outage_end_utc": to_iso_utc(outage_end),
        "catchup_deadline_utc": to_iso_utc(deadline),
    }, plan


# --------------------------------------------------------------------------- meta
@app.get("/", tags=["概览"])
def root() -> dict[str, Any]:
    return {
        "service": "cron-drill-controller",
        "docs": "/docs",
        "health": "/api/health",
        "workflow": [
            "POST /api/drill/config 填写停摆区间与补跑时限",
            "POST /api/clock/advance 推进虚拟时钟到恢复时刻",
            "POST /api/fault 可选：注入断开/丢回执故障",
            "POST /api/controller/round 按 API 额度执行恢复轮次",
            "POST /api/controller/restart 重启控制器（或 docker compose restart controller）",
            "POST /api/cleanup/batch 按计划点 ID 批量清理巡检 Job（先存档后删除）",
            "GET /api/archives 查看已清理 Job 的存档执行结果",
            "GET /api/overview 查看计划点建成情况与各轮调用",
        ],
    }


@app.get("/api/health", tags=["概览"])
def health() -> dict[str, Any]:
    api_status: dict[str, Any] = {"reachable": False}
    try:
        api_status = {"reachable": True, **client.health()}
    except Exception as exc:  # noqa: BLE001
        api_status = {"reachable": False, "error": repr(exc)}
    return {
        "controller": "ok",
        "pid": os.getpid(),
        "db": settings.CONTROLLER_DB,
        "api_base_url": settings.K8S_API_BASE_URL,
        "api_server": api_status,
    }


# --------------------------------------------------------------------------- config
@app.post("/api/drill/config", tags=["演练控制"], summary="配置停摆区间、补跑时限并生成计划")
def configure_drill(
    body: DrillConfigIn = Body(
        ...,
        openapi_examples={
            "fallback_2026_11_01": {
                "summary": "2026 纽约秋季拨回日：当天两个 01:30（05:30Z EDT / 06:30Z EST）",
                "value": CONFIG_DOC_EXAMPLE,
            },
            "expired_skip_demo": {
                "summary": "补跑时限早于恢复时刻：两个计划点过期跳过（自测 S2）",
                "value": {**CONFIG_DOC_EXAMPLE, "catchup_deadline": "2026-11-01T06:00:00Z"},
            },
        },
    ),
) -> dict[str, Any]:
    payload, plan = _config_payload(body)
    store.save_config(payload, payload["initial_clock_utc"])
    store.replace_slots(plan)
    # 同步清空模拟 API 中可能残留的 Job（每个场景从零开始）
    api_reset = {"ok": True}
    try:
        api_reset = client.sim_reset()
    except Exception as exc:  # noqa: BLE001
        api_reset = {"ok": False, "error": repr(exc)}
    double_days = sorted({s.local_date for s in plan if len(
        [p for p in plan if p.local_date == s.local_date]) > 1})
    store.add_event(
        "config_reset",
        detail=(
            f"dates={payload['dates']} slots={len(plan)} double_occurrence_days={double_days} "
            f"outage=[{payload['outage_start_utc']},{payload['outage_end_utc']}] "
            f"deadline={payload['catchup_deadline_utc']} api_reset={api_reset.get('ok')}"
        ),
        virtual_time=payload["initial_clock_utc"],
    )
    return {
        "config": payload,
        "clock": store.get_clock(),
        "slots": [s.to_dict() for s in plan],
        "slot_descriptions": [describe_slot(s) for s in plan],
        "api_reset": api_reset,
        "next_hint": "调用 POST /api/clock/advance 把时钟推进到 outage_end 之后",
    }


@app.post("/api/drill/reset", tags=["演练控制"], summary="按已保存配置重置演练（清轮次/Job）")
def reset_drill() -> dict[str, Any]:
    cfg = store.get_config()
    if cfg is None:
        raise HTTPException(status_code=409, detail="尚未配置演练，请先 POST /api/drill/config")
    plan = build_plan(cfg["timezone"], cfg["local_time"], cfg["dates"])
    store.set_clock(cfg["initial_clock_utc"])
    store.replace_slots(plan)
    try:
        api_reset = client.sim_reset()
    except Exception as exc:  # noqa: BLE001
        api_reset = {"ok": False, "error": repr(exc)}
    store.add_event("drill_reset", detail=f"slots={len(plan)} api_reset={api_reset.get('ok')}",
                    virtual_time=cfg["initial_clock_utc"])
    return {"reset": True, "config": cfg, "slots": [s.to_dict() for s in plan], "api_reset": api_reset}


@app.get("/api/drill/config", tags=["查询"], summary="读取当前演练配置")
def get_config() -> dict[str, Any]:
    cfg = store.get_config()
    if cfg is None:
        return {"configured": False}
    return {"configured": True, "config": cfg, "outage": _outage_view(cfg, store.get_clock())}


# --------------------------------------------------------------------------- clock
@app.get("/api/clock", tags=["时钟"], summary="读取虚拟时钟与停摆状态")
def get_clock() -> dict[str, Any]:
    cfg = store.get_config()
    now = store.get_clock()
    return {"clock_utc": now, "outage": _outage_view(cfg, now)}


@app.post("/api/clock/advance", tags=["时钟"], summary="推进虚拟时钟（按分钟/秒或指定时刻）")
def advance_clock(body: ClockAdvanceIn) -> dict[str, Any]:
    cfg = store.get_config()
    if cfg is None:
        raise HTTPException(status_code=409, detail="尚未配置演练，请先 POST /api/drill/config")
    current = parse_iso_utc(store.get_clock() or cfg["initial_clock_utc"])

    if body.to is not None:
        try:
            target = parse_iso_utc(body.to)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=f"to 时间无法解析: {exc}") from exc
    else:
        delta_seconds = (body.minutes or 0.0) * 60.0 + (body.seconds or 0.0)
        if delta_seconds <= 0:
            raise HTTPException(status_code=422, detail="请提供 minutes/seconds（>0）或 to")
        target = current + timedelta(seconds=delta_seconds)

    if target < current:
        raise HTTPException(status_code=422, detail="虚拟时钟只能向前推进")

    new_iso = store.set_clock(target)
    oe = parse_iso_utc(cfg["outage_end_utc"])
    os_ = parse_iso_utc(cfg["outage_start_utc"])
    became_due = [
        s for s in store.list_slots()
        if parse_iso_utc(s["utc_scheduled"]) <= target
        and parse_iso_utc(s["utc_scheduled"]) > current
    ]
    store.add_event(
        "clock_advance",
        detail=f"{to_iso_utc(current)} -> {new_iso}",
        virtual_time=new_iso,
    )
    return {
        "previous_utc": to_iso_utc(current),
        "clock_utc": new_iso,
        "advanced_seconds": (target - current).total_seconds(),
        "crossed_outage_start": current < os_ <= target,
        "crossed_outage_end": current < oe <= target,
        "outage": _outage_view(cfg, new_iso),
        "became_due_slots": [
            {"slot_uid": s["slot_uid"], "utc_scheduled": s["utc_scheduled"],
             "job_name": s["job_name"], "status": s["status"]}
            for s in became_due
        ],
        "next_hint": (
            "已到恢复时刻，可以 POST /api/controller/round"
            if target >= oe else "尚未到达 outage_end，恢复轮次会被拒绝；请继续推进时钟"
        ),
    }


# --------------------------------------------------------------------------- fault
@app.get("/api/fault", tags=["故障注入"], summary="查看当前故障注入状态")
def get_fault() -> dict[str, Any]:
    fault = store.get_fault()
    active = fault["mode"] != "off" and bool(fault["armed"])
    return {**fault, "active": active}


@app.post("/api/fault", tags=["故障注入"], summary="设置下一次创建的故障（断开/丢回执）")
def set_fault(body: FaultIn) -> dict[str, Any]:
    if body.mode == "off":
        fault = store.set_fault("off", False, body.one_shot)
    else:
        fault = store.set_fault(body.mode, True, body.one_shot)
    store.add_event("fault_set", detail=f"mode={body.mode} armed={fault['armed']}",
                    virtual_time=store.get_clock())
    return {
        "fault": {**fault, "active": fault["mode"] != "off" and bool(fault["armed"])},
        "description": {
            "disconnect_before_write": "下一次创建在请求落库前模拟断开：API 无 Job，控制器记 failed，下轮重查重建",
            "drop_response_after_commit": "下一次创建真实落库但回执丢失：控制器记 uncertain，重启后查询对账去重",
            "off": "关闭故障注入",
        }.get(body.mode),
    }


# --------------------------------------------------------------------------- controller
@app.post("/api/controller/round", tags=["控制器轮次"],
          summary="执行一个恢复轮次（设置本轮 API 调用额度）")
def run_controller_round(body: RoundIn) -> dict[str, Any]:
    cfg = store.get_config()
    if cfg is None:
        raise HTTPException(status_code=409, detail="尚未配置演练，请先 POST /api/drill/config")
    now_iso = store.get_clock()
    now = parse_iso_utc(now_iso)
    outage_end = parse_iso_utc(cfg["outage_end_utc"])
    if now < outage_end:
        raise HTTPException(
            status_code=409,
            detail=(
                f"虚拟时钟 {now_iso} 早于停摆区间终点 {cfg['outage_end_utc']}；"
                "控制器仍处于停摆区间，请先用 POST /api/clock/advance 推进到恢复时刻"
            ),
        )
    try:
        with _action_lock:
            result = run_round(store, client, quota=body.quota, now=now, note=body.note)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    result["clock_utc"] = now_iso
    result["fault_after_round"] = store.get_fault()
    return result


@app.post("/api/controller/restart", tags=["控制器轮次"],
          summary="重启控制器运行时（从 SQLite 恢复全部状态）")
def restart_controller() -> dict[str, Any]:
    global client
    try:
        client.close()
    except Exception:  # noqa: BLE001
        pass
    client = DrillK8sClient(settings.K8S_API_BASE_URL, store)
    event_id = store.add_event(
        "controller_restart",
        detail=f"in-process runtime reloaded; pid={os.getpid()}; state loaded from {settings.CONTROLLER_DB}",
        virtual_time=store.get_clock(),
    )
    return {
        "restarted": True,
        "pid": os.getpid(),
        "event_id": event_id,
        "api_base_url": settings.K8S_API_BASE_URL,
        "clock_utc": store.get_clock(),
        "slots_persisted": len(store.list_slots()),
        "rounds_persisted": len(store.list_rounds(limit=1000)),
        "note": "本端点为进程内重启演练；真实进程重启可用 docker compose restart controller，状态同样在 SQLite 卷中保留",
    }


@app.get("/api/controller/events", tags=["查询"], summary="控制器生命周期事件（启动/重启/配置/时钟）")
def controller_events() -> dict[str, Any]:
    return {"items": store.list_events(limit=100)}


# --------------------------------------------------------------------------- cleanup
@app.post("/api/cleanup/batch", tags=["Job 批量清理"],
          summary="按计划点 ID 批量清理巡检 Job（先把实际对象存入控制器 SQLite，再删除）")
def cleanup_batch(body: CleanupBatchIn) -> dict[str, Any]:
    cfg = store.get_config()
    if cfg is None:
        raise HTTPException(status_code=409, detail="尚未配置演练，请先 POST /api/drill/config")
    now_iso = store.get_clock()
    if not now_iso:
        raise HTTPException(status_code=409, detail="虚拟时钟尚未初始化")

    requested = list(dict.fromkeys(body.slot_uids))
    known = {s["slot_uid"] for s in store.list_slots()}
    unknown = [u for u in requested if u not in known]
    if unknown:
        raise HTTPException(
            status_code=422,
            detail=f"以下 slot_uid 不属于当前演练计划: {unknown}；"
                   "可先 GET /api/slots 查看可选计划点",
        )
    fault_targets = body.simulate_archive_failure_for or []
    unknown_fault = [u for u in fault_targets if u not in known]
    if unknown_fault:
        raise HTTPException(
            status_code=422,
            detail=f"simulate_archive_failure_for 中的 slot_uid 不在计划内: {unknown_fault}",
        )

    # 与补跑轮次互斥；存档失败故障随本批一次性武装、逐项消费
    with _action_lock:
        if fault_targets:
            store.set_archive_fault(fault_targets)
        try:
            result = run_cleanup_batch(
                store, client, slot_uids=requested, now=parse_iso_utc(now_iso),
                note=body.note,
            )
        finally:
            store.clear_archive_fault()
    result["simulate_archive_failure_for"] = fault_targets
    return result


@app.get("/api/cleanup/batches", tags=["Job 批量清理"], summary="清理批次历史（含重启后续跑记录）")
def list_cleanup_batches() -> dict[str, Any]:
    batches = store.list_cleanup_batches(limit=100)
    for b in batches:
        b["items"] = store.list_cleanup_items(b["id"])
    return {"count": len(batches), "items": batches}


@app.get("/api/cleanup/batches/{batch_id}", tags=["Job 批量清理"],
         summary="单个清理批次详情与逐项回执")
def get_cleanup_batch(batch_id: int) -> dict[str, Any]:
    batch = store.get_cleanup_batch(batch_id)
    if batch is None:
        raise HTTPException(status_code=404, detail=f"清理批次 {batch_id} 不存在")
    return {
        "batch": batch,
        "items": store.list_cleanup_items(batch_id),
        "api_calls": [
            c for c in store.list_calls(limit=2000)
            if c.get("cleanup_batch_id") == batch_id
        ],
    }


@app.get("/api/archives", tags=["Job 批量清理"],
         summary="已存档的 Job 执行结果（实际 Job 名/完成时间/终态/完整对象）")
def list_archives(slot_uid: str | None = None) -> dict[str, Any]:
    archives = store.list_archives()
    if slot_uid:
        archives = [a for a in archives if a["slot_uid"] == slot_uid]
    return {"count": len(archives), "items": archives}


@app.get("/api/archives/{slot_uid}", tags=["Job 批量清理"],
         summary="按计划点查询单个 Job 存档（Job 删除后仍可查到执行结果）")
def get_archive(slot_uid: str) -> dict[str, Any]:
    archive = store.get_archive(slot_uid)
    if archive is None:
        raise HTTPException(status_code=404, detail=f"计划点 {slot_uid} 尚无 Job 存档")
    return archive


# --------------------------------------------------------------------------- queries
@app.get("/api/slots", tags=["查询"], summary="各计划点及是否实际建成（含清理存档信息）")
def list_slots(status: str | None = None) -> dict[str, Any]:
    slots = store.list_slots()
    if status:
        slots = [s for s in slots if s["status"] == status]
    for s in slots:
        archive = store.get_archive(s["slot_uid"])
        s["archive"] = None if archive is None else {
            "archived": True,
            "job_name": archive["job_name"],
            "completion_time": archive["completion_time"],
            "terminal_phase": archive["terminal_phase"],
            "delete_status": archive["delete_status"],
            "source": archive["source"],
            "archived_real": archive["archived_real"],
        }
    return {"count": len(slots), "items": slots}


@app.get("/api/rounds", tags=["查询"], summary="各轮次及调用量")
def list_rounds() -> dict[str, Any]:
    rounds = store.list_rounds(limit=200)
    for r in rounds:
        r["query_calls"] = sum(
            1 for c in store.list_calls(r["id"]) if c["kind"] == "query"
        )
        r["create_calls"] = sum(
            1 for c in store.list_calls(r["id"]) if c["kind"] == "create"
        )
    return {"count": len(rounds), "items": rounds}


@app.get("/api/rounds/{round_id}", tags=["查询"], summary="单轮详情与逐次 API 调用台账")
def get_round(round_id: int) -> dict[str, Any]:
    rnd = store.get_round(round_id)
    if rnd is None:
        raise HTTPException(status_code=404, detail=f"round {round_id} 不存在")
    return {"round": rnd, "calls": store.list_calls(round_id)}


@app.get("/api/calls", tags=["查询"], summary="全部 API 调用台账（查询与创建均扣费记录）")
def list_calls(round_id: int | None = None, slot_uid: str | None = None) -> dict[str, Any]:
    calls = store.list_calls(round_id=round_id, limit=1000)
    if slot_uid:
        calls = [c for c in calls if c["slot_uid"] == slot_uid]
    return {"count": len(calls), "items": calls}


@app.get("/api/overview", tags=["查询"], summary="一屏总览：配置/时钟/计划点/轮次/故障/事件")
def overview() -> dict[str, Any]:
    cfg = store.get_config()
    clock_iso = store.get_clock()
    slots = store.list_slots()
    rounds = store.list_rounds(limit=50)
    fault = store.get_fault()
    status_counts: dict[str, int] = {}
    for s in slots:
        status_counts[s["status"]] = status_counts.get(s["status"], 0) + 1
    return {
        "configured": cfg is not None,
        "config": cfg,
        "clock_utc": clock_iso,
        "outage": _outage_view(cfg, clock_iso),
        "slot_status_counts": status_counts,
        "slots": slots,
        "rounds": rounds,
        "cleanup_batches": store.list_cleanup_batches(limit=20),
        "archives": store.list_archives(),
        "fault": {**fault, "active": fault["mode"] != "off" and bool(fault["armed"])},
        "events": store.list_events(limit=15),
    }


@app.get("/api/report", tags=["查询"], summary="生成中文 Markdown 演练报告（各计划点 + 各轮调用）",
         response_class=PlainTextResponse)
def markdown_report() -> str:
    cfg = store.get_config()
    if cfg is None:
        return "# CronJob 补跑演练报告\n\n尚未配置演练。请先 POST /api/drill/config。\n"
    lines: list[str] = []
    lines.append("# 纽约 01:30 CronJob 补跑演练报告\n")
    lines.append(f"- 时区/时刻：`{cfg['timezone']}` 每天 `{cfg['local_time']}`")
    lines.append(f"- 计划日期：{', '.join(cfg['dates'])}")
    lines.append(f"- 停摆区间(UTC)：{cfg['outage_start_utc']} ~ {cfg['outage_end_utc']}")
    lines.append(f"- 补跑截止(UTC)：{cfg['catchup_deadline_utc']}")
    lines.append(f"- 当前虚拟时钟(UTC)：{store.get_clock()}")
    lines.append("")
    lines.append("## 各计划点建成情况\n")
    lines.append("| slot_uid | 纽约本地 | UTC 瞬间 | 偏移/fold | Job 名 | 状态 | 实际 Job | 轮次 | 末次结果 |")
    lines.append("|---|---|---|---|---|---|---|---|---|")
    for s in store.list_slots():
        local = f"{s['local_date']} {s['local_clock']} {s['tz_abbr']}"
        lines.append(
            f"| {s['slot_uid']} | {local} | {s['utc_scheduled']} | "
            f"UTC{s['utc_offset_minutes']//60:+d}/f{s['fold']} | `{s['job_name']}` | "
            f"{s['status']} | {s.get('job_name_actual') or '—'} | "
            f"{s.get('created_round_id') or '—'} | {s.get('last_result') or '—'} |"
        )
    lines.append("")
    lines.append("## 各轮调用\n")
    rounds = store.list_rounds(limit=100)
    if not rounds:
        lines.append("（尚无轮次）")
    for r in reversed(rounds):
        calls = store.list_calls(r["id"])
        q = sum(1 for c in calls if c["kind"] == "query")
        c_ = sum(1 for c in calls if c["kind"] == "create")
        lines.append(
            f"### Round #{r['id']} — {r['status']}（额度 {r['quota']}，"
            f"已用 {r['calls_used']}：查询 {q} / 创建 {c_}）"
        )
        if r.get("note"):
            lines.append(f"备注：{r['note']}")
        lines.append("")
        lines.append("| seq | 类型 | 操作 | 计划点 | 方法/路径 | HTTP | 结果 | 发出 |")
        lines.append("|---|---|---|---|---|---|---|---|")
        for c in calls:
            path = c["path"]
            if len(path) > 60:
                path = path[:57] + "..."
            lines.append(
                f"| {c['seq']} | {c['kind']} | {c['op']} | {c.get('slot_uid') or '—'} | "
                f"{c['method']} `{path}` | {c.get('http_status') or '—'} | {c['result']} | "
                f"{'是' if c['request_sent'] else '否'} |"
            )
        lines.append("")
        lines.append(f"摘要：{r.get('summary') or ''}")
        lines.append("")

    archives = store.list_archives()
    lines.append("## 巡检 Job 清理存档（删除后仍可查执行结果）\n")
    if not archives:
        lines.append("（尚无清理存档）")
    else:
        lines.append("| slot_uid | 实际 Job 名 | 终态 | 完成时间 | 存档来源 | 删除状态 | 存档时间(真实) |")
        lines.append("|---|---|---|---|---|---|---|")
        for a in archives:
            lines.append(
                f"| {a['slot_uid']} | `{a['job_name']}` | {a['terminal_phase']} | "
                f"{a.get('completion_time') or '—'} | {a['source']} | "
                f"{a['delete_status']} | {a['archived_real']} |"
            )
    lines.append("")
    batches = store.list_cleanup_batches(limit=100)
    if batches:
        lines.append("### 清理批次回执\n")
        for b in reversed(batches):
            lines.append(
                f"**批次 #{b['id']}** — {b['status']}；计划点："
                f"{', '.join(b['slot_uid_list'])}；{b.get('summary') or ''}"
            )
            lines.append("")
            lines.append("| 序号 | slot_uid | Job 名 | 结果 | 是否删除 / 未删原因 |")
            lines.append("|---|---|---|---|---|")
            for it in store.list_cleanup_items(b["id"]):
                mark = "已删" if it["deleted"] else f"未删：{it['reason'] or it['outcome']}"
                lines.append(
                    f"| {it['seq']} | {it['slot_uid']} | `{it.get('job_name') or '—'}` | "
                    f"{it['outcome']} | {mark} |"
                )
            lines.append("")
    return "\n".join(lines)
