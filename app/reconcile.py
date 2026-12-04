"""控制器调和循环：以“轮（round）”为单位推进补跑。

每一轮：

1. 先做**本地过期清扫**：已到点但未建成、且当前虚拟时钟已超过补跑截止时刻的
   计划点，直接标记 ``skipped_expired``（不消耗 API 额度）。
2. 按 UTC 顺序取出到点且可重试的计划点（scheduled / failed / uncertain）。
3. 每个计划点先 ``查询``（按 slot-uid 标签）再决定是否 ``创建``；
   每一次 API 调用（查询或创建）都计入本轮 ``quota``，额度用尽立即停止，
   剩余计划点/未完成动作留到下一轮（下一轮可重新设置额度）。
4. 故障语义：
   - 创建前断开        -> 计划点 ``failed``，下轮重新查询后创建；
   - 建成后丢回执      -> 计划点 ``uncertain``，下轮先查询对账，发现已存在即
                          标记 ``created``，不再创建（每时刻最多一个 Job）；
   - 409 AlreadyExists -> 同样对账为 created。
"""

from __future__ import annotations

import json
from typing import Any, Protocol

from .controller_db import ControllerStore
from .k8s_client import (
    AlreadyExists,
    K8sClientError,
    ReceiptLostAfterCommit,
    SimulatedDisconnect,
    build_job_manifest,
)
from .timeplan import parse_iso_utc, to_iso_utc

TERMINAL_STATUSES = {"created", "skipped_expired", "archived"}
RETRYABLE_STATUSES = {"scheduled", "failed", "uncertain"}


class K8sClientProtocol(Protocol):
    def find_slot_job(self, slot: dict[str, Any], namespace: str) -> dict[str, Any] | None: ...

    def create_job(self, slot: dict[str, Any], namespace: str,
                   manifest: dict[str, Any] | None = ...) -> dict[str, Any]: ...


def _config_deadline(config: dict[str, Any]) -> Any:
    return parse_iso_utc(config["catchup_deadline_utc"])


def run_round(
    store: ControllerStore,
    client: K8sClientProtocol,
    quota: int,
    now: Any,
    note: str | None = None,
) -> dict[str, Any]:
    """执行一轮调和，返回轮次详情（含调用台账与各计划点结果）。"""
    if quota < 1:
        raise ValueError("quota 必须 >= 1")
    now_dt = parse_iso_utc(now) if not hasattr(now, "tzinfo") else now
    now_iso = to_iso_utc(now_dt)
    config = store.get_config()
    if config is None:
        raise RuntimeError("演练尚未初始化：请先 POST /api/drill/config")
    namespace = config.get("namespace", "inspection")
    deadline = _config_deadline(config)

    round_id = store.create_round(quota=quota, virtual_start=now_iso, note=note)
    used = 0
    outcomes: list[dict[str, Any]] = []
    counts = {"created": 0, "reconciled": 0, "skipped_expired": 0,
              "failed": 0, "uncertain": 0, "waiting_quota": 0}
    round_status = "completed"

    def new_seq() -> int:
        return used + 1

    # ------------------------------------------------- 1) 过期清扫（本地决策）
    for slot in store.list_slots():
        if slot["status"] in TERMINAL_STATUSES:
            continue
        sched = parse_iso_utc(slot["utc_scheduled"])
        if sched <= now_dt and now_dt > deadline:
            store.update_slot(
                slot["slot_uid"],
                status="skipped_expired",
                last_result="expired",
                last_error=f"当前虚拟时间 {now_iso} 已超过补跑截止 {to_iso_utc(deadline)}",
            )
            counts["skipped_expired"] += 1
            outcomes.append({
                "slot_uid": slot["slot_uid"],
                "job_name": slot["job_name"],
                "utc_scheduled": slot["utc_scheduled"],
                "action": "expire_without_api_call",
                "status": "skipped_expired",
                "calls_in_slot": 0,
            })

    # ------------------------------------------------- 2) 逐点查询/创建
    candidates = [
        s for s in store.list_slots()
        if parse_iso_utc(s["utc_scheduled"]) <= now_dt
        and s["status"] in RETRYABLE_STATUSES
    ]
    candidates.sort(key=lambda s: s["utc_scheduled"])

    for slot in candidates:
        if used >= quota:
            round_status = "quota_exhausted"
            counts["waiting_quota"] += 1
            outcomes.append({
                "slot_uid": slot["slot_uid"],
                "job_name": slot["job_name"],
                "utc_scheduled": slot["utc_scheduled"],
                "action": "not_started_due_to_quota",
                "status": slot["status"],
                "calls_in_slot": 0,
            })
            continue

        outcome = _process_slot(
            store=store, client=client, slot=slot, namespace=namespace,
            round_id=round_id, quota=quota, used_holder=[used], now_iso=now_iso,
        )
        used = outcome.pop("_calls_used")
        outcomes.append(outcome)
        if outcome.get("outcome") == "waiting_for_quota":
            round_status = "quota_exhausted"
        key = outcome.get("count_key")
        if key:
            counts[key] = counts.get(key, 0) + 1

    summary = (
        f"quota={quota} calls_used={used} "
        f"created={counts['created']} reconciled={counts['reconciled']} "
        f"skipped_expired={counts['skipped_expired']} "
        f"failed={counts['failed']} uncertain={counts['uncertain']} "
        f"waiting_quota={counts['waiting_quota']} status={round_status}"
    )
    store.finish_round(round_id, status=round_status, calls_used=used,
                       summary=summary, virtual_end=now_iso)

    return {
        "round": store.get_round(round_id),
        "calls": store.list_calls(round_id),
        "outcomes": outcomes,
        "counts": counts,
        "summary": summary,
    }


def _process_slot(
    *,
    store: ControllerStore,
    client: K8sClientProtocol,
    slot: dict[str, Any],
    namespace: str,
    round_id: int,
    quota: int,
    used_holder: list[int],
    now_iso: str,
) -> dict[str, Any]:
    """处理单个计划点；通过 ``used_holder[0]`` 回写本轮已用调用数。"""
    uid = slot["slot_uid"]
    query_path = f"/apis/batch/v1/namespaces/{namespace}/jobs"

    # 硬性护栏：已存档的计划点（Job 结果已落控制器库并可能已删除）绝不允许再建 Job，
    # 即使清理与补跑轮次同时发起（HTTP 层另有动作锁串行化，二者构成双保险）。
    if slot["status"] == "archived" or store.get_archive(uid) is not None:
        return {
            "slot_uid": uid, "job_name": slot["job_name"],
            "utc_scheduled": slot["utc_scheduled"],
            "outcome": "blocked_already_archived", "status": "archived",
            "calls_in_slot": 0, "_calls_used": used(), "count_key": "reconciled",
        }

    def used() -> int:
        return used_holder[0]

    def bump() -> int:
        used_holder[0] += 1
        return used_holder[0]

    # ---------------------------------------------------------- 查询
    if used() >= quota:
        return {
            "slot_uid": uid, "job_name": slot["job_name"],
            "utc_scheduled": slot["utc_scheduled"],
            "outcome": "waiting_for_quota", "status": slot["status"],
            "calls_in_slot": 0, "_calls_used": used(), "count_key": "waiting_quota",
        }

    seq = bump()
    call_id = store.add_call(
        round_id=round_id, seq=seq, kind="query", op="list_jobs", slot_uid=uid,
        method="GET", path=query_path, request_body=None, virtual_time=now_iso,
    )
    existing: dict[str, Any] | None = None
    try:
        existing = client.find_slot_job(slot, namespace)
        store.finish_call(call_id, result="ok_found" if existing else "ok_empty", http_status=200)
    except K8sClientError as exc:
        store.finish_call(call_id, result=exc.code, http_status=exc.http_status, detail=str(exc))
        store.update_slot(
            uid, status="failed", attempts=slot["attempts"] + 1,
            last_error=str(exc), last_result=exc.code,
        )
        return {
            "slot_uid": uid, "job_name": slot["job_name"],
            "utc_scheduled": slot["utc_scheduled"],
            "outcome": "query_failed", "status": "failed",
            "calls_in_slot": 1, "_calls_used": used(), "count_key": "failed",
            "error": str(exc),
        }

    if existing is not None:
        actual_name = (existing.get("metadata", {}) or {}).get("name", slot["job_name"])
        store.update_slot(
            uid, status="created", job_name_actual=actual_name,
            created_round_id=round_id, last_result="reconciled_by_query",
            last_error=None,
        )
        return {
            "slot_uid": uid, "job_name": slot["job_name"],
            "utc_scheduled": slot["utc_scheduled"],
            "outcome": "created_reconciled", "status": "created",
            "job_name_actual": actual_name, "calls_in_slot": 1,
            "_calls_used": used(), "count_key": "reconciled",
        }

    # ---------------------------------------------------------- 创建
    if used() >= quota:
        # 查询恰好花掉最后一个额度：创建留到下一轮
        return {
            "slot_uid": uid, "job_name": slot["job_name"],
            "utc_scheduled": slot["utc_scheduled"],
            "outcome": "waiting_for_quota", "status": slot["status"],
            "calls_in_slot": 1, "_calls_used": used(), "count_key": "waiting_quota",
        }

    seq = bump()
    manifest = build_job_manifest(slot, store.get_config() or {})
    create_path = f"/apis/batch/v1/namespaces/{namespace}/jobs"
    call_id = store.add_call(
        round_id=round_id, seq=seq, kind="create", op="create_job", slot_uid=uid,
        method="POST", path=create_path,
        request_body=json.dumps(manifest, ensure_ascii=False), virtual_time=now_iso,
    )
    try:
        job = client.create_job(slot, namespace, manifest)
        name = (job.get("metadata", {}) or {}).get("name", slot["job_name"])
        store.finish_call(call_id, result="ok", http_status=201)
        store.update_slot(
            uid, status="created", job_name_actual=name, created_round_id=round_id,
            attempts=slot["attempts"] + 1, last_result="created", last_error=None,
        )
        return {
            "slot_uid": uid, "job_name": slot["job_name"],
            "utc_scheduled": slot["utc_scheduled"],
            "outcome": "created", "status": "created", "job_name_actual": name,
            "calls_in_slot": 2, "_calls_used": used(), "count_key": "created",
        }
    except SimulatedDisconnect as exc:
        store.finish_call(
            call_id, result=exc.code, http_status=None, detail=str(exc), request_sent=False,
        )
        store.update_slot(
            uid, status="failed", attempts=slot["attempts"] + 1,
            last_error=str(exc), last_result=exc.code,
        )
        return {
            "slot_uid": uid, "job_name": slot["job_name"],
            "utc_scheduled": slot["utc_scheduled"],
            "outcome": "disconnect_before_persist", "status": "failed",
            "calls_in_slot": 2, "_calls_used": used(), "count_key": "failed",
            "error": str(exc),
        }
    except ReceiptLostAfterCommit as exc:
        store.finish_call(
            call_id, result=exc.code, http_status=exc.http_status or 201, detail=str(exc),
        )
        store.update_slot(
            uid, status="uncertain", attempts=slot["attempts"] + 1,
            last_error=str(exc), last_result=exc.code,
        )
        return {
            "slot_uid": uid, "job_name": slot["job_name"],
            "utc_scheduled": slot["utc_scheduled"],
            "outcome": "receipt_lost_uncertain", "status": "uncertain",
            "calls_in_slot": 2, "_calls_used": used(), "count_key": "uncertain",
            "error": str(exc),
        }
    except AlreadyExists as exc:
        store.finish_call(call_id, result="already_exists", http_status=409, detail=str(exc))
        store.update_slot(
            uid, status="created", job_name_actual=slot["job_name"],
            created_round_id=round_id, attempts=slot["attempts"] + 1,
            last_result="created_via_409", last_error=None,
        )
        return {
            "slot_uid": uid, "job_name": slot["job_name"],
            "utc_scheduled": slot["utc_scheduled"],
            "outcome": "created_already_exists", "status": "created",
            "job_name_actual": slot["job_name"],
            "calls_in_slot": 2, "_calls_used": used(), "count_key": "reconciled",
        }
    except K8sClientError as exc:
        store.finish_call(call_id, result=exc.code, http_status=exc.http_status, detail=str(exc))
        store.update_slot(
            uid, status="failed", attempts=slot["attempts"] + 1,
            last_error=str(exc), last_result=exc.code,
        )
        return {
            "slot_uid": uid, "job_name": slot["job_name"],
            "utc_scheduled": slot["utc_scheduled"],
            "outcome": "create_failed", "status": "failed",
            "calls_in_slot": 2, "_calls_used": used(), "count_key": "failed",
            "error": str(exc),
        }
