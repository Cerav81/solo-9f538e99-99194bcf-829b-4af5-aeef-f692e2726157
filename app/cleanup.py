"""巡检 Job 批量清理引擎。

核心安全顺序（每个计划点逐项执行）：

1. **先存档，后删除**：控制器先把模拟 API Server 上 Job 的**实际名字、完成时间、
   终态与完整对象**写入自己的 SQLite（``job_archives``），存档与计划点置
   ``archived`` 在同一事务内完成；随后才发 DELETE。
2. **归属与终态双重校验**：只处理模拟 API 上标签 ``drill/slot-uid`` 与本次
   计划点相符（归属相符）、且已完成（``status.phase`` 为 Succeeded/Failed 等
   终态）的 Job；归属不符或仍在运行的 Job 一律不动。
3. **回执丢失也按实际对象存档**：若创建时回执丢失，控制器在清理时按名字
   GET 实际对象，以 API 上的真实 Job 为准存档，不依赖当初的创建回执。
4. **可模拟存档失败**：命中故障注入的计划点在写存档前失败，**绝不发 DELETE**，
   Job 必须保留；同批其余项照常处理（可先删或暂缓）。
5. **已存档计划点不能再建 Job**：``archived`` 是调和终态（见 reconcile.py），
   且本模块在补跑/清理并发时由 HTTP 层动作锁串行化。
6. **重启可续**：全部状态在 SQLite；重提同一批时，已删项幂等返回、
   存档成功但未删项继续补删、存档失败项按故障配置重新尝试。
"""

from __future__ import annotations

from typing import Any, Protocol

from .controller_db import ControllerStore
from .k8s_client import K8sClientError
from .timeplan import parse_iso_utc, to_iso_utc

# 归属标签：与 k8s_client.build_job_manifest 保持一致
SLOT_LABEL = "drill/slot-uid"
MANAGED_BY_LABEL = "app.kubernetes.io/managed-by"
MANAGED_BY_VALUE = "cron-drill-controller"

# 模拟 API 中 Job 的终态（真实 K8s 还会有其它终态原因，这里覆盖演练所需）
TERMINAL_PHASES = {"Succeeded", "Failed", "Completed"}


class CleanupClientProtocol(Protocol):
    def find_slot_job(self, slot: dict[str, Any], namespace: str) -> dict[str, Any] | None: ...

    def get_job(self, name: str, namespace: str) -> dict[str, Any]: ...

    def delete_job(self, name: str, namespace: str) -> dict[str, Any]: ...


def _job_name_of(job: dict[str, Any]) -> str:
    return (job.get("metadata", {}) or {}).get("name", "")


def _slot_uid_of(job: dict[str, Any]) -> str:
    labels = ((job.get("metadata", {}) or {}).get("labels", {}) or {})
    return labels.get(SLOT_LABEL, "") or ""


def _phase_of(job: dict[str, Any]) -> str | None:
    return (job.get("status", {}) or {}).get("phase")


def _completion_time_of(job: dict[str, Any]) -> str | None:
    status = job.get("status", {}) or {}
    return status.get("completionTime") or (
        (job.get("metadata", {}) or {}).get("creationTimestamp")
    )


def _is_owned_by_slot(job: dict[str, Any], slot: dict[str, Any], namespace: str) -> bool:
    """归属相符：命名空间一致、slot-uid 标签等于计划点 uid、且为本控制器管理。"""
    meta = job.get("metadata", {}) or {}
    labels = meta.get("labels", {}) or {}
    if meta.get("namespace") not in (None, namespace):
        return False
    if labels.get(SLOT_LABEL) != slot["slot_uid"]:
        return False
    if labels.get(MANAGED_BY_LABEL) and labels[MANAGED_BY_LABEL] != MANAGED_BY_VALUE:
        return False
    return True


def run_cleanup_batch(
    store: ControllerStore,
    client: CleanupClientProtocol,
    slot_uids: list[str],
    now: Any,
    note: str | None = None,
) -> dict[str, Any]:
    """执行一个清理批次，返回批次详情与逐项回执。"""
    now_dt = parse_iso_utc(now) if not hasattr(now, "tzinfo") else now
    now_iso = to_iso_utc(now_dt)
    config = store.get_config()
    if config is None:
        raise RuntimeError("演练尚未初始化：请先 POST /api/drill/config")
    namespace = config.get("namespace", "inspection")

    # 去重并保持请求顺序
    ordered_uids = list(dict.fromkeys(slot_uids))
    batch_id = store.create_cleanup_batch(ordered_uids, virtual_start=now_iso, note=note)

    items: list[dict[str, Any]] = []
    counts = {
        "deleted": 0,
        "already_deleted_archived": 0,
        "archive_failed_kept": 0,
        "not_found_kept": 0,
        "not_terminal_kept": 0,
        "ownership_mismatch_kept": 0,
        "api_error_kept": 0,
        "unknown_slot_kept": 0,
    }
    seq = 0
    for slot_uid in ordered_uids:
        seq += 1
        item = _process_one(
            store=store, client=client, slot_uid=slot_uid, namespace=namespace,
            batch_id=batch_id, seq=seq, now_iso=now_iso,
        )
        items.append(item)
        counts[item["count_key"]] = counts.get(item["count_key"], 0) + 1

    batch_status = (
        "completed"
        if not any(not i["deleted"] for i in items)
        else "completed_with_kept_jobs"
    )
    summary = (
        f"batch={batch_id} requested={len(ordered_uids)} "
        f"deleted={counts['deleted']} already_deleted={counts['already_deleted_archived']} "
        f"archive_failed_kept={counts['archive_failed_kept']} "
        f"not_found_kept={counts['not_found_kept']} "
        f"not_terminal_kept={counts['not_terminal_kept']} "
        f"ownership_mismatch_kept={counts['ownership_mismatch_kept']} "
        f"api_error_kept={counts['api_error_kept']} "
        f"unknown_slot_kept={counts['unknown_slot_kept']} status={batch_status}"
    )
    store.finish_cleanup_batch(batch_id, status=batch_status, summary=summary,
                               virtual_end=now_iso)
    store.add_event(
        "cleanup_batch",
        detail=summary,
        virtual_time=now_iso,
    )
    return {
        "batch_id": batch_id,
        "batch": store.get_cleanup_batch(batch_id),
        "items": items,
        "counts": counts,
        "summary": summary,
        "clock_utc": now_iso,
    }


def _record_item(store: ControllerStore, *, batch_id: int, seq: int, slot_uid: str,
                 job_name: str | None, outcome: str, deleted: bool, reason: str | None,
                 archived: bool, http_status: int | None, detail: str | None,
                 now_iso: str, count_key: str) -> dict[str, Any]:
    store.add_cleanup_item(
        batch_id=batch_id, seq=seq, slot_uid=slot_uid, job_name=job_name,
        outcome=outcome, deleted=deleted, reason=reason, archived=archived,
        http_status=http_status, detail=detail, virtual_time=now_iso,
    )
    return {
        "seq": seq,
        "slot_uid": slot_uid,
        "job_name": job_name,
        "outcome": outcome,
        "deleted": bool(deleted),
        "archived": bool(archived),
        "reason": reason,
        "http_status": http_status,
        "detail": detail,
        "count_key": count_key,
    }


def _process_one(*, store: ControllerStore, client: CleanupClientProtocol,
                 slot_uid: str, namespace: str, batch_id: int, seq: int,
                 now_iso: str) -> dict[str, Any]:
    slot = store.get_slot(slot_uid)
    if slot is None:
        return _record_item(
            store, batch_id=batch_id, seq=seq, slot_uid=slot_uid, job_name=None,
            outcome="unknown_slot_kept", deleted=False,
            reason="计划点不存在于当前演练（slot_uid 未在 schedule_slots 中登记）",
            archived=False, http_status=None, detail=None, now_iso=now_iso,
            count_key="unknown_slot_kept",
        )

    expected_name = slot["job_name"]
    existing_archive = store.get_archive(slot_uid)

    # ------------------------------------------------ 已存档：幂等续清理
    if existing_archive is not None:
        return _resume_archived(
            store=store, client=client, slot=slot, namespace=namespace,
            archive=existing_archive, batch_id=batch_id, seq=seq, now_iso=now_iso,
        )

    # ------------------------------------------------ 查询 API 上的实际对象
    call_id = store.add_cleanup_call(
        batch_id=batch_id, seq=seq, kind="query", op="list_jobs_for_cleanup",
        slot_uid=slot_uid, method="GET",
        path=f"/apis/batch/v1/namespaces/{namespace}/jobs",
        request_body=None, virtual_time=now_iso,
    )
    try:
        found = client.find_slot_job(slot, namespace)
        store.finish_cleanup_call(call_id, result="ok_found" if found else "ok_empty",
                                  http_status=200)
    except K8sClientError as exc:
        store.finish_cleanup_call(call_id, result=exc.code, http_status=exc.http_status,
                                  detail=str(exc))
        return _record_item(
            store, batch_id=batch_id, seq=seq, slot_uid=slot_uid, job_name=expected_name,
            outcome="api_error_job_kept", deleted=False,
            reason=f"查询 Job 失败，出于安全保留对象：{exc}", archived=False,
            http_status=exc.http_status, detail=str(exc), now_iso=now_iso,
            count_key="api_error_kept",
        )

    # 列表没查到：再按稳定名字 GET 一次（兼容回执丢失后标签异常等边缘情况，
    # 同时验证“API 上确实已无对象”）
    if found is None:
        get_call_id = store.add_cleanup_call(
            batch_id=batch_id, seq=seq, kind="query", op="get_job_by_name",
            slot_uid=slot_uid, method="GET",
            path=f"/apis/batch/v1/namespaces/{namespace}/jobs/{expected_name}",
            request_body=None, virtual_time=now_iso,
        )
        try:
            got = client.get_job(expected_name, namespace)
            store.finish_cleanup_call(get_call_id, result="ok_found", http_status=200)
            found = got
        except K8sClientError as exc:
            store.finish_cleanup_call(get_call_id, result=exc.code,
                                      http_status=exc.http_status, detail=str(exc))
            if exc.http_status == 404:
                return _record_item(
                    store, batch_id=batch_id, seq=seq, slot_uid=slot_uid,
                    job_name=expected_name, outcome="not_found_kept", deleted=False,
                    reason="模拟 API Server 上不存在该 Job（可能已被他处删除或从未建成），"
                           "无执行结果可存档，对象保持不存在",
                    archived=False, http_status=404, detail=str(exc), now_iso=now_iso,
                    count_key="not_found_kept",
                )
            return _record_item(
                store, batch_id=batch_id, seq=seq, slot_uid=slot_uid,
                job_name=expected_name, outcome="api_error_job_kept", deleted=False,
                reason=f"按名字读取 Job 失败，出于安全保留对象：{exc}",
                archived=False, http_status=exc.http_status, detail=str(exc),
                now_iso=now_iso, count_key="api_error_kept",
            )

    # ------------------------------------------------ 归属校验
    if not _is_owned_by_slot(found, slot, namespace):
        actual_uid = _slot_uid_of(found) or "<none>"
        return _record_item(
            store, batch_id=batch_id, seq=seq, slot_uid=slot_uid,
            job_name=_job_name_of(found) or expected_name,
            outcome="ownership_mismatch_kept", deleted=False,
            reason=(f"API 对象归属与计划点不符：对象 drill/slot-uid={actual_uid}，"
                    f"计划点 slot_uid={slot_uid}；拒绝删除他人对象"),
            archived=False, http_status=None,
            detail=f"object_labels={(found.get('metadata', {}) or {}).get('labels')}",
            now_iso=now_iso, count_key="ownership_mismatch_kept",
        )

    # ------------------------------------------------ 终态校验
    phase = _phase_of(found)
    if phase not in TERMINAL_PHASES:
        return _record_item(
            store, batch_id=batch_id, seq=seq, slot_uid=slot_uid,
            job_name=_job_name_of(found) or expected_name,
            outcome="not_terminal_kept", deleted=False,
            reason=f"Job 尚未进入终态（当前 phase={phase!r}），只清理已完成的 Job",
            archived=False, http_status=None, detail=f"status={found.get('status')}",
            now_iso=now_iso, count_key="not_terminal_kept",
        )

    # ------------------------------------------------ 模拟存档失败（在写存档前触发）
    if store.consume_archive_fault(slot_uid):
        reason = "模拟存档失败：控制器 SQLite 写入存档前出错，按预案保留 API 上的 Job，未发 DELETE"
        store.update_slot(slot_uid, last_result="archive_failed", last_error=reason)
        return _record_item(
            store, batch_id=batch_id, seq=seq, slot_uid=slot_uid,
            job_name=_job_name_of(found) or expected_name,
            outcome="archive_failed_job_kept", deleted=False, reason=reason,
            archived=False, http_status=None,
            detail="injected archive failure before SQLite write",
            now_iso=now_iso, count_key="archive_failed_kept",
        )

    # ------------------------------------------------ 先存档（同一事务置 archived）
    actual_name = _job_name_of(found) or expected_name
    completion = _completion_time_of(found)
    archive = store.upsert_archive(
        slot_uid=slot_uid,
        job_name=actual_name,
        namespace=namespace,
        completion_time=completion,
        terminal_phase=phase or "Unknown",
        manifest=found,
        source="live_api_object",
        archived_virtual=now_iso,
        delete_status="pending",
        delete_http_status=None,
        delete_detail=None,
        batch_id=batch_id,
    )

    # ------------------------------------------------ 再发删除请求
    return _delete_after_archive(
        store=store, client=client, slot=slot, namespace=namespace,
        job=found, job_name=actual_name, batch_id=batch_id, seq=seq, now_iso=now_iso,
        archive=archive,
    )


def _delete_after_archive(*, store: ControllerStore, client: CleanupClientProtocol,
                          slot: dict, namespace: str, job: dict, job_name: str,
                          batch_id: int, seq: int, now_iso: str,
                          archive: dict) -> dict[str, Any]:
    slot_uid = slot["slot_uid"]
    call_id = store.add_cleanup_call(
        batch_id=batch_id, seq=seq, kind="delete", op="delete_job",
        slot_uid=slot_uid, method="DELETE",
        path=f"/apis/batch/v1/namespaces/{namespace}/jobs/{job_name}",
        request_body=None, virtual_time=now_iso,
    )
    try:
        resp = client.delete_job(job_name, namespace)
    except K8sClientError as exc:
        store.finish_cleanup_call(call_id, result=exc.code, http_status=exc.http_status,
                                  detail=str(exc))
        store.update_archive_delete_state(
            slot_uid, delete_status="delete_failed",
            delete_http_status=exc.http_status, delete_detail=str(exc), batch_id=batch_id,
        )
        return _record_item(
            store, batch_id=batch_id, seq=seq, slot_uid=slot_uid, job_name=job_name,
            outcome="delete_failed_archive_kept", deleted=False,
            reason=f"已存档但删除请求失败，Job 保留待下批继续：{exc}",
            archived=True, http_status=exc.http_status, detail=str(exc),
            now_iso=now_iso, count_key="api_error_kept",
        )
    already_absent = bool(resp.get("already_absent"))
    store.finish_cleanup_call(
        call_id,
        result="ok_already_absent" if already_absent else "ok_deleted",
        http_status=404 if already_absent else 200,
    )
    store.update_archive_delete_state(
        slot_uid,
        delete_status="deleted_already_absent" if already_absent else "deleted",
        delete_http_status=404 if already_absent else 200,
        delete_detail="API 返回对象已不存在（404），存档仍以实际对象为准"
        if already_absent else None,
        batch_id=batch_id,
    )
    return _record_item(
        store, batch_id=batch_id, seq=seq, slot_uid=slot_uid, job_name=job_name,
        outcome="deleted" if not already_absent else "deleted_already_absent",
        deleted=True,
        reason=None if not already_absent else "删除时 API 告知对象已不存在；存档保留实际执行结果",
        archived=True, http_status=404 if already_absent else 200,
        detail=f"phase={archive['terminal_phase']} completion={archive['completion_time']}",
        now_iso=now_iso, count_key="deleted",
    )


def _resume_archived(*, store: ControllerStore, client: CleanupClientProtocol,
                     slot: dict, namespace: str, archive: dict,
                     batch_id: int, seq: int, now_iso: str) -> dict[str, Any]:
    """重提批次时遇到已存档计划点：已删则幂等回执，未删则继续补删。"""
    slot_uid = slot["slot_uid"]
    job_name = archive["job_name"]
    if archive["delete_status"] in ("deleted", "deleted_already_absent"):
        return _record_item(
            store, batch_id=batch_id, seq=seq, slot_uid=slot_uid, job_name=job_name,
            outcome="already_deleted_archived", deleted=True,
            reason="该计划点此前已存档并删除；重提批次幂等返回，不再发 DELETE",
            archived=True, http_status=archive.get("delete_http_status"),
            detail=f"archive_delete_status={archive['delete_status']}",
            now_iso=now_iso, count_key="already_deleted_archived",
        )

    # 存档在但删除未完成（pending / delete_failed）：先确认 API 现状再补删
    call_id = store.add_cleanup_call(
        batch_id=batch_id, seq=seq, kind="query", op="get_job_resume",
        slot_uid=slot_uid, method="GET",
        path=f"/apis/batch/v1/namespaces/{namespace}/jobs/{job_name}",
        request_body=None, virtual_time=now_iso,
    )
    job: dict | None = None
    try:
        job = client.get_job(job_name, namespace)
        store.finish_cleanup_call(call_id, result="ok_found", http_status=200)
    except K8sClientError as exc:
        store.finish_cleanup_call(call_id, result=exc.code, http_status=exc.http_status,
                                  detail=str(exc))
        if exc.http_status != 404:
            return _record_item(
                store, batch_id=batch_id, seq=seq, slot_uid=slot_uid, job_name=job_name,
                outcome="api_error_job_kept", deleted=False,
                reason=f"续清理查询失败，保留现状：{exc}", archived=True,
                http_status=exc.http_status, detail=str(exc), now_iso=now_iso,
                count_key="api_error_kept",
            )
        # API 上已经没有了：把存档状态补记为已删
        store.update_archive_delete_state(
            slot_uid, delete_status="deleted_already_absent", delete_http_status=404,
            delete_detail="续清理时发现 API 对象已不存在", batch_id=batch_id,
        )
        return _record_item(
            store, batch_id=batch_id, seq=seq, slot_uid=slot_uid, job_name=job_name,
            outcome="deleted_already_absent", deleted=True,
            reason="续清理时 API 对象已不存在；存档保留实际执行结果",
            archived=True, http_status=404,
            detail=f"phase={archive['terminal_phase']}",
            now_iso=now_iso, count_key="deleted",
        )

    return _delete_after_archive(
        store=store, client=client, slot=slot, namespace=namespace,
        job=job, job_name=job_name, batch_id=batch_id, seq=seq, now_iso=now_iso,
        archive=archive,
    )
