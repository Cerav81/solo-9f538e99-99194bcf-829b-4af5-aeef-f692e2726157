"""批量清理逻辑测试：先存档后删除、归属/终态校验、存档失败保留、
回执丢失按实际对象存档、重启续清理，以及补跑与清理交错时已存档点不再建 Job。

FakeK8sAPI 模拟独立 API Server（Job 跨“控制器重启”保留），控制器侧用真实
ControllerStore（SQLite 临时文件）；重启通过关闭再打开同一 DB 文件模拟。
"""

from __future__ import annotations

import threading
from pathlib import Path

import pytest

from app.cleanup import run_cleanup_batch
from app.controller_db import ControllerStore
from app.k8s_client import (
    JobNotFound,
    K8sClientError,
    ReceiptLostAfterCommit,
    SimulatedDisconnect,
    build_job_manifest,
)
from app.reconcile import run_round
from app.timeplan import build_plan

CANONICAL_CFG = {
    "timezone": "America/New_York",
    "local_time": "01:30",
    "dates": ["2026-11-01"],
    "namespace": "inspection",
    "initial_clock_utc": "2026-11-01T04:00:00+00:00",
    "outage_start_utc": "2026-11-01T05:00:00+00:00",
    "outage_end_utc": "2026-11-01T07:30:00+00:00",
    "catchup_deadline_utc": "2026-11-01T12:00:00+00:00",
}
RECOVERY_NOW = "2026-11-01T07:30:00+00:00"


class FakeK8sAPI:
    """模拟独立 K8s API Server，支持 list/get/create/delete 与可注入故障。"""

    def __init__(self) -> None:
        self.jobs: dict[str, dict] = {}
        self.slot_index: dict[str, str] = {}
        self.query_count = 0
        self.delete_count_by_slot: dict[str, int] = {}
        self.fault: str | None = None
        self.fault_armed = False
        self.non_terminal: set[str] = set()     # 强制这些 job 处于非终态
        self.delete_error_slots: set[str] = set()
        self.lock = threading.RLock()

    def arm(self, mode: str) -> None:
        self.fault = mode
        self.fault_armed = True

    def _phase(self, slot_uid: str) -> str:
        return "Running" if slot_uid in self.non_terminal else "Succeeded"

    def _view(self, name: str) -> dict:
        import copy
        job = copy.deepcopy(self.jobs[name])
        slot_uid = job["metadata"]["labels"]["drill/slot-uid"]
        job.setdefault("status", {})["phase"] = self._phase(slot_uid)
        job["status"]["completionTime"] = "2026-11-01T08:00:00+00:00"
        return job

    def find_slot_job(self, slot: dict, namespace: str) -> dict | None:
        with self.lock:
            self.query_count += 1
            name = self.slot_index.get(slot["slot_uid"])
            return self._view(name) if name else None

    def get_job(self, name: str, namespace: str) -> dict:
        with self.lock:
            if name not in self.jobs:
                raise JobNotFound(name)
            return self._view(name)

    def create_job(self, slot: dict, namespace: str, manifest: dict | None = None) -> dict:
        with self.lock:
            uid = slot["slot_uid"]
            if self.fault_armed and self.fault == "disconnect":
                self.fault_armed = False
                raise SimulatedDisconnect("fake: disconnect before persist")
            manifest = manifest or build_job_manifest(slot, CANONICAL_CFG)
            name = slot["job_name"]
            self.jobs[name] = manifest
            self.slot_index[uid] = name
            if self.fault_armed and self.fault == "receipt_lost":
                self.fault_armed = False
                raise ReceiptLostAfterCommit("fake: receipt lost after commit")
            return self._view(name)

    def delete_job(self, name: str, namespace: str) -> dict:
        with self.lock:
            if name not in self.jobs:
                return {"status": "Success", "name": name, "already_absent": True}
            uid = self.jobs[name]["metadata"]["labels"]["drill/slot-uid"]
            if uid in self.delete_error_slots:
                raise K8sClientError("fake: delete 500", http_status=500)
            self.delete_count_by_slot[uid] = self.delete_count_by_slot.get(uid, 0) + 1
            del self.jobs[name]
            del self.slot_index[uid]
            return {"status": "Success", "name": name}


@pytest.fixture()
def store(tmp_path: Path):
    db = ControllerStore(tmp_path / "controller.db")
    cfg = dict(CANONICAL_CFG)
    plan = build_plan(cfg["timezone"], cfg["local_time"], cfg["dates"])
    db.save_config(cfg, cfg["initial_clock_utc"])
    db.set_clock(RECOVERY_NOW)
    db.replace_slots(plan)
    yield db
    db.close()


def _build_two_jobs(store: ControllerStore, api: FakeK8sAPI) -> tuple[str, str]:
    """用正常轮次把两个计划点的 Job 都建出来。"""
    run_round(store, api, quota=4, now=RECOVERY_NOW)
    slots = store.list_slots()
    u1, u2 = slots[0]["slot_uid"], slots[1]["slot_uid"]
    assert len(api.jobs) == 2
    return u1, u2


def test_normal_cleanup_archives_then_deletes(store: ControllerStore):
    api = FakeK8sAPI()
    u1, u2 = _build_two_jobs(store, api)
    result = run_cleanup_batch(store, api, [u1, u2], now=RECOVERY_NOW, note="正常清理")

    assert result["batch"]["status"] == "completed"
    assert all(i["deleted"] for i in result["items"])
    # API 上两个 Job 都被删掉
    assert api.jobs == {}
    # 控制器库存了两份存档：实际名字、完成时间、终态、完整对象
    archives = {a["slot_uid"]: a for a in store.list_archives()}
    assert set(archives) == {u1, u2}
    for uid, name in ((u1, "inspect-ny-20261101t0530z"),
                      (u2, "inspect-ny-20261101t0630z")):
        a = archives[uid]
        assert a["job_name"] == name
        assert a["terminal_phase"] == "Succeeded"
        assert a["completion_time"]
        assert a["delete_status"] == "deleted"
        assert a["job_manifest_obj"]["metadata"]["name"] == name
    # 计划点进入 archived 终态
    for s in store.list_slots():
        assert s["status"] == "archived"


def test_archive_failure_keeps_job_but_others_can_delete(store: ControllerStore):
    api = FakeK8sAPI()
    u1, u2 = _build_two_jobs(store, api)
    store.set_archive_fault([u1])

    result = run_cleanup_batch(store, api, [u1, u2], now=RECOVERY_NOW)
    by_uid = {i["slot_uid"]: i for i in result["items"]}

    # 命中模拟存档失败的项：未存档、未删、Job 保留
    assert by_uid[u1]["outcome"] == "archive_failed_job_kept"
    assert by_uid[u1]["deleted"] is False and by_uid[u1]["archived"] is False
    assert "inspect-ny-20261101t0530z" in api.jobs
    assert store.get_archive(u1) is None
    # 同批另一项正常存档并删除
    assert by_uid[u2]["deleted"] is True and by_uid[u2]["archived"] is True
    assert "inspect-ny-20261101t0630z" not in api.jobs
    assert result["batch"]["status"] == "completed_with_kept_jobs"
    # 存档失败项没有发出任何 DELETE 调用
    calls = [c for c in store.list_calls(limit=1000) if c.get("cleanup_batch_id")]
    assert not any(c["kind"] == "delete" and c["slot_uid"] == u1 for c in calls)

    # 后续批次（不再注入故障）继续清理保留项
    again = run_cleanup_batch(store, api, [u1, u2], now=RECOVERY_NOW)
    by_uid2 = {i["slot_uid"]: i for i in again["items"]}
    assert by_uid2[u1]["deleted"] is True and by_uid2[u1]["archived"] is True
    assert by_uid2[u2]["outcome"] == "already_deleted_archived"  # 幂等
    assert api.jobs == {}
    assert store.get_archive(u1)["delete_status"] == "deleted"


def test_restart_resume_same_batch_after_partial_cleanup(store: ControllerStore, tmp_path: Path):
    api = FakeK8sAPI()
    u1, u2 = _build_two_jobs(store, api)

    # 第一批：u1 存档后删除失败（模拟 API 500），u2 正常删除
    api.delete_error_slots.add(u1)
    r1 = run_cleanup_batch(store, api, [u1, u2], now=RECOVERY_NOW)
    by_uid = {i["slot_uid"]: i for i in r1["items"]}
    assert by_uid[u1]["deleted"] is False and by_uid[u1]["archived"] is True
    assert by_uid[u2]["deleted"] is True
    assert "inspect-ny-20261101t0530z" in api.jobs  # 保留待续清理

    # 模拟控制器重启：重新打开同一 SQLite，API Server 状态原样保留
    store.close()
    store2 = ControllerStore(tmp_path / "controller.db")
    try:
        slots = {s["slot_uid"]: s for s in store2.list_slots()}
        assert slots[u1]["status"] == "archived"
        assert store2.get_archive(u1)["delete_status"] == "delete_failed"

        api.delete_error_slots.clear()
        r2 = run_cleanup_batch(store2, api, [u1, u2], now=RECOVERY_NOW)
        by_uid2 = {i["slot_uid"]: i for i in r2["items"]}
        assert by_uid2[u1]["deleted"] is True
        assert by_uid2[u2]["outcome"] == "already_deleted_archived"
        assert api.jobs == {}
        assert store2.get_archive(u1)["delete_status"] == "deleted"
        # 计划点查询仍能看到已存结果
        assert store2.get_archive(u1)["job_manifest_obj"] is not None
    finally:
        store2.close()


def test_receipt_lost_job_archived_from_live_object(store: ControllerStore):
    api = FakeK8sAPI()
    api.arm("receipt_lost")
    # 第一轮：第一个点 uncertain（API 实际已落库），第二个点建成
    run_round(store, api, quota=4, now=RECOVERY_NOW)
    u1 = store.list_slots()[0]["slot_uid"]
    assert {s["slot_uid"]: s["status"] for s in store.list_slots()}[u1] == "uncertain"
    assert len(api.jobs) == 2  # API 上两个 Job 都真实存在

    # 直接清理：控制器不依赖创建回执，按 API 实际对象存档后删除
    uids = [s["slot_uid"] for s in store.list_slots()]
    result = run_cleanup_batch(store, api, uids, now=RECOVERY_NOW)
    assert all(i["deleted"] for i in result["items"])
    archive = store.get_archive(u1)
    assert archive["source"] == "live_api_object"
    assert archive["job_name"] == "inspect-ny-20261101t0530z"
    assert archive["terminal_phase"] == "Succeeded"
    assert api.jobs == {}


def test_ownership_mismatch_and_non_terminal_are_kept(store: ControllerStore):
    api = FakeK8sAPI()
    u1, u2 = _build_two_jobs(store, api)

    # 把 API 中第一个 Job 的归属标签改成别人
    api.jobs["inspect-ny-20261101t0530z"]["metadata"]["labels"]["drill/slot-uid"] = "other-uid"
    api.slot_index = {
        uid: name for uid, name in api.slot_index.items() if uid != u1
    }
    # 第二个 Job 标记为未完成
    api.non_terminal.add(u2)

    result = run_cleanup_batch(store, api, [u1, u2], now=RECOVERY_NOW)
    by_uid = {i["slot_uid"]: i for i in result["items"]}
    assert by_uid[u1]["outcome"] == "ownership_mismatch_kept"
    assert by_uid[u2]["outcome"] == "not_terminal_kept"
    assert not any(i["deleted"] for i in result["items"])
    assert len(api.jobs) == 2  # 一个都没删
    assert store.list_archives() == []


def test_not_found_and_unknown_slot(store: ControllerStore):
    api = FakeK8sAPI()
    u1, u2 = _build_two_jobs(store, api)
    # 手动从 API 抹掉 u1 的 Job（模拟已被他处删除）
    name = api.slot_index.pop(u1)
    del api.jobs[name]

    result = run_cleanup_batch(store, api, [u1, u2], now=RECOVERY_NOW)
    by_uid = {i["slot_uid"]: i for i in result["items"]}
    assert by_uid[u1]["outcome"] == "not_found_kept"
    assert by_uid[u1]["deleted"] is False
    assert by_uid[u2]["deleted"] is True

    # 未知计划点直接 422（在 HTTP 层校验，引擎层也给 unknown_slot_kept 兜底）
    engine_result = run_cleanup_batch(store, api, ["does-not-exist"], now=RECOVERY_NOW)
    assert engine_result["items"][0]["outcome"] == "unknown_slot_kept"


def test_archived_slot_never_creates_job_even_interleaved(store: ControllerStore):
    api = FakeK8sAPI()
    u1, u2 = _build_two_jobs(store, api)
    # 先清理 u1
    run_cleanup_batch(store, api, [u1], now=RECOVERY_NOW)
    assert store.get_slot(u1)["status"] == "archived"
    assert u1 not in api.slot_index

    # 清理后再跑补跑轮次：已存档点不得再建 Job
    r = run_round(store, api, quota=10, now=RECOVERY_NOW)
    assert r["round"]["calls_used"] == 0
    assert u1 not in api.slot_index  # API 上没有被重新创建
    assert store.get_slot(u1)["status"] == "archived"

    # 并发交错：一个线程补跑、一个线程清理 u2，重复多次
    errors: list[Exception] = []

    def run_rounds() -> None:
        try:
            for _ in range(5):
                run_round(store, api, quota=10, now=RECOVERY_NOW)
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    def run_cleanups() -> None:
        try:
            for _ in range(5):
                run_cleanup_batch(store, api, [u2], now=RECOVERY_NOW)
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    t1 = threading.Thread(target=run_rounds)
    t2 = threading.Thread(target=run_cleanups)
    t1.start(); t2.start(); t1.join(); t2.join()
    assert not errors
    # 最终：两个点都 archived，API 上没有 Job，也没有被重建
    assert all(s["status"] == "archived" for s in store.list_slots())
    assert api.jobs == {}
    assert api.delete_count_by_slot.get(u2, 0) >= 1
