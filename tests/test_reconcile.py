"""轮次调和逻辑测试：额度、双时刻、两类故障 + 控制器重启后的补跑/对账/去重。

这里用内存 FakeK8sAPI 模拟独立 API Server（Job 状态跨“控制器重启”保留），
控制器侧用真实 ControllerStore（SQLite 临时文件）；重启通过关闭并重新打开
同一个 SQLite 文件来模拟进程重启后的状态恢复。
"""

from __future__ import annotations

from pathlib import Path

import pytest

from app.controller_db import ControllerStore
from app.k8s_client import ReceiptLostAfterCommit, SimulatedDisconnect, build_job_manifest
from app.reconcile import run_round
from app.timeplan import build_plan, parse_iso_utc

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
    """模拟独立的 K8s API Server：Job 与 slot 索引在控制器重启后仍保留。"""

    def __init__(self) -> None:
        self.jobs: dict[str, dict] = {}
        self.slot_index: dict[str, str] = {}
        self.query_count = 0
        self.create_count_by_slot: dict[str, int] = {}
        self.fault: str | None = None  # 'disconnect' | 'receipt_lost'
        self.fault_armed = False

    def arm(self, mode: str) -> None:
        self.fault = mode
        self.fault_armed = True

    def find_slot_job(self, slot: dict, namespace: str) -> dict | None:
        self.query_count += 1
        name = self.slot_index.get(slot["slot_uid"])
        return self.jobs[name] if name else None

    def create_job(self, slot: dict, namespace: str, manifest: dict | None = None) -> dict:
        uid = slot["slot_uid"]
        self.create_count_by_slot[uid] = self.create_count_by_slot.get(uid, 0) + 1
        if self.fault_armed and self.fault == "disconnect":
            # 请求未落库：不写任何 Job
            self.fault_armed = False
            raise SimulatedDisconnect("fake: disconnect before persist")
        manifest = manifest or build_job_manifest(slot, CANONICAL_CFG)
        name = slot["job_name"]
        self.jobs[name] = manifest
        self.slot_index[uid] = name
        if self.fault_armed and self.fault == "receipt_lost":
            # 已提交落库，但回执丢失
            self.fault_armed = False
            raise ReceiptLostAfterCommit("fake: receipt lost after commit")
        return manifest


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


def restart_controller(db: ControllerStore, tmp_path: Path) -> ControllerStore:
    """模拟控制器进程重启：关闭旧连接，用同一 DB 文件新建 store。"""
    db.close()
    return ControllerStore(tmp_path / "controller.db")


def test_dual_moments_created_with_quota_continuation(store: ControllerStore):
    api = FakeK8sAPI()
    plan = store.list_slots()
    assert [s["utc_scheduled"] for s in plan] == [
        "2026-11-01T05:30:00+00:00",
        "2026-11-01T06:30:00+00:00",
    ]

    # 第一轮额度 2：只够第一个时刻的 查询+创建
    r1 = run_round(store, api, quota=2, now=RECOVERY_NOW)
    assert r1["round"]["status"] == "quota_exhausted"
    assert r1["round"]["calls_used"] == 2
    assert [c["kind"] for c in r1["calls"]] == ["query", "create"]
    slots = {s["slot_uid"]: s for s in store.list_slots()}
    first_uid = plan[0]["slot_uid"]
    second_uid = plan[1]["slot_uid"]
    assert slots[first_uid]["status"] == "created"
    assert slots[first_uid]["job_name_actual"] == "inspect-ny-20261101t0530z"
    assert slots[second_uid]["status"] == "scheduled"
    assert set(api.jobs) == {"inspect-ny-20261101t0530z"}

    # 第二轮额度 2：第二个时刻建成
    r2 = run_round(store, api, quota=2, now=RECOVERY_NOW)
    assert r2["round"]["status"] == "completed"
    assert r2["round"]["calls_used"] == 2
    slots = {s["slot_uid"]: s for s in store.list_slots()}
    assert slots[second_uid]["status"] == "created"
    assert slots[second_uid]["job_name_actual"] == "inspect-ny-20261101t0630z"

    # 两个 UTC 时刻各一个 Job，名字不同
    assert len(api.jobs) == 2
    assert api.slot_index[first_uid] != api.slot_index[second_uid]

    # 再跑一轮：全部已建成，0 调用、不重复创建
    r3 = run_round(store, api, quota=5, now=RECOVERY_NOW)
    assert r3["round"]["calls_used"] == 0
    assert r3["round"]["status"] == "completed"
    assert len(api.jobs) == 2
    assert api.create_count_by_slot[first_uid] == 1
    assert api.create_count_by_slot[second_uid] == 1


def test_quota_one_stops_between_query_and_create(store: ControllerStore):
    api = FakeK8sAPI()
    r1 = run_round(store, api, quota=1, now=RECOVERY_NOW)
    assert r1["round"]["status"] == "quota_exhausted"
    assert r1["round"]["calls_used"] == 1
    assert r1["calls"][0]["kind"] == "query"
    # 查询花光额度，创建留到下轮；计划点仍未建成
    slot = store.list_slots()[0]
    assert slot["status"] == "scheduled"
    assert api.jobs == {}

    r2 = run_round(store, api, quota=2, now=RECOVERY_NOW)
    assert r2["round"]["calls_used"] == 2
    assert store.list_slots()[0]["status"] == "created"
    assert len(api.jobs) == 1


def test_disconnect_before_persist_then_restart_catchup(store: ControllerStore, tmp_path: Path):
    api = FakeK8sAPI()
    api.arm("disconnect")

    # 额度 4：第一个时刻 查询成功 -> 创建时断开（未落库）；第二个时刻正常建成
    r1 = run_round(store, api, quota=4, now=RECOVERY_NOW)
    assert r1["round"]["status"] == "completed"
    calls = store.list_calls(r1["round"]["id"])
    failed_create = [c for c in calls if c["result"] == "error_disconnect_before_persist"]
    assert len(failed_create) == 1
    assert failed_create[0]["request_sent"] == 0

    slots = {s["slot_uid"]: s for s in store.list_slots()}
    first_uid = store.list_slots()[0]["slot_uid"]
    second_uid = store.list_slots()[1]["slot_uid"]
    assert slots[first_uid]["status"] == "failed"
    assert slots[second_uid]["status"] == "created"
    # 断开发生在落库前：API 里只有第二个 Job
    assert set(api.jobs) == {"inspect-ny-20261101t0630z"}
    assert api.create_count_by_slot[first_uid] == 1

    # 模拟控制器重启：状态从 SQLite 恢复，API Server 原样保留
    store2 = restart_controller(store, tmp_path)
    try:
        persisted = {s["slot_uid"]: s for s in store2.list_slots()}
        assert persisted[first_uid]["status"] == "failed"
        assert persisted[second_uid]["status"] == "created"
        assert len(store2.list_rounds()) == 1

        # 重启后下一轮：查询发现第一个时刻仍无 Job -> 创建成功（补跑）
        r2 = run_round(store2, api, quota=2, now=RECOVERY_NOW)
        assert r2["round"]["calls_used"] == 2
        kinds = [(c["kind"], c["result"]) for c in r2["calls"]]
        assert kinds[0] == ("query", "ok_empty")
        assert kinds[1] == ("create", "ok")

        final = {s["slot_uid"]: s for s in store2.list_slots()}
        assert final[first_uid]["status"] == "created"
        assert final[first_uid]["job_name_actual"] == "inspect-ny-20261101t0530z"
        # 每个时刻最多一个 Job：第一个时刻总共只创建成功一次
        assert len(api.jobs) == 2
        assert api.create_count_by_slot[first_uid] == 2  # 第一次失败尝试 + 补跑成功
        assert api.slot_index[first_uid] == "inspect-ny-20261101t0530z"

        # 再来一轮不重复
        r3 = run_round(store2, api, quota=5, now=RECOVERY_NOW)
        assert r3["round"]["calls_used"] == 0
        assert len(api.jobs) == 2
    finally:
        store2.close()


def test_receipt_lost_after_commit_then_restart_reconciles(store: ControllerStore, tmp_path: Path):
    api = FakeK8sAPI()
    api.arm("receipt_lost")

    # 第一轮：第一个时刻 POST 真实落库但回执丢失 -> uncertain；第二个正常
    r1 = run_round(store, api, quota=4, now=RECOVERY_NOW)
    lost = [c for c in store.list_calls(r1["round"]["id"])
            if c["result"] == "error_receipt_lost_after_commit"]
    assert len(lost) == 1
    assert lost[0]["http_status"] == 201  # 服务端确实建成

    first_uid = store.list_slots()[0]["slot_uid"]
    second_uid = store.list_slots()[1]["slot_uid"]
    slots = {s["slot_uid"]: s for s in store.list_slots()}
    assert slots[first_uid]["status"] == "uncertain"
    assert slots[second_uid]["status"] == "created"
    # 关键：丢回执时 Job 已经在 API Server 中
    assert "inspect-ny-20261101t0530z" in api.jobs
    assert len(api.jobs) == 2

    # 重启控制器
    store2 = restart_controller(store, tmp_path)
    try:
        # 恢复轮次：uncertain 的第一个时刻先查询 -> 找到已建成 Job -> 对账，不再创建
        r2 = run_round(store2, api, quota=3, now=RECOVERY_NOW)
        assert r2["round"]["calls_used"] == 1
        assert r2["calls"][0]["kind"] == "query"
        assert r2["calls"][0]["result"] == "ok_found"
        slot = {s["slot_uid"]: s for s in store2.list_slots()}[first_uid]
        assert slot["status"] == "created"
        assert slot["last_result"] == "reconciled_by_query"

        # 没有重复 POST：第一个时刻只发生过 1 次 create 调用（丢回执那次）
        assert api.create_count_by_slot[first_uid] == 1
        assert len(api.jobs) == 2
        assert {j["metadata"]["name"] for j in api.jobs.values()} == {
            "inspect-ny-20261101t0530z",
            "inspect-ny-20261101t0630z",
        }
    finally:
        store2.close()


def test_expired_uncreated_slots_are_skipped(store: ControllerStore):
    cfg = dict(CANONICAL_CFG)
    cfg["catchup_deadline_utc"] = "2026-11-01T06:00:00+00:00"
    store.save_config(cfg, cfg["initial_clock_utc"])
    store.set_clock(RECOVERY_NOW)  # 07:30 已过 06:00 截止

    api = FakeK8sAPI()
    r = run_round(store, api, quota=10, now=RECOVERY_NOW)
    assert r["round"]["calls_used"] == 0  # 过期清扫是本地决策，不扣 API 额度
    for s in store.list_slots():
        assert s["status"] == "skipped_expired"
        assert "超过补跑截止" in (s["last_error"] or "")
    assert api.jobs == {}


def test_partial_expiry_by_staged_clock(store: ControllerStore):
    """截止 06:15、06:20 恢复：05:30 的第一次 01:30 过期；06:30 的第二次尚未到点。"""
    cfg = dict(CANONICAL_CFG)
    cfg["outage_end_utc"] = "2026-11-01T06:20:00+00:00"
    cfg["catchup_deadline_utc"] = "2026-11-01T06:15:00+00:00"
    store.save_config(cfg, cfg["initial_clock_utc"])
    store.set_clock("2026-11-01T06:20:00+00:00")

    api = FakeK8sAPI()
    r1 = run_round(store, api, quota=5, now="2026-11-01T06:20:00+00:00")
    slots = store.list_slots()
    assert slots[0]["utc_scheduled"] == "2026-11-01T05:30:00+00:00"
    assert slots[0]["status"] == "skipped_expired"
    assert slots[1]["utc_scheduled"] == "2026-11-01T06:30:00+00:00"
    assert slots[1]["status"] == "scheduled"  # 还没到点，本轮不处理
    assert r1["round"]["calls_used"] == 0

    # 时钟推进到 07:30 后，第二个时刻到点但已过全局截止 -> 也跳过
    r2 = run_round(store, api, quota=5, now=RECOVERY_NOW)
    assert store.list_slots()[1]["status"] == "skipped_expired"
    assert api.jobs == {}
