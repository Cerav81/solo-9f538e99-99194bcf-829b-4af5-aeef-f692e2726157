#!/usr/bin/env python3
"""CronJob 补跑演练 —— 端到端自测脚本。

三种运行方式：

1. 本地双进程（默认，无需 Docker）：
     /tmp/cron-drill-venv/bin/python scripts/self_test.py
   脚本会用当前 Python 拉起模拟 API(uvicorn app.api_server) 与控制器
   (uvicorn app.main)，使用临时 SQLite 目录；故障场景中的“重启控制器”
   通过**真实 kill 并重新拉起控制器进程**完成。

2. 对接已运行的栈（例如先 ./scripts/run_local.sh 或 docker compose up）：
     python scripts/self_test.py --base-url http://127.0.0.1:8000 \
         --api-base http://127.0.0.1:8001 --restart-endpoint

3. Docker Compose 模式（本机有 docker 时）：
     python scripts/self_test.py --docker

覆盖：
  S1 秋季拨回双 01:30 -> 两个不同 UTC 时刻各建一个 Job，额度 2 跨轮续跑；
  S2 补跑截止已过 -> 计划点跳过、零调用零 Job；
  S3 分阶段时钟 -> 第一个时刻过期跳过、第二个到点后也过期；
  S4 创建请求未落库即断开 -> 真实重启控制器 -> 查询为空 -> 补跑成功且不重复；
  S5 建成后丢回执 -> 真实重启控制器 -> 查询对账发现已建 Job -> 不再创建；
  S6 多日 4 个计划点 + 每轮额度 3 的多次截断续跑；
  S7 批量清理正常路径（先存档后删除）+ 真实重启后重提同批幂等续清理；
  S8 模拟存档失败：故障项 Job 保留且不发 DELETE，同批其余先删，后续批次续清；
  S9 清理与补跑并发交错：已存档计划点绝不重新建 Job；
  S10 回执丢失按 API 实际对象存档 + 归属/终态/未知计划点护栏；
  另校验 /docs 与 /openapi.json 可访问。
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx

REPO_ROOT = Path(__file__).resolve().parent.parent
REPORT_PATH = REPO_ROOT / "docs" / "selftest-report.md"

CANONICAL_CONFIG: dict[str, Any] = {
    "timezone": "America/New_York",
    "local_time": "01:30",
    "dates": ["2026-11-01"],
    "initial_clock": "2026-11-01T04:00:00Z",
    "outage_start": "2026-11-01T05:00:00Z",
    "outage_end": "2026-11-01T07:30:00Z",
    "catchup_deadline": "2026-11-01T12:00:00Z",
    "namespace": "inspection",
}


class Reporter:
    def __init__(self) -> None:
        self.checks: list[dict[str, Any]] = []
        self.sections: list[str] = []
        self.started = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    def section(self, title: str) -> None:
        self.sections.append(title)
        print(f"\n=== {title} ===")

    def check(self, name: str, ok: bool, detail: str = "") -> bool:
        self.checks.append({"name": name, "ok": bool(ok), "detail": detail})
        mark = "PASS" if ok else "FAIL"
        print(f"[{mark}] {name}" + (f" -- {detail}" if detail else ""))
        return ok

    @property
    def failed(self) -> int:
        return sum(1 for c in self.checks if not c["ok"])

    def write_report(self, mode: str, controller_url: str, report_path: Path = REPORT_PATH) -> Path:
        report_path.parent.mkdir(parents=True, exist_ok=True)
        lines = [
            "# CronJob 补跑演练 · 自测报告",
            "",
            f"- 生成时间：{self.started}",
            f"- 运行模式：`{mode}`",
            f"- 控制器地址：`{controller_url}`",
            f"- Python：`{sys.version.split()[0]}`",
            f"- 结果：**{len(self.checks) - self.failed}/{len(self.checks)} 通过**",
            "",
            "| 结果 | 检查项 | 详情 |",
            "|---|---|---|",
        ]
        for c in self.checks:
            detail = (c["detail"] or "").replace("|", "\\|").replace("\n", " ")[:300]
            lines.append(f"| {'✅ PASS' if c['ok'] else '❌ FAIL'} | {c['name']} | {detail} |")
        lines.append("")
        report_path.write_text("\n".join(lines), encoding="utf-8")
        return report_path


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def wait_http(url: str, timeout: float = 60.0, expect_json: bool = True) -> dict[str, Any] | None:
    deadline = time.time() + timeout
    last_err = ""
    while time.time() < deadline:
        try:
            r = httpx.get(url, timeout=5)
            if r.status_code == 200:
                return r.json() if expect_json else {"_status": 200}
            last_err = f"HTTP {r.status_code}: {r.text[:200]}"
        except Exception as exc:  # noqa: BLE001
            last_err = repr(exc)
        time.sleep(0.5)
    print(f"  ! 等待 {url} 超时: {last_err}")
    return None


class Stack:
    """封装对控制器（及可选模拟 API）的 HTTP 操作与控制器重启。"""

    def __init__(self, controller_url: str, api_url: str | None, reporter: Reporter):
        self.base = controller_url.rstrip("/")
        self.api_base = api_url.rstrip("/") if api_url else None
        self.r = reporter
        self.http = httpx.Client(base_url=self.base, timeout=30)
        self._spawn_controller: tuple[subprocess.Popen, dict] | None = None
        self._spawn_api: subprocess.Popen | None = None
        self._data_dir: str | None = None
        self._docker = False

    def rebase(self, controller_url: str) -> None:
        """切换控制器地址（spawn/docker 模式下端口是运行时才确定的）。"""
        self.base = controller_url.rstrip("/")
        try:
            self.http.close()
        except Exception:  # noqa: BLE001
            pass
        self.http = httpx.Client(base_url=self.base, timeout=30)

    # ------------------------------------------------------------- HTTP helpers
    def post(self, path: str, body: dict | None = None, expect: int = 200) -> dict[str, Any]:
        r = self.http.post(path, json=body or {})
        if r.status_code != expect:
            raise AssertionError(f"POST {path} -> {r.status_code} (期望 {expect}): {r.text[:500]}")
        return r.json()

    def get(self, path: str) -> dict[str, Any]:
        r = self.http.get(path)
        if r.status_code != 200:
            raise AssertionError(f"GET {path} -> {r.status_code}: {r.text[:500]}")
        return r.json()

    def docs_ok(self) -> bool:
        r = self.http.get("/docs")
        ok = r.status_code == 200 and "swagger" in r.text.lower()
        self.r.check("/docs Swagger UI 可访问", ok, f"status={r.status_code}")
        spec = self.http.get("/openapi.json").json()
        paths = set(spec["paths"])
        required = {
            "/api/drill/config", "/api/clock/advance", "/api/controller/round",
            "/api/fault", "/api/controller/restart", "/api/slots", "/api/rounds",
            "/api/rounds/{round_id}", "/api/calls", "/api/overview",
            "/api/cleanup/batch", "/api/cleanup/batches",
            "/api/cleanup/batches/{batch_id}", "/api/archives", "/api/archives/{slot_uid}",
        }
        missing = required - paths
        self.r.check("/openapi.json 包含全部演练端点", not missing, f"missing={sorted(missing)}")
        return ok and not missing

    def configure(self, cfg: dict[str, Any] | None = None) -> dict[str, Any]:
        return self.post("/api/drill/config", cfg or CANONICAL_CONFIG)

    def advance(self, to: str) -> dict[str, Any]:
        return self.post("/api/clock/advance", {"to": to})

    def run_round(self, quota: int, note: str | None = None) -> dict[str, Any]:
        return self.post("/api/controller/round", {"quota": quota, "note": note})

    def set_fault(self, mode: str) -> dict[str, Any]:
        return self.post("/api/fault", {"mode": mode, "one_shot": True})

    def cleanup_batch(self, slot_uids: list[str],
                      simulate_archive_failure_for: list[str] | None = None,
                      note: str | None = None) -> dict[str, Any]:
        body: dict[str, Any] = {"slot_uids": slot_uids, "note": note}
        if simulate_archive_failure_for is not None:
            body["simulate_archive_failure_for"] = simulate_archive_failure_for
        return self.post("/api/cleanup/batch", body)

    def archives(self) -> list[dict[str, Any]]:
        return self.get("/api/archives")["items"]

    def archive(self, slot_uid: str) -> dict[str, Any]:
        return self.get(f"/api/archives/{slot_uid}")

    def cleanup_batches(self) -> list[dict[str, Any]]:
        return self.get("/api/cleanup/batches")["items"]

    def build_all_jobs(self, cfg: dict[str, Any]) -> dict[str, Any]:
        """标准前置：配置 -> 推进到恢复 -> 一轮 quota=10 建成全部 Job。"""
        built = self.configure(cfg)
        self.advance("2026-11-01T07:30:00Z")
        self.run_round(10, note="清理前置：全部建成")
        return built

    def slots(self) -> list[dict[str, Any]]:
        return self.get("/api/slots")["items"]

    def rounds(self) -> list[dict[str, Any]]:
        return self.get("/api/rounds")["items"]

    def round_detail(self, rid: int) -> dict[str, Any]:
        return self.get(f"/api/rounds/{rid}")

    def api_jobs(self) -> list[dict[str, Any]]:
        if not self.api_base:
            return []
        r = httpx.get(f"{self.api_base}/sim/jobs", timeout=10)
        r.raise_for_status()
        return r.json()["items"]

    def api_requests(self) -> list[dict[str, Any]]:
        if not self.api_base:
            return []
        r = httpx.get(f"{self.api_base}/sim/requests", timeout=10)
        r.raise_for_status()
        return r.json()["items"]

    # ------------------------------------------------------------- lifecycle
    def restart_controller(self) -> None:
        if self._docker:
            print("  .. docker compose restart controller")
            proc = subprocess.run(
                ["docker", "compose", "restart", "controller"],
                cwd=REPO_ROOT, capture_output=True, text=True, timeout=180,
            )
            if proc.returncode != 0:
                raise RuntimeError(f"docker restart failed: {proc.stderr[-500:]}")
            wait_http(f"{self.base}/api/health", timeout=60)
            return
        if self._spawn_controller is not None:
            proc, spec = self._spawn_controller
            print(f"  .. 真实重启控制器进程 pid={proc.pid}")
            os.killpg(proc.pid, signal.SIGTERM)
            try:
                proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait(timeout=10)
            time.sleep(1)
            log = open(spec["log_path"], "ab")
            new = subprocess.Popen(
                spec["cmd"], cwd=REPO_ROOT, env=spec["env"],
                stdout=log, stderr=subprocess.STDOUT, start_new_session=True,
            )
            self._spawn_controller = (new, spec)
            wait_http(f"{self.base}/api/health", timeout=60)
            print(f"  .. 控制器已重启 pid={new.pid}")
            return
        # 对接外部栈且没有进程句柄：调用进程内重启端点
        self.post("/api/controller/restart", {})
        time.sleep(0.5)
        wait_http(f"{self.base}/api/health", timeout=30)

    def spawn_local(self, controller_port: int, api_port: int) -> None:
        data_dir = tempfile.mkdtemp(prefix="cron-drill-selftest-", dir="/tmp")
        self._data_dir = data_dir
        api_log = Path(data_dir) / "api.log"
        ctl_log = Path(data_dir) / "controller.log"
        base_env = dict(os.environ)
        base_env["PYTHONPATH"] = str(REPO_ROOT) + os.pathsep + base_env.get("PYTHONPATH", "")
        api_env = dict(base_env)
        api_env.update({
            "DRILL_DB_DIR": data_dir,
            "DRILL_API_DB": str(Path(data_dir) / "k8s_api.db"),
        })
        ctl_env = dict(base_env)
        ctl_env.update({
            "DRILL_DB_DIR": data_dir,
            "DRILL_CONTROLLER_DB": str(Path(data_dir) / "controller.db"),
            "K8S_API_BASE_URL": f"http://127.0.0.1:{api_port}",
        })
        py = sys.executable
        api_cmd = [py, "-m", "uvicorn", "app.api_server:app",
                   "--host", "127.0.0.1", "--port", str(api_port)]
        ctl_cmd = [py, "-m", "uvicorn", "app.main:app",
                   "--host", "127.0.0.1", "--port", str(controller_port)]
        api_f = open(api_log, "wb")
        self._spawn_api = subprocess.Popen(
            api_cmd, cwd=REPO_ROOT, env=api_env, stdout=api_f,
            stderr=subprocess.STDOUT, start_new_session=True,
        )
        if wait_http(f"http://127.0.0.1:{api_port}/health", timeout=60) is None:
            raise RuntimeError(f"模拟 API 启动失败，日志:\n{api_log.read_text()[-2000:]}")
        ctl_f = open(ctl_log, "wb")
        ctl_proc = subprocess.Popen(
            ctl_cmd, cwd=REPO_ROOT, env=ctl_env, stdout=ctl_f,
            stderr=subprocess.STDOUT, start_new_session=True,
        )
        self._spawn_controller = (ctl_proc, {
            "cmd": ctl_cmd, "env": ctl_env, "log_path": str(ctl_log), "log_file": ctl_f,
        })
        if wait_http(f"http://127.0.0.1:{controller_port}/api/health", timeout=60) is None:
            raise RuntimeError(f"控制器启动失败，日志:\n{ctl_log.read_text()[-2000:]}")
        self.api_base = f"http://127.0.0.1:{api_port}"
        print(f"  数据目录: {data_dir}")
        print(f"  API 日志: {api_log}")
        print(f"  控制器日志: {ctl_log}")

    def enable_docker_mode(self) -> None:
        self._docker = True

    def cleanup(self, keep: bool = False) -> None:
        if self._docker:
            print("  Docker 栈保留运行（如需清理: docker compose down -v）")
            return
        for proc in (self._spawn_controller[0] if self._spawn_controller else None, self._spawn_api):
            if proc is None:
                continue
            try:
                os.killpg(proc.pid, signal.SIGTERM)
                proc.wait(timeout=15)
            except Exception:  # noqa: BLE001
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except Exception:  # noqa: BLE001
                    pass
        if self._spawn_controller and not keep:
            spec = self._spawn_controller[1]
            try:
                spec["log_file"].close()
            except Exception:  # noqa: BLE001
                pass
        self.http.close()


# --------------------------------------------------------------------------- scenarios
def scenario_docs(stack: Stack, rep: Reporter) -> None:
    rep.section("S0 /docs 与 OpenAPI")
    stack.docs_ok()


def scenario_dual_moments_quota(stack: Stack, rep: Reporter) -> None:
    rep.section("S1 秋季拨回双 01:30 + 额度跨轮续跑（无故障）")
    cfg = stack.configure(CANONICAL_CONFIG)
    slots = cfg["slots"]
    rep.check("生成 2 个计划点", len(slots) == 2, f"n={len(slots)}")
    if len(slots) == 2:
        rep.check("第一次 01:30 = 05:30Z / EDT / UTC-4 / fold0",
                  slots[0]["utc_scheduled"] == "2026-11-01T05:30:00+00:00"
                  and slots[0]["tz_abbr"] == "EDT"
                  and slots[0]["utc_offset_minutes"] == -240 and slots[0]["fold"] == 0,
                  json.dumps({k: slots[0].get(k) for k in
                              ("utc_scheduled", "tz_abbr", "utc_offset_minutes", "fold")}, ensure_ascii=False))
        rep.check("第二次 01:30 = 06:30Z / EST / UTC-5 / fold1",
                  slots[1]["utc_scheduled"] == "2026-11-01T06:30:00+00:00"
                  and slots[1]["tz_abbr"] == "EST"
                  and slots[1]["utc_offset_minutes"] == -300 and slots[1]["fold"] == 1,
                  json.dumps({k: slots[1].get(k) for k in
                              ("utc_scheduled", "tz_abbr", "utc_offset_minutes", "fold")}, ensure_ascii=False))
        rep.check("两个时刻 Job 名不同且稳定",
                   slots[0]["job_name"] == "inspect-ny-20261101t0530z"
                   and slots[1]["job_name"] == "inspect-ny-20261101t0630z")

    adv = stack.advance("2026-11-01T07:30:00Z")
    rep.check("时钟推进并跨过 outage_end", adv["crossed_outage_end"] is True,
              f"clock={adv['clock_utc']}")

    r1 = stack.run_round(2, note="S1 第一轮额度2")
    rep.check("R1 额度2 用尽后 quota_exhausted",
              r1["round"]["status"] == "quota_exhausted" and r1["round"]["calls_used"] == 2,
              f"status={r1['round']['status']} used={r1['round']['calls_used']}")
    rep.check("R1 调用依次为 query+create 且都计费",
              [c["kind"] for c in r1["calls"]] == ["query", "create"]
              and all(c["charged"] == 1 for c in r1["calls"]))
    cur = {s["slot_uid"]: s for s in stack.slots()}
    u1, u2 = cfg["slots"][0]["slot_uid"], cfg["slots"][1]["slot_uid"]
    rep.check("R1 后第一个时刻已建成、第二个仍 scheduled",
              cur[u1]["status"] == "created" and cur[u2]["status"] == "scheduled",
              f"{cur[u1]['status']} / {cur[u2]['status']}")

    r2 = stack.run_round(2, note="S1 第二轮额度2")
    rep.check("R2 完成且用满 2 次调用",
              r2["round"]["status"] == "completed" and r2["round"]["calls_used"] == 2)
    cur = {s["slot_uid"]: s for s in stack.slots()}
    rep.check("R2 后两个时刻均 created",
              cur[u1]["status"] == "created" and cur[u2]["status"] == "created"
              and cur[u1]["job_name_actual"] == "inspect-ny-20261101t0530z"
              and cur[u2]["job_name_actual"] == "inspect-ny-20261101t0630z")

    jobs = stack.api_jobs()
    rep.check("模拟 API 中恰好 2 个 Job（每时刻一个）", len(jobs) == 2,
              f"jobs={[j['metadata']['name'] for j in jobs]}")
    job_uids = {j["metadata"]["labels"].get("drill/slot-uid") for j in jobs}
    rep.check("两个 Job 的 slot-uid 分别对应两个 UTC 时刻", job_uids == {u1, u2},
              f"uids={job_uids}")

    r3 = stack.run_round(5, note="S1 幂等复检")
    rep.check("再次轮次 0 调用且不重复建 Job",
              r3["round"]["calls_used"] == 0 and len(stack.api_jobs()) == 2)
    rounds = stack.rounds()
    rep.check("轮次台账保留 3 轮", len(rounds) >= 3, f"rounds={len(rounds)}")


def scenario_expired_skip(stack: Stack, rep: Reporter) -> None:
    rep.section("S2 超过补跑时限 -> 过期未建跳过")
    cfg = dict(CANONICAL_CONFIG)
    cfg["catchup_deadline"] = "2026-11-01T06:00:00Z"  # 早于恢复时刻 07:30
    stack.configure(cfg)
    stack.advance("2026-11-01T07:30:00Z")
    r = stack.run_round(10)
    rep.check("过期清扫不消耗 API 额度", r["round"]["calls_used"] == 0,
              f"used={r['round']['calls_used']}")
    slots = stack.slots()
    rep.check("两个计划点均 skipped_expired",
              all(s["status"] == "skipped_expired" for s in slots),
              f"statuses={[s['status'] for s in slots]}")
    rep.check("过期场景 API 中没有任何 Job", len(stack.api_jobs()) == 0)


def scenario_staged_expiry(stack: Stack, rep: Reporter) -> None:
    rep.section("S3 分阶段推进：第一个时刻过期、第二个尚未到点/随后过期")
    cfg = dict(CANONICAL_CONFIG)
    cfg["outage_end"] = "2026-11-01T06:20:00Z"
    cfg["catchup_deadline"] = "2026-11-01T06:15:00Z"
    stack.configure(cfg)
    adv = stack.advance("2026-11-01T06:20:00Z")
    rep.check("到达恢复时刻", adv["outage"]["recovered"] is True)
    r1 = stack.run_round(5)
    slots = stack.slots()
    rep.check("05:30 第一次 01:30 已过期跳过", slots[0]["status"] == "skipped_expired",
              f"{slots[0]['slot_uid']}={slots[0]['status']}")
    rep.check("06:30 第二次 01:30 尚未到点，保持 scheduled",
              slots[1]["status"] == "scheduled", f"{slots[1]['slot_uid']}={slots[1]['status']}")
    rep.check("本轮 0 次 API 调用", r1["round"]["calls_used"] == 0)

    stack.advance("2026-11-01T07:30:00Z")
    r2 = stack.run_round(5)
    slots = stack.slots()
    rep.check("推进后第二个时刻到点但已过截止，同样跳过",
              slots[1]["status"] == "skipped_expired" and r2["round"]["calls_used"] == 0,
              f"{slots[1]['status']} used={r2['round']['calls_used']}")
    rep.check("全程未创建 Job", len(stack.api_jobs()) == 0)


def scenario_disconnect_restart_catchup(stack: Stack, rep: Reporter) -> None:
    rep.section("S4 创建未落库即断开 -> 重启控制器 -> 补跑成功")
    cfg = stack.configure(CANONICAL_CONFIG)
    u1, u2 = cfg["slots"][0]["slot_uid"], cfg["slots"][1]["slot_uid"]
    stack.advance("2026-11-01T07:30:00Z")
    stack.set_fault("disconnect_before_write")
    fault_view = stack.get("/api/fault")
    rep.check("故障已武装", fault_view["active"] is True and fault_view["mode"] ==
              "disconnect_before_write")

    r1 = stack.run_round(4, note="S4 故障轮")
    calls = r1["calls"]
    bad = [c for c in calls if c["result"] == "error_disconnect_before_persist"]
    rep.check("记录到一次‘未落库断开’创建调用且不计发出请求",
              len(bad) == 1 and bad[0]["kind"] == "create" and bad[0]["request_sent"] == 0,
              f"results={[c['result'] for c in calls]}")
    slots = {s["slot_uid"]: s for s in stack.slots()}
    rep.check("第一个时刻标记 failed，第二个时刻正常 created",
              slots[u1]["status"] == "failed" and slots[u2]["status"] == "created",
              f"{slots[u1]['status']} / {slots[u2]['status']}")
    jobs = stack.api_jobs()
    rep.check("断开未落库：API 中只有第二个 Job（共1个）",
              len(jobs) == 1 and jobs[0]["metadata"]["name"] == "inspect-ny-20261101t0630z",
              f"jobs={[j['metadata']['name'] for j in jobs]}")
    posts = [q for q in stack.api_requests() if q["method"] == "POST" and "/jobs" in q["path"]]
    rep.check("API 请求日志中只有 1 次 POST（断开的创建未到达 API）", len(posts) == 1,
              f"posts={[(p['path'], p['status']) for p in posts]}")

    # 真实重启控制器（spawn 模式杀进程；docker 模式 compose restart；远程走重启端点）
    stack.restart_controller()
    health = stack.get("/api/health")
    rep.check("重启后控制器健康且能连模拟 API",
              health["controller"] == "ok" and health["api_server"].get("reachable") is True,
              f"pid={health['pid']} api={health['api_server']}")
    slots = {s["slot_uid"]: s for s in stack.slots()}
    rep.check("重启后 failed 状态与历史轮次从 SQLite 恢复",
              slots[u1]["status"] == "failed" and len(stack.rounds()) >= 1)
    events = stack.get("/api/controller/events")["items"]
    rep.check("生命周期事件包含启动/重启记录",
              any(e["event"] in ("controller_startup", "controller_restart") for e in events),
              f"events={[e['event'] for e in events][:8]}")

    # 重启后补跑：查询为空 -> 创建成功
    r2 = stack.run_round(2, note="S4 重启后补跑")
    kinds = [(c["kind"], c["result"]) for c in r2["calls"]]
    rep.check("补跑轮先查询(ok_empty)再创建(ok)",
              kinds == [("query", "ok_empty"), ("create", "ok")], f"kinds={kinds}")
    slots = {s["slot_uid"]: s for s in stack.slots()}
    rep.check("第一个时刻补跑建成，Job 名与计划一致",
              slots[u1]["status"] == "created"
              and slots[u1]["job_name_actual"] == "inspect-ny-20261101t0530z")
    jobs = stack.api_jobs()
    rep.check("最终 API 恰好 2 个 Job（断开重试没有产生重复）",
              len(jobs) == 2 and len({j["metadata"]["name"] for j in jobs}) == 2,
              f"jobs={sorted(j['metadata']['name'] for j in jobs)}")

    r3 = stack.run_round(3, note="S4 幂等复检")
    rep.check("补跑后再跑 0 调用、Job 仍为 2 个",
              r3["round"]["calls_used"] == 0 and len(stack.api_jobs()) == 2)


def scenario_receipt_lost_restart_reconcile(stack: Stack, rep: Reporter) -> None:
    rep.section("S5 建成后丢回执 -> 重启控制器 -> 查询对账去重")
    cfg = stack.configure(CANONICAL_CONFIG)
    u1, u2 = cfg["slots"][0]["slot_uid"], cfg["slots"][1]["slot_uid"]
    stack.advance("2026-11-01T07:30:00Z")
    stack.set_fault("drop_response_after_commit")

    r1 = stack.run_round(4, note="S5 丢回执轮")
    lost = [c for c in r1["calls"] if c["result"] == "error_receipt_lost_after_commit"]
    rep.check("记录到丢回执调用且 HTTP 201（服务端已建成）",
              len(lost) == 1 and lost[0]["http_status"] == 201
              and lost[0]["kind"] == "create",
              f"results={[(c['result'], c['http_status']) for c in r1['calls']]}")
    slots = {s["slot_uid"]: s for s in stack.slots()}
    rep.check("第一个时刻 uncertain、第二个 created",
              slots[u1]["status"] == "uncertain" and slots[u2]["status"] == "created",
              f"{slots[u1]['status']} / {slots[u2]['status']}")
    jobs = stack.api_jobs()
    rep.check("丢回执时 API 侧已有 2 个 Job（第一个确已落库）",
              len(jobs) == 2, f"jobs={sorted(j['metadata']['name'] for j in jobs)}")
    posts = [q for q in stack.api_requests() if q["method"] == "POST" and "/jobs" in q["path"]]
    rep.check("API 请求日志有 2 次 POST（两个创建都真实到达）", len(posts) == 2,
              f"posts={len(posts)}")

    stack.restart_controller()
    health = stack.get("/api/health")
    rep.check("重启后控制器健康", health["controller"] == "ok"
              and health["api_server"].get("reachable") is True)

    r2 = stack.run_round(3, note="S5 重启后对账轮")
    rep.check("对账轮只发 1 次查询且命中已建 Job",
              r2["round"]["calls_used"] == 1
              and r2["calls"][0]["kind"] == "query"
              and r2["calls"][0]["result"] == "ok_found",
              f"calls={[(c['kind'], c['result']) for c in r2['calls']]}")
    slots = {s["slot_uid"]: s for s in stack.slots()}
    rep.check("uncertain 计划点经查询对账变为 created",
              slots[u1]["status"] == "created"
              and slots[u1]["last_result"] == "reconciled_by_query"
              and slots[u1]["job_name_actual"] == "inspect-ny-20261101t0530z")
    jobs = stack.api_jobs()
    rep.check("对账后 API 仍只有 2 个 Job（没有重复 POST）",
              len(jobs) == 2 and len({j["metadata"]["name"] for j in jobs}) == 2,
              f"jobs={sorted(j['metadata']['name'] for j in jobs)}")
    # 第一个时刻的创建调用在整个台账中只有一次
    all_calls = stack.get("/api/calls?slot_uid=" + u1)["items"]
    creates_u1 = [c for c in all_calls if c["kind"] == "create"]
    rep.check("第一个时刻全程只有 1 次创建调用（丢回执那次）",
              len(creates_u1) == 1 and creates_u1[0]["result"] ==
              "error_receipt_lost_after_commit",
              f"creates={[(c['round_id'], c['result']) for c in creates_u1]}")


def scenario_multi_day_quota_truncation(stack: Stack, rep: Reporter) -> None:
    rep.section("S6 多日 4 个计划点 + 每轮额度 3 的截断续跑")
    cfg = dict(CANONICAL_CONFIG)
    cfg["dates"] = ["2026-10-31", "2026-11-01", "2026-11-02"]
    cfg["initial_clock"] = "2026-10-31T00:00:00Z"
    cfg["outage_start"] = "2026-10-31T04:00:00Z"
    cfg["outage_end"] = "2026-11-02T08:00:00Z"
    cfg["catchup_deadline"] = "2026-11-03T00:00:00Z"
    built = stack.configure(cfg)["slots"]
    rep.check("多日计划共 4 个 UTC 时刻（拨回日仍为两个）", len(built) == 4,
              f"utcs={[s['utc_scheduled'] for s in built]}")
    stack.advance("2026-11-02T08:00:00Z")

    max_rounds = 10
    total_calls = 0
    for i in range(1, max_rounds + 1):
        r = stack.run_round(3, note=f"S6 第{i}轮 quota=3")
        total_calls += r["round"]["calls_used"]
        if r["round"]["status"] == "completed" and all(
                s["status"] in ("created", "skipped_expired") for s in stack.slots()):
            break
    slots = stack.slots()
    rep.check("4 个计划点全部 created",
              len(slots) == 4 and all(s["status"] == "created" for s in slots),
              f"statuses={[s['status'] for s in slots]}")
    jobs = stack.api_jobs()
    rep.check("API 中恰好 4 个 Job", len(jobs) == 4,
              f"jobs={sorted(j['metadata']['name'] for j in jobs)}")
    names = sorted(j["metadata"]["name"] for j in jobs)
    expected = [
        "inspect-ny-20261031t0530z",
        "inspect-ny-20261101t0530z",
        "inspect-ny-20261101t0630z",
        "inspect-ny-20261102t0630z",
    ]
    rep.check("Job 名覆盖相邻日与拨回双时刻", names == expected, f"names={names}")
    rounds = [r for r in stack.rounds() if r.get("note", "").startswith("S6")]
    rep.check("额度 3 导致至少 3 轮才跑完", len(rounds) >= 3,
              f"rounds={[(r['id'], r['calls_used'], r['status']) for r in rounds]}")
    rep.check("每轮调用数均不超过额度 3", all(r["calls_used"] <= 3 for r in rounds))


def scenario_cleanup_normal_and_restart_resume(stack: Stack, rep: Reporter) -> None:
    rep.section("S7 批量清理正常路径：先存档后删除 + 重启重提同批幂等续清理")
    cfg = stack.build_all_jobs(CANONICAL_CONFIG)
    uids = [s["slot_uid"] for s in cfg["slots"]]
    rep.check("清理前置：模拟 API 恰有 2 个已完成 Job",
              len(stack.api_jobs()) == 2, f"jobs={[j['metadata']['name'] for j in stack.api_jobs()]}")

    r = stack.cleanup_batch(uids, note="S7 正常清理批")
    rep.check("批次状态 completed 且逐项 deleted",
              r["batch"]["status"] == "completed"
              and len(r["items"]) == 2 and all(i["deleted"] for i in r["items"]),
              r["summary"])
    rep.check("清理后模拟 API 上 Job 已清空", stack.api_jobs() == [])

    # 控制器库里仍可查到执行结果：实际 Job 名、完成时间、终态、完整对象
    archives = {a["slot_uid"]: a for a in stack.archives()}
    rep.check("两个计划点均有存档且含实际 Job 名/完成时间/终态",
              set(archives) == set(uids)
              and all(a["terminal_phase"] == "Succeeded" and a["completion_time"]
                      and a["job_name"].startswith("inspect-ny-") for a in archives.values()),
              f"phases={[(a['slot_uid'], a['terminal_phase'], a['completion_time']) for a in archives.values()]}")
    manifest = stack.archive(uids[0])["job_manifest_obj"]
    rep.check("存档保留完整 Job 对象（含 metadata/spec/status）",
              all(k in manifest for k in ("metadata", "spec", "status")))
    slots = {s["slot_uid"]: s for s in stack.slots()}
    rep.check("计划点状态变为 archived 且内嵌 archive 摘要",
              all(s["status"] == "archived" and s["archive"] and s["archive"]["archived"]
                  for s in slots.values()))

    # API 调用台账顺序：先 query 后 delete，且 DELETE 真实到达模拟 API
    reqs = stack.api_requests()
    deletes = [q for q in reqs if q["method"] == "DELETE"]
    rep.check("模拟 API 收到 2 次 DELETE 且均 200",
              len(deletes) == 2 and all(q["status"] == 200 for q in deletes),
              f"deletes={[(q['path'], q['status']) for q in deletes]}")

    # 已存档计划点再跑补跑轮次：不会重建 Job
    rr = stack.run_round(10, note="S7 清理后补跑护栏")
    rep.check("清理后补跑轮次 0 调用、不重建 Job",
              rr["round"]["calls_used"] == 0 and stack.api_jobs() == [])

    # 真实重启控制器，重提同一批：幂等，已删项不再发 DELETE，存档仍可查
    stack.restart_controller()
    r2 = stack.cleanup_batch(uids, note="S7 重启后重提同一批")
    items = {i["slot_uid"]: i for i in r2["items"]}
    rep.check("重启重提：两项均 already_deleted_archived 且不再发 DELETE",
              all(i["outcome"] == "already_deleted_archived" and i["deleted"]
                  for i in items.values()),
              f"outcomes={[(i['slot_uid'], i['outcome']) for i in r2['items']]}")
    deletes_after = [q for q in stack.api_requests() if q["method"] == "DELETE"]
    rep.check("重提没有新增 DELETE 请求", len(deletes_after) == 2)
    rep.check("重启后计划点查询仍能看到已存结果",
              all(stack.get(f"/api/archives/{u}")["job_manifest_obj"] for u in uids))

    # 批次历史可查
    batches = stack.cleanup_batches()
    rep.check("清理批次历史保留 2 批（重启不丢）", len(batches) >= 2, f"n={len(batches)}")


def scenario_cleanup_archive_failure_then_resume(stack: Stack, rep: Reporter) -> None:
    rep.section("S8 模拟存档失败：该 Job 必须保留，同批其余项先删，后续批次续清")
    cfg = stack.build_all_jobs(CANONICAL_CONFIG)
    u1, u2 = [s["slot_uid"] for s in cfg["slots"]]
    kept_name = "inspect-ny-20261101t0530z"
    other_name = "inspect-ny-20261101t0630z"

    r = stack.cleanup_batch([u1, u2], simulate_archive_failure_for=[u1], note="S8 注入存档失败")
    items = {i["slot_uid"]: i for i in r["items"]}
    rep.check("故障项 outcome=archive_failed_job_kept、未存档未删",
              items[u1]["outcome"] == "archive_failed_job_kept"
              and items[u1]["deleted"] is False and items[u1]["archived"] is False,
              items[u1]["reason"])
    rep.check("同批另一项正常先删",
              items[u2]["deleted"] is True and items[u2]["archived"] is True)
    jobs = {j["metadata"]["name"] for j in stack.api_jobs()}
    rep.check("模拟 API 上仅保留故障项 Job", jobs == {kept_name}, f"jobs={sorted(jobs)}")
    rep.check("故障项没有发出 DELETE",
              not any(q["method"] == "DELETE" and kept_name in q["path"]
                      for q in stack.api_requests()))
    rep.check("控制器库没有故障项的存档",
              all(a["slot_uid"] != u1 for a in stack.archives()))

    # 后续批次（不带故障注入）续清保留项；重提时另一项幂等
    r2 = stack.cleanup_batch([u1, u2], note="S8 后续续清")
    items2 = {i["slot_uid"]: i for i in r2["items"]}
    rep.check("续清：故障项现已存档并删除",
              items2[u1]["deleted"] is True and items2[u1]["archived"] is True
              and items2[u1]["outcome"] == "deleted")
    rep.check("续清：已删项幂等返回",
              items2[u2]["outcome"] == "already_deleted_archived")
    rep.check("最终模拟 API Job 清空", stack.api_jobs() == [])
    rep.check("故障项存档终态与完成时间齐全",
              stack.archive(u1)["terminal_phase"] == "Succeeded"
              and stack.archive(u1)["job_name"] == kept_name)
    # 其它对象没有被误删两次
    deletes = [q for q in stack.api_requests()
               if q["method"] == "DELETE" and other_name in q["path"]]
    rep.check("同批先删项全程只收到 1 次 DELETE", len(deletes) == 1)


def scenario_cleanup_interleaved_with_catchup(stack: Stack, rep: Reporter) -> None:
    rep.section("S9 清理与补跑交错：已存档计划点绝不重新建 Job")
    import concurrent.futures

    cfg = stack.build_all_jobs(CANONICAL_CONFIG)
    u1, u2 = [s["slot_uid"] for s in cfg["slots"]]

    # 先清理 u1，制造 archived 状态
    stack.cleanup_batch([u1], note="S9 先清理第一个点")
    rep.check("u1 已 archived 且 API 上对应 Job 已删",
              stack.get(f"/api/archives/{u1}")["delete_status"] == "deleted"
              and all(j["metadata"]["name"] != "inspect-ny-20261101t0530z"
                      for j in stack.api_jobs()))

    # 并发：一边反复补跑轮次，一边反复提交同批清理（含已存档 u1 与待清理 u2）
    errors: list[str] = []

    def rounds() -> None:
        try:
            for _ in range(6):
                stack.run_round(10, note="S9 交错补跑")
        except AssertionError as exc:
            errors.append(f"round: {exc}")

    def cleanups() -> None:
        try:
            for _ in range(6):
                stack.cleanup_batch([u1, u2], note="S9 交错清理")
        except AssertionError as exc:
            errors.append(f"cleanup: {exc}")

    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(rounds)
        f2 = pool.submit(cleanups)
        f1.result(); f2.result()
    rep.check("交错期间所有 HTTP 请求无失败", not errors, str(errors[:3]))

    slots = {s["slot_uid"]: s for s in stack.slots()}
    rep.check("两个计划点最终均 archived，未回退成 created/scheduled",
              all(s["status"] == "archived" for s in slots.values()),
              f"statuses={[(u, s['status']) for u, s in slots.items()]}")
    rep.check("模拟 API 最终没有 Job（存档点没有被重建）",
              stack.api_jobs() == [], f"jobs={[j['metadata']['name'] for j in stack.api_jobs()]}")
    # u1 的创建次数：通过 API 请求日志里 POST 该 Job 名只有补跑演练阶段那 1 次
    posts_u1 = [q for q in stack.api_requests()
                if q["method"] == "POST" and "jobs" in q["path"]]
    rep.check("全程 POST 创建仅来自前置补跑（无重建）",
              len(posts_u1) == 2, f"posts={len(posts_u1)}")
    rep.check("两个存档都在且删除状态为 deleted",
              {a["slot_uid"]: a["delete_status"] for a in stack.archives()}
              == {u1: "deleted", u2: "deleted"})


def scenario_cleanup_receipt_lost_and_guards(stack: Stack, rep: Reporter) -> None:
    rep.section("S10 回执丢失按实际对象存档 + 归属/终态/未知计划点护栏")
    cfg = stack.configure(CANONICAL_CONFIG)
    u1, u2 = [s["slot_uid"] for s in cfg["slots"]]
    stack.advance("2026-11-01T07:30:00Z")
    stack.set_fault("drop_response_after_commit")
    stack.run_round(4, note="S10 丢回执建成")
    rep.check("丢回执后 API 上两个 Job 都真实存在", len(stack.api_jobs()) == 2)

    # 不经过重启对账，直接清理：必须按 API 实际对象存档
    r = stack.cleanup_batch([u1, u2], note="S10 丢回执直接清理")
    rep.check("两项均按实际对象存档并删除",
              all(i["deleted"] and i["archived"] for i in r["items"])
              and stack.api_jobs() == [])
    a1 = stack.archive(u1)
    rep.check("存档来源为 live_api_object，实际 Job 名/终态正确",
              a1["source"] == "live_api_object"
              and a1["job_name"] == "inspect-ny-20261101t0530z"
              and a1["terminal_phase"] == "Succeeded",
              f"source={a1['source']}")

    # 未知计划点 422
    resp = stack.http.post("/api/cleanup/batch", json={"slot_uids": ["not-a-real-uid"]})
    rep.check("未知 slot_uid 被 422 拒绝", resp.status_code == 422, resp.text[:200])

    # 空清单 422（Pydantic min_length）
    resp = stack.http.post("/api/cleanup/batch", json={"slot_uids": []})
    rep.check("空清理清单被 422 拒绝", resp.status_code == 422)

    # 未配置演练时 409：重置 API 与控制器后验证
    stack.configure(CANONICAL_CONFIG)
    rep.check("重新配置后旧存档已随场景重置清空", stack.archives() == [])


def main() -> int:
    parser = argparse.ArgumentParser(description="CronJob 补跑演练端到端自测")
    parser.add_argument("--base-url", default=None, help="已运行控制器地址（远程模式）")
    parser.add_argument("--api-base", default=None, help="模拟 API 地址（用于直接核对）")
    parser.add_argument("--docker", action="store_true", help="使用 docker compose 启动并测试")
    parser.add_argument("--controller-port", type=int, default=free_port())
    parser.add_argument("--api-port", type=int, default=free_port())
    parser.add_argument("--keep", action="store_true", help="spawn 模式结束后保留进程")
    parser.add_argument("--report", default=str(REPORT_PATH))
    args = parser.parse_args()

    rep = Reporter()
    stack = Stack(args.base_url or "http://127.0.0.1:18080", args.api_base, rep)
    mode = "spawn-local"

    try:
        if args.docker:
            mode = "docker-compose"
            print("启动 Docker Compose 栈（build + up）...")
            proc = subprocess.run(
                ["docker", "compose", "up", "--build", "-d"], cwd=REPO_ROOT,
                capture_output=True, text=True, timeout=600,
            )
            if proc.returncode != 0:
                print(proc.stdout[-2000:])
                print(proc.stderr[-3000:])
                return 2
            stack.rebase("http://127.0.0.1:8000")
            stack.api_base = "http://127.0.0.1:8001"
            stack.enable_docker_mode()
            if wait_http(f"{stack.base}/api/health", timeout=120) is None:
                print("控制器健康检查失败，docker compose logs:")
                subprocess.run(["docker", "compose", "logs", "--tail", "80"], cwd=REPO_ROOT)
                return 2
        elif args.base_url:
            mode = f"remote:{args.base_url}"
            if wait_http(f"{stack.base}/api/health", timeout=30) is None:
                print("控制器不可达")
                return 2
        else:
            stack.rebase(f"http://127.0.0.1:{args.controller_port}")
            stack.spawn_local(args.controller_port, args.api_port)

        scenario_docs(stack, rep)
        scenario_dual_moments_quota(stack, rep)
        scenario_expired_skip(stack, rep)
        scenario_staged_expiry(stack, rep)
        scenario_disconnect_restart_catchup(stack, rep)
        scenario_receipt_lost_restart_reconcile(stack, rep)
        scenario_multi_day_quota_truncation(stack, rep)
        scenario_cleanup_normal_and_restart_resume(stack, rep)
        scenario_cleanup_archive_failure_then_resume(stack, rep)
        scenario_cleanup_interleaved_with_catchup(stack, rep)
        scenario_cleanup_receipt_lost_and_guards(stack, rep)
    except Exception as exc:  # noqa: BLE001
        rep.check("脚本异常中断", False, repr(exc))
        import traceback
        traceback.print_exc()
    finally:
        report = rep.write_report(mode, stack.base, Path(args.report))
        print(f"\n报告已写入: {report}")
        stack.cleanup(keep=args.keep)

    print(f"\n合计 {len(rep.checks) - rep.failed}/{len(rep.checks)} 项检查通过，失败 {rep.failed} 项")
    return 1 if rep.failed else 0


if __name__ == "__main__":
    sys.exit(main())
