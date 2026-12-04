"""控制器 SQLite 持久化层。

所有演练状态都落 SQLite，因此：
* 控制器进程被重启（本地 kill/重启 或 ``docker compose restart controller``）后，
  计划点状态、轮次、API 调用台账、故障配置都能恢复；
* “每个时刻最多一个 Job”的控制器侧约束由 ``slots.slot_uid`` / ``job_name``
  唯一键以及对账逻辑共同保证。
"""

from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

from .timeplan import PlannedSlot, parse_iso_utc, to_iso_utc

SCHEMA_VERSION = 1

_SLOT_COLUMNS = [
    "slot_uid", "local_date", "local_clock", "utc_scheduled", "utc_compact",
    "tz_name", "tz_abbr", "utc_offset_minutes", "fold", "occurrence_index",
    "job_name", "status", "attempts", "job_name_actual", "last_error",
    "last_result", "created_round_id", "updated_real",
]


def now_real_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class ControllerStore:
    """线程安全的 SQLite 访问对象（FastAPI 同步路由跑在线程池里）。"""

    def __init__(self, db_path: str | Path):
        self.db_path = str(db_path)
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            self.db_path, check_same_thread=False, isolation_level=None
        )
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA foreign_keys=ON")
        self.init_schema()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    # ------------------------------------------------------------------ schema
    def init_schema(self) -> None:
        with self._lock:
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS meta (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS config (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    payload TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS clock_state (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    now_utc TEXT NOT NULL,
                    updated_real TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS schedule_slots (
                    slot_uid TEXT PRIMARY KEY,
                    local_date TEXT NOT NULL,
                    local_clock TEXT NOT NULL,
                    utc_scheduled TEXT NOT NULL,
                    utc_compact TEXT NOT NULL,
                    tz_name TEXT NOT NULL,
                    tz_abbr TEXT NOT NULL,
                    utc_offset_minutes INTEGER NOT NULL,
                    fold INTEGER NOT NULL,
                    occurrence_index INTEGER NOT NULL,
                    job_name TEXT NOT NULL UNIQUE,
                    status TEXT NOT NULL DEFAULT 'scheduled',
                    attempts INTEGER NOT NULL DEFAULT 0,
                    job_name_actual TEXT,
                    last_error TEXT,
                    last_result TEXT,
                    created_round_id INTEGER,
                    updated_real TEXT
                );
                CREATE INDEX IF NOT EXISTS idx_slots_status ON schedule_slots(status);
                CREATE INDEX IF NOT EXISTS idx_slots_utc ON schedule_slots(utc_scheduled);

                CREATE TABLE IF NOT EXISTS rounds (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    quota INTEGER NOT NULL,
                    calls_used INTEGER NOT NULL DEFAULT 0,
                    status TEXT NOT NULL,
                    virtual_start TEXT NOT NULL,
                    virtual_end TEXT,
                    real_started TEXT NOT NULL,
                    real_finished TEXT,
                    summary TEXT,
                    note TEXT
                );

                CREATE TABLE IF NOT EXISTS api_calls (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    round_id INTEGER NOT NULL REFERENCES rounds(id),
                    seq INTEGER NOT NULL,
                    kind TEXT NOT NULL,
                    op TEXT NOT NULL,
                    slot_uid TEXT,
                    method TEXT NOT NULL,
                    path TEXT NOT NULL,
                    request_body TEXT,
                    http_status INTEGER,
                    result TEXT NOT NULL,
                    request_sent INTEGER NOT NULL DEFAULT 1,
                    charged INTEGER NOT NULL DEFAULT 1,
                    detail TEXT,
                    virtual_time TEXT NOT NULL,
                    real_time TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_calls_round ON api_calls(round_id);
                CREATE INDEX IF NOT EXISTS idx_calls_slot ON api_calls(slot_uid);

                CREATE TABLE IF NOT EXISTS fault_state (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    mode TEXT NOT NULL DEFAULT 'off',
                    armed INTEGER NOT NULL DEFAULT 0,
                    one_shot INTEGER NOT NULL DEFAULT 1,
                    updated_real TEXT
                );

                CREATE TABLE IF NOT EXISTS controller_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    event TEXT NOT NULL,
                    pid INTEGER,
                    detail TEXT,
                    virtual_time TEXT,
                    real_time TEXT NOT NULL
                );
                """
            )
            self._conn.execute(
                "INSERT OR IGNORE INTO meta(key, value) VALUES('schema_version', ?)",
                (str(SCHEMA_VERSION),),
            )
            self._conn.execute(
                "INSERT OR IGNORE INTO fault_state(id, mode, armed, one_shot, updated_real) "
                "VALUES(1, 'off', 0, 1, ?)",
                (now_real_iso(),),
            )

    # ------------------------------------------------------------------ config
    def save_config(self, payload: dict[str, Any], initial_clock_utc: str) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO config(id, payload) VALUES(1, ?) "
                "ON CONFLICT(id) DO UPDATE SET payload=excluded.payload",
                (json.dumps(payload, ensure_ascii=False),),
            )
            self._conn.execute(
                "INSERT INTO clock_state(id, now_utc, updated_real) VALUES(1, ?, ?) "
                "ON CONFLICT(id) DO UPDATE SET now_utc=excluded.now_utc, "
                "updated_real=excluded.updated_real",
                (initial_clock_utc, now_real_iso()),
            )

    def get_config(self) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute("SELECT payload FROM config WHERE id=1").fetchone()
        return json.loads(row["payload"]) if row else None

    # ------------------------------------------------------------------ clock
    def get_clock(self) -> str | None:
        with self._lock:
            row = self._conn.execute("SELECT now_utc FROM clock_state WHERE id=1").fetchone()
        return row["now_utc"] if row else None

    def set_clock(self, now_utc: datetime | str) -> str:
        value = now_utc if isinstance(now_utc, str) else to_iso_utc(now_utc)
        # 统一成带 +00:00 的规范形式
        value = to_iso_utc(parse_iso_utc(value))
        with self._lock:
            self._conn.execute(
                "UPDATE clock_state SET now_utc=?, updated_real=? WHERE id=1",
                (value, now_real_iso()),
            )
        return value

    # ------------------------------------------------------------------ slots
    def replace_slots(self, slots: Iterable[PlannedSlot]) -> None:
        """用新计划整体替换计划点（重置演练时调用）。"""
        slots = list(slots)
        with self._lock:
            self._conn.execute("DELETE FROM api_calls")
            self._conn.execute("DELETE FROM rounds")
            self._conn.execute("DELETE FROM schedule_slots")
            for s in slots:
                d = s.to_dict()
                self._conn.execute(
                    """
                    INSERT INTO schedule_slots(
                        slot_uid, local_date, local_clock, utc_scheduled, utc_compact,
                        tz_name, tz_abbr, utc_offset_minutes, fold, occurrence_index,
                        job_name, status, attempts, updated_real
                    ) VALUES (?,?,?,?,?,?,?,?,?,?,?, 'scheduled', 0, ?)
                    """,
                    (
                        d["slot_uid"], d["local_date"], d["local_clock"], d["utc_scheduled"],
                        d["utc_compact"], d["tz_name"], d["tz_abbr"], d["utc_offset_minutes"],
                        d["fold"], d["occurrence_index"], d["job_name"], now_real_iso(),
                    ),
                )
            self._conn.execute(
                "UPDATE fault_state SET mode='off', armed=0, updated_real=?", (now_real_iso(),)
            )

    def list_slots(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM schedule_slots ORDER BY utc_scheduled, slot_uid"
            ).fetchall()
        return [dict(r) for r in rows]

    def get_slot(self, slot_uid: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM schedule_slots WHERE slot_uid=?", (slot_uid,)
            ).fetchone()
        return dict(row) if row else None

    def update_slot(self, slot_uid: str, **fields: Any) -> None:
        if not fields:
            return
        fields["updated_real"] = now_real_iso()
        sets = ", ".join(f"{k}=?" for k in fields)
        values = list(fields.values()) + [slot_uid]
        with self._lock:
            self._conn.execute(
                f"UPDATE schedule_slots SET {sets} WHERE slot_uid=?", values
            )

    # ------------------------------------------------------------------ rounds
    def create_round(self, quota: int, virtual_start: str, note: str | None) -> int:
        with self._lock:
            cur = self._conn.execute(
                "INSERT INTO rounds(quota, calls_used, status, virtual_start, "
                "real_started, note) VALUES (?, 0, 'running', ?, ?, ?)",
                (quota, virtual_start, now_real_iso(), note),
            )
            return int(cur.lastrowid)

    def finish_round(
        self, round_id: int, status: str, calls_used: int, summary: str, virtual_end: str
    ) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE rounds SET status=?, calls_used=?, summary=?, virtual_end=?, "
                "real_finished=? WHERE id=?",
                (status, calls_used, summary, virtual_end, now_real_iso(), round_id),
            )

    def list_rounds(self, limit: int = 100) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM rounds ORDER BY id DESC LIMIT ?", (limit,)
            ).fetchall()
        return [dict(r) for r in rows]

    def get_round(self, round_id: int) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM rounds WHERE id=?", (round_id,)).fetchone()
        return dict(row) if row else None

    # ------------------------------------------------------------------ calls
    def add_call(self, *, round_id: int, seq: int, kind: str, op: str,
                 slot_uid: str | None, method: str, path: str,
                 request_body: str | None, virtual_time: str) -> int:
        with self._lock:
            cur = self._conn.execute(
                """
                INSERT INTO api_calls(
                    round_id, seq, kind, op, slot_uid, method, path, request_body,
                    result, request_sent, charged, virtual_time, real_time
                ) VALUES (?,?,?,?,?,?,?,?,'pending',1,1,?,?)
                """,
                (
                    round_id, seq, kind, op, slot_uid, method, path, request_body,
                    virtual_time, now_real_iso(),
                ),
            )
            return int(cur.lastrowid)

    def finish_call(self, call_id: int, *, result: str, http_status: int | None = None,
                    detail: str | None = None, request_sent: bool = True) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE api_calls SET result=?, http_status=?, detail=?, request_sent=? "
                "WHERE id=?",
                (result, http_status, detail, 1 if request_sent else 0, call_id),
            )

    def list_calls(self, round_id: int | None = None, limit: int = 500) -> list[dict[str, Any]]:
        with self._lock:
            if round_id is None:
                rows = self._conn.execute(
                    "SELECT * FROM api_calls ORDER BY id ASC LIMIT ?", (limit,)
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM api_calls WHERE round_id=? ORDER BY seq ASC, id ASC LIMIT ?",
                    (round_id, limit),
                ).fetchall()
        return [dict(r) for r in rows]

    # ------------------------------------------------------------------ fault
    def get_fault(self) -> dict[str, Any]:
        with self._lock:
            row = self._conn.execute("SELECT * FROM fault_state WHERE id=1").fetchone()
        return dict(row)

    def set_fault(self, mode: str, armed: bool, one_shot: bool = True) -> dict[str, Any]:
        with self._lock:
            self._conn.execute(
                "UPDATE fault_state SET mode=?, armed=?, one_shot=?, updated_real=? WHERE id=1",
                (mode, 1 if armed else 0, 1 if one_shot else 0, now_real_iso()),
            )
            row = self._conn.execute("SELECT * FROM fault_state WHERE id=1").fetchone()
        return dict(row)

    def consume_fault_if_armed(self, expected_mode: str) -> bool:
        """若当前故障为 expected_mode 且处于 armed，则一次性消费（撤防）并返回 True。"""
        with self._lock:
            row = self._conn.execute("SELECT mode, armed FROM fault_state WHERE id=1").fetchone()
            if row and row["mode"] == expected_mode and row["armed"] == 1:
                self._conn.execute(
                    "UPDATE fault_state SET armed=0, updated_real=? WHERE id=1",
                    (now_real_iso(),),
                )
                return True
        return False

    # ------------------------------------------------------------------ events
    def add_event(self, event: str, detail: str | None = None,
                  virtual_time: str | None = None, pid: int | None = None) -> int:
        with self._lock:
            cur = self._conn.execute(
                "INSERT INTO controller_events(event, pid, detail, virtual_time, real_time) "
                "VALUES (?,?,?,?,?)",
                (event, pid if pid is not None else os.getpid(), detail,
                 virtual_time, now_real_iso()),
            )
            return int(cur.lastrowid)

    def list_events(self, limit: int = 50) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM controller_events ORDER BY id DESC LIMIT ?", (limit,)
            ).fetchall()
        return [dict(r) for r in rows]

    # ------------------------------------------------------------------ reset
    def reset_runtime(self) -> None:
        """清空轮次/调用/计划状态，但保留 config 与 clock（重启式恢复用）。"""
        with self._lock:
            self._conn.execute("DELETE FROM api_calls")
            self._conn.execute("DELETE FROM rounds")
            self._conn.execute("UPDATE schedule_slots SET status='scheduled', attempts=0, "
                               "job_name_actual=NULL, last_error=NULL, last_result=NULL, "
                               "created_round_id=NULL, updated_real=? ", (now_real_iso(),))
            self._conn.execute(
                "UPDATE fault_state SET mode='off', armed=0, updated_real=?", (now_real_iso(),)
            )

    def tick(self) -> float:
        return time.time()
