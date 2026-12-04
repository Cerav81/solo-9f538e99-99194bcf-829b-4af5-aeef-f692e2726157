"""纽约本地每天 01:30 的计划时刻生成。

关键领域逻辑
------------
美国夏令时在 11 月第一个周日 02:00（EDT, UTC-4）拨回 01:00（EST, UTC-5）。
因此拨回当天本地挂钟 ``01:30`` 会出现两次：

* 第一次 01:30（仍在 EDT，UTC-4）=> 当天 05:30Z，``fold=0``；
* 第二次 01:30（已是 EST，UTC-5）=> 当天 06:30Z，``fold=1``。

本模块用标准库 ``zoneinfo``（PEP 495 fold）把每个本地 01:30 映射成
**不同的 UTC 瞬间**，并为每个瞬间生成稳定的 slot_uid / Job 名，
保证“每个时刻最多建一个 Job”可以靠唯一键与对账实现。
"""

from __future__ import annotations

from dataclasses import dataclass, asdict
from datetime import date, datetime, time, timezone
from typing import Iterable, Sequence
from zoneinfo import ZoneInfo

DEFAULT_TIMEZONE = "America/New_York"
DEFAULT_LOCAL_TIME = "01:30"


@dataclass(frozen=True)
class PlannedSlot:
    """一个“计划点”：纽约本地某一天的 01:30 所对应的一个 UTC 瞬间。"""

    slot_uid: str
    local_date: str          # 本地日历日，如 2026-11-01
    local_clock: str         # 本地挂钟时间，如 01:30
    utc_scheduled: str       # 该计划点的 UTC ISO8601
    utc_compact: str         # 20261101T0530Z（用于 Job 命名）
    tz_name: str             # America/New_York
    tz_abbr: str             # EDT / EST
    utc_offset_minutes: int  # -240 / -300
    fold: int                # PEP 495 fold：0=第一次，1=第二次
    occurrence_index: int    # 同一天内第几次 01:30（0 起）

    @property
    def job_name(self) -> str:
        """K8s Job 名：只含小写字母/数字/连字符，且同一 UTC 瞬间稳定唯一。"""
        return f"inspect-ny-{self.utc_compact.lower()}"

    @property
    def slot_label_value(self) -> str:
        return self.slot_uid

    def to_dict(self) -> dict:
        d = asdict(self)
        d["job_name"] = self.job_name
        return d


def parse_local_hhmm(value: str) -> time:
    """解析 ``HH:MM``（24 小时制）。"""
    try:
        hh_text, mm_text = value.strip().split(":", 1)
        hh, mm = int(hh_text), int(mm_text)
    except (ValueError, AttributeError) as exc:
        raise ValueError(f"本地时间格式应为 HH:MM，收到: {value!r}") from exc
    if not (0 <= hh <= 23 and 0 <= mm <= 59):
        raise ValueError(f"本地时间越界: {value!r}")
    return time(hour=hh, minute=mm)


def parse_iso_utc(value: str | datetime) -> datetime:
    """把 ISO8601（允许结尾 Z）解析为带时区的 UTC datetime；naive 视为 UTC。"""
    if isinstance(value, datetime):
        dt = value
    else:
        text = str(value).strip()
        if text.endswith(("Z", "z")):
            text = text[:-1] + "+00:00"
        dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def to_iso_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat()


def instants_for_local_time(
    day: date,
    local_t: time,
    tz: ZoneInfo,
) -> list[tuple[datetime, int, str, int]]:
    """返回某日本地 ``local_t`` 对应的全部真实 UTC 瞬间。

    普通日子返回 1 个；秋季拨回的重复小时返回 2 个（按 UTC 升序）。
    每个元素为 ``(utc_dt, fold, tz_abbr, utc_offset_minutes)``。
    """
    found: dict[datetime, tuple[int, str, int]] = {}
    for fold in (0, 1):
        local_dt = datetime.combine(day, local_t).replace(tzinfo=tz, fold=fold)
        utc_dt = local_dt.astimezone(timezone.utc)
        # 往返校验：UTC 转回该时区后，挂钟时分与 fold 必须一致，
        # 以此排除不存在的本地时间等边界情况（01:30 在春令跳变日不受影响）。
        back = utc_dt.astimezone(tz)
        same_wall = (
            back.year == day.year
            and back.month == day.month
            and back.day == day.day
            and back.hour == local_t.hour
            and back.minute == local_t.minute
        )
        if same_wall and back.fold == fold:
            offset = local_dt.utcoffset()
            offset_minutes = int(offset.total_seconds() // 60) if offset else 0
            abbr = local_dt.tzname() or tz.key
            # 同一 UTC 瞬间被两个 fold 命中时（无歧义的普通日子）只保留一个。
            found.setdefault(utc_dt, (fold, abbr, offset_minutes))
    return [
        (utc_dt, meta[0], meta[1], meta[2])
        for utc_dt, meta in sorted(found.items(), key=lambda kv: kv[0])
    ]


def normalize_dates(dates: Sequence[str | date]) -> list[date]:
    result: list[date] = []
    for item in dates:
        if isinstance(item, date) and not isinstance(item, datetime):
            result.append(item)
        else:
            result.append(date.fromisoformat(str(item)[:10]))
    return sorted(set(result))


def build_plan(
    timezone_name: str = DEFAULT_TIMEZONE,
    local_time_str: str = DEFAULT_LOCAL_TIME,
    dates: Iterable[str | date] = ("2026-11-01",),
) -> list[PlannedSlot]:
    """生成整份巡检计划：每个 (本地日期, 01:30 的一次出现) 一个 PlannedSlot。"""
    tz = ZoneInfo(timezone_name)
    local_t = parse_local_hhmm(local_time_str)
    slots: list[PlannedSlot] = []
    for day in normalize_dates(dates):
        occurrences = instants_for_local_time(day, local_t, tz)
        for index, (utc_dt, fold, abbr, offset_minutes) in enumerate(occurrences):
            compact = utc_dt.strftime("%Y%m%dT%H%M") + "Z"
            slots.append(
                PlannedSlot(
                    slot_uid=f"{local_time_str.replace(':', '')}-{compact}",
                    local_date=day.isoformat(),
                    local_clock=local_time_str,
                    utc_scheduled=to_iso_utc(utc_dt),
                    utc_compact=compact,
                    tz_name=timezone_name,
                    tz_abbr=abbr,
                    utc_offset_minutes=offset_minutes,
                    fold=fold,
                    occurrence_index=index,
                )
            )
    slots.sort(key=lambda s: (s.utc_scheduled, s.slot_uid))
    return slots


def describe_slot(slot: PlannedSlot) -> str:
    """人类可读的计划点描述，用于查询输出与报告。"""
    utc = parse_iso_utc(slot.utc_scheduled)
    return (
        f"{slot.local_date} {slot.local_clock} 纽约本地 "
        f"({slot.tz_abbr}, UTC{slot.utc_offset_minutes // 60:+d})"
        f" -> {utc.strftime('%Y-%m-%d %H:%M:%SZ')} UTC "
        f"[fold={slot.fold}] uid={slot.slot_uid}"
    )
