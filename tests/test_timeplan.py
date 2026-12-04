"""秋季拨回双 01:30 的时区映射测试。"""

from datetime import date

import pytest

from app.timeplan import (
    build_plan,
    instants_for_local_time,
    parse_iso_utc,
    parse_local_hhmm,
    to_iso_utc,
)
from zoneinfo import ZoneInfo


def test_parse_local_time():
    assert parse_local_hhmm("01:30").hour == 1
    assert parse_local_hhmm("01:30").minute == 30
    with pytest.raises(ValueError):
        parse_local_hhmm("25:00")
    with pytest.raises(ValueError):
        parse_local_hhmm("abc")


def test_fallback_day_yields_two_distinct_utc_instants():
    tz = ZoneInfo("America/New_York")
    occ = instants_for_local_time(date(2026, 11, 1), parse_local_hhmm("01:30"), tz)
    assert len(occ) == 2
    utc0, fold0, abbr0, off0 = occ[0]
    utc1, fold1, abbr1, off1 = occ[1]

    # 第一次 01:30 仍在 EDT（UTC-4）=> 05:30Z，fold=0
    assert to_iso_utc(utc0) == "2026-11-01T05:30:00+00:00"
    assert (fold0, abbr0, off0) == (0, "EDT", -240)
    # 第二次 01:30 已是 EST（UTC-5）=> 06:30Z，fold=1
    assert to_iso_utc(utc1) == "2026-11-01T06:30:00+00:00"
    assert (fold1, abbr1, off1) == (1, "EST", -300)
    assert utc0 != utc1


def test_build_plan_november_first_has_two_slots_with_stable_names():
    plan = build_plan(dates=["2026-11-01"])
    assert len(plan) == 2
    assert [s.utc_compact for s in plan] == ["20261101T0530Z", "20261101T0630Z"]
    assert [s.slot_uid for s in plan] == [
        "0130-20261101T0530Z",
        "0130-20261101T0630Z",
    ]
    assert [s.job_name for s in plan] == [
        "inspect-ny-20261101t0530z",
        "inspect-ny-20261101t0630z",
    ]
    # Job 名符合 K8s 命名规则且互不相同
    assert len({s.job_name for s in plan}) == 2
    for s in plan:
        assert s.job_name[0].islower() and len(s.job_name) <= 63


def test_adjacent_days_use_correct_offsets():
    plan = build_plan(dates=["2026-10-31", "2026-11-02"])
    by_date = {s.local_date: s for s in plan}
    assert len(plan) == 2
    assert by_date["2026-10-31"].utc_scheduled == "2026-10-31T05:30:00+00:00"
    assert by_date["2026-10-31"].tz_abbr == "EDT"
    assert by_date["2026-10-31"].utc_offset_minutes == -240
    assert by_date["2026-11-02"].utc_scheduled == "2026-11-02T06:30:00+00:00"
    assert by_date["2026-11-02"].tz_abbr == "EST"
    assert by_date["2026-11-02"].utc_offset_minutes == -300


def test_multi_day_plan_sorted_and_contains_four_moments():
    plan = build_plan(dates=["2026-11-02", "2026-11-01", "2026-10-31"])
    utcs = [s.utc_scheduled for s in plan]
    assert utcs == sorted(utcs)
    assert len(plan) == 4
    nov1 = [s for s in plan if s.local_date == "2026-11-01"]
    assert [s.utc_scheduled for s in nov1] == [
        "2026-11-01T05:30:00+00:00",
        "2026-11-01T06:30:00+00:00",
    ]


def test_other_year_fallback_also_double():
    # 2025 年拨回日为 11 月 2 日
    plan = build_plan(dates=["2025-11-02"])
    assert len(plan) == 2
    assert [s.utc_scheduled for s in plan] == [
        "2025-11-02T05:30:00+00:00",
        "2025-11-02T06:30:00+00:00",
    ]


def test_parse_iso_accepts_z_and_naive_as_utc():
    assert parse_iso_utc("2026-11-01T05:30:00Z").tzinfo is not None
    assert parse_iso_utc("2026-11-01T05:30:00").isoformat() == "2026-11-01T05:30:00+00:00"
