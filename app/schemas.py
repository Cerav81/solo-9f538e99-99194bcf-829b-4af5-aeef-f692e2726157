"""控制器 API 的 Pydantic 请求模型（同时决定 /docs 中的表单与示例）。"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field

from . import settings


class DrillConfigIn(BaseModel):
    """演练场景配置：停摆区间 + 补跑时限 + 计划日期。

    所有时间均为 UTC（ISO8601，可带 ``Z``）。默认值就是
    2026-11-01 纽约秋季拨回日的标准双 01:30 场景，可直接提交，
    也可在 /docs 中改成自己的停摆区间与补跑截止时刻。
    """

    timezone: str = Field(
        default=settings.DEFAULT_TIMEZONE,
        description="计划所用时区（IANA 名），默认 America/New_York",
        examples=["America/New_York"],
    )
    local_time: str = Field(
        default=settings.DEFAULT_LOCAL_TIME,
        pattern=r"^([01]\d|2[0-3]):[0-5]\d$",
        description="纽约当地每天的巡检时刻 HH:MM，默认 01:30",
        examples=["01:30"],
    )
    dates: list[str] = Field(
        default_factory=lambda: list(settings.DEFAULT_DATES),
        description=(
            "要生成计划的纽约本地日期（YYYY-MM-DD）。"
            "2026-11-01 为秋季拨回日，当天 01:30 会生成两个不同 UTC 瞬间。"
        ),
        examples=[["2026-11-01"]],
    )
    initial_clock: str = Field(
        default=settings.DEFAULT_INITIAL_CLOCK,
        description="演练开始时的虚拟时钟（UTC ISO8601）",
        examples=["2026-11-01T04:00:00Z"],
    )
    outage_start: str = Field(
        default=settings.DEFAULT_OUTAGE_START,
        description="停摆区间起点（UTC）：控制器不可用开始",
        examples=["2026-11-01T05:00:00Z"],
    )
    outage_end: str = Field(
        default=settings.DEFAULT_OUTAGE_END,
        description="停摆区间终点（UTC）：控制器恢复时刻，推进时钟到此处之后才可跑轮次",
        examples=["2026-11-01T07:30:00Z"],
    )
    catchup_deadline: str = Field(
        default=settings.DEFAULT_CATCHUP_DEADLINE,
        description="补跑时限/截止时刻（UTC）：虚拟时钟超过它仍未建成的计划点将跳过",
        examples=["2026-11-01T12:00:00Z"],
    )
    namespace: str = Field(
        default=settings.DEFAULT_NAMESPACE,
        min_length=1,
        max_length=63,
        description="模拟 K8s 命名空间",
        examples=["inspection"],
    )


class ClockAdvanceIn(BaseModel):
    """推进虚拟时钟：二选一。"""

    minutes: float | None = Field(default=None, ge=0, le=100000, description="向前推进的分钟数")
    seconds: float | None = Field(default=None, ge=0, le=10000000, description="向前推进的秒数")
    to: str | None = Field(default=None, description="直接设置到该 UTC 时刻（ISO8601）")


class RoundIn(BaseModel):
    """执行一个恢复轮次。"""

    quota: int = Field(
        ..., ge=1, le=200,
        description="本轮 API Server 调用额度；查询和创建各扣 1，用尽即停，下轮再设新额度",
        examples=[2],
    )
    note: str | None = Field(default=None, description="本轮备注（可选）", examples=["恢复后第一轮，额度2"])


class FaultIn(BaseModel):
    """故障注入控制（一次性，作用于下一次创建）。"""

    mode: Literal[
        "off",
        "disconnect_before_write",
        "drop_response_after_commit",
    ] = Field(
        ...,
        description=(
            "off=关闭；disconnect_before_write=创建请求未落库即断开；"
            "drop_response_after_commit=建成后丢失回执"
        ),
    )
    one_shot: bool = Field(default=True, description="是否一次性触发（默认是）")


class CleanupBatchIn(BaseModel):
    """巡检 Job 批量清理请求：按本次演练的计划点 ID（slot_uid）选 Job。"""

    slot_uids: list[str] = Field(
        ...,
        min_length=1,
        description=(
            "本批要清理的计划点 ID（GET /api/slots 中的 slot_uid）。"
            "只清理模拟 API Server 上归属相符且已完成的 Job。"
        ),
        examples=[["0130-20261101T0530Z", "0130-20261101T0630Z"]],
    )
    simulate_archive_failure_for: list[str] | None = Field(
        default=None,
        description=(
            "可选：指定本批中哪些 slot_uid 模拟“存档失败”（控制器写 SQLite 前失败）。"
            "这些 Job 必须保留、不发 DELETE；同批其余项可正常先删。"
        ),
        examples=[["0130-20261101T0530Z"]],
    )
    note: str | None = Field(
        default=None,
        description="本批备注（可选）",
        examples=["演练结束，批量清理巡检 Job"],
    )
