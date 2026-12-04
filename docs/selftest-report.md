# CronJob 补跑演练 · 自测报告

- 生成时间：2026-12-04 19:43:25 UTC
- 运行模式：`spawn-local`
- 控制器地址：`http://127.0.0.1:60193`
- Python：`3.11.2`
- 结果：**86/86 通过**

| 结果 | 检查项 | 详情 |
|---|---|---|
| ✅ PASS | /docs Swagger UI 可访问 | status=200 |
| ✅ PASS | /openapi.json 包含全部演练端点 | missing=[] |
| ✅ PASS | 生成 2 个计划点 | n=2 |
| ✅ PASS | 第一次 01:30 = 05:30Z / EDT / UTC-4 / fold0 | {"utc_scheduled": "2026-11-01T05:30:00+00:00", "tz_abbr": "EDT", "utc_offset_minutes": -240, "fold": 0} |
| ✅ PASS | 第二次 01:30 = 06:30Z / EST / UTC-5 / fold1 | {"utc_scheduled": "2026-11-01T06:30:00+00:00", "tz_abbr": "EST", "utc_offset_minutes": -300, "fold": 1} |
| ✅ PASS | 两个时刻 Job 名不同且稳定 |  |
| ✅ PASS | 时钟推进并跨过 outage_end | clock=2026-11-01T07:30:00+00:00 |
| ✅ PASS | R1 额度2 用尽后 quota_exhausted | status=quota_exhausted used=2 |
| ✅ PASS | R1 调用依次为 query+create 且都计费 |  |
| ✅ PASS | R1 后第一个时刻已建成、第二个仍 scheduled | created / scheduled |
| ✅ PASS | R2 完成且用满 2 次调用 |  |
| ✅ PASS | R2 后两个时刻均 created |  |
| ✅ PASS | 模拟 API 中恰好 2 个 Job（每时刻一个） | jobs=['inspect-ny-20261101t0530z', 'inspect-ny-20261101t0630z'] |
| ✅ PASS | 两个 Job 的 slot-uid 分别对应两个 UTC 时刻 | uids={'0130-20261101T0630Z', '0130-20261101T0530Z'} |
| ✅ PASS | 再次轮次 0 调用且不重复建 Job |  |
| ✅ PASS | 轮次台账保留 3 轮 | rounds=3 |
| ✅ PASS | 过期清扫不消耗 API 额度 | used=0 |
| ✅ PASS | 两个计划点均 skipped_expired | statuses=['skipped_expired', 'skipped_expired'] |
| ✅ PASS | 过期场景 API 中没有任何 Job |  |
| ✅ PASS | 到达恢复时刻 |  |
| ✅ PASS | 05:30 第一次 01:30 已过期跳过 | 0130-20261101T0530Z=skipped_expired |
| ✅ PASS | 06:30 第二次 01:30 尚未到点，保持 scheduled | 0130-20261101T0630Z=scheduled |
| ✅ PASS | 本轮 0 次 API 调用 |  |
| ✅ PASS | 推进后第二个时刻到点但已过截止，同样跳过 | skipped_expired used=0 |
| ✅ PASS | 全程未创建 Job |  |
| ✅ PASS | 故障已武装 |  |
| ✅ PASS | 记录到一次‘未落库断开’创建调用且不计发出请求 | results=['ok_empty', 'error_disconnect_before_persist', 'ok_empty', 'ok'] |
| ✅ PASS | 第一个时刻标记 failed，第二个时刻正常 created | failed / created |
| ✅ PASS | 断开未落库：API 中只有第二个 Job（共1个） | jobs=['inspect-ny-20261101t0630z'] |
| ✅ PASS | API 请求日志中只有 1 次 POST（断开的创建未到达 API） | posts=[('/apis/batch/v1/namespaces/inspection/jobs', 201)] |
| ✅ PASS | 重启后控制器健康且能连模拟 API | pid=507 api={'reachable': True, 'status': 'ok', 'service': 'simulated-k8s-api', 'jobs': 1} |
| ✅ PASS | 重启后 failed 状态与历史轮次从 SQLite 恢复 |  |
| ✅ PASS | 生命周期事件包含启动/重启记录 | events=['controller_startup', 'fault_set', 'clock_advance', 'config_reset', 'clock_advance', 'clock_advance', 'config_reset', 'clock_advance'] |
| ✅ PASS | 补跑轮先查询(ok_empty)再创建(ok) | kinds=[('query', 'ok_empty'), ('create', 'ok')] |
| ✅ PASS | 第一个时刻补跑建成，Job 名与计划一致 |  |
| ✅ PASS | 最终 API 恰好 2 个 Job（断开重试没有产生重复） | jobs=['inspect-ny-20261101t0530z', 'inspect-ny-20261101t0630z'] |
| ✅ PASS | 补跑后再跑 0 调用、Job 仍为 2 个 |  |
| ✅ PASS | 记录到丢回执调用且 HTTP 201（服务端已建成） | results=[('ok_empty', 200), ('error_receipt_lost_after_commit', 201), ('ok_empty', 200), ('ok', 201)] |
| ✅ PASS | 第一个时刻 uncertain、第二个 created | uncertain / created |
| ✅ PASS | 丢回执时 API 侧已有 2 个 Job（第一个确已落库） | jobs=['inspect-ny-20261101t0530z', 'inspect-ny-20261101t0630z'] |
| ✅ PASS | API 请求日志有 2 次 POST（两个创建都真实到达） | posts=2 |
| ✅ PASS | 重启后控制器健康 |  |
| ✅ PASS | 对账轮只发 1 次查询且命中已建 Job | calls=[('query', 'ok_found')] |
| ✅ PASS | uncertain 计划点经查询对账变为 created |  |
| ✅ PASS | 对账后 API 仍只有 2 个 Job（没有重复 POST） | jobs=['inspect-ny-20261101t0530z', 'inspect-ny-20261101t0630z'] |
| ✅ PASS | 第一个时刻全程只有 1 次创建调用（丢回执那次） | creates=[(10, 'error_receipt_lost_after_commit')] |
| ✅ PASS | 多日计划共 4 个 UTC 时刻（拨回日仍为两个） | utcs=['2026-10-31T05:30:00+00:00', '2026-11-01T05:30:00+00:00', '2026-11-01T06:30:00+00:00', '2026-11-02T06:30:00+00:00'] |
| ✅ PASS | 4 个计划点全部 created | statuses=['created', 'created', 'created', 'created'] |
| ✅ PASS | API 中恰好 4 个 Job | jobs=['inspect-ny-20261031t0530z', 'inspect-ny-20261101t0530z', 'inspect-ny-20261101t0630z', 'inspect-ny-20261102t0630z'] |
| ✅ PASS | Job 名覆盖相邻日与拨回双时刻 | names=['inspect-ny-20261031t0530z', 'inspect-ny-20261101t0530z', 'inspect-ny-20261101t0630z', 'inspect-ny-20261102t0630z'] |
| ✅ PASS | 额度 3 导致至少 3 轮才跑完 | rounds=[(15, 2, 'completed'), (14, 3, 'quota_exhausted'), (13, 3, 'quota_exhausted'), (12, 3, 'quota_exhausted')] |
| ✅ PASS | 每轮调用数均不超过额度 3 |  |
| ✅ PASS | 清理前置：模拟 API 恰有 2 个已完成 Job | jobs=['inspect-ny-20261101t0530z', 'inspect-ny-20261101t0630z'] |
| ✅ PASS | 批次状态 completed 且逐项 deleted | batch=1 requested=2 deleted=2 already_deleted=0 archive_failed_kept=0 not_found_kept=0 not_terminal_kept=0 ownership_mismatch_kept=0 api_error_kept=0 unknown_slot_kept=0 status=completed |
| ✅ PASS | 清理后模拟 API 上 Job 已清空 |  |
| ✅ PASS | 两个计划点均有存档且含实际 Job 名/完成时间/终态 | phases=[('0130-20261101T0530Z', 'Succeeded', '2026-12-04T19:43:31.977235+00:00'), ('0130-20261101T0630Z', 'Succeeded', '2026-12-04T19:43:31.993219+00:00')] |
| ✅ PASS | 存档保留完整 Job 对象（含 metadata/spec/status） |  |
| ✅ PASS | 计划点状态变为 archived 且内嵌 archive 摘要 |  |
| ✅ PASS | 模拟 API 收到 2 次 DELETE 且均 200 | deletes=[('/apis/batch/v1/namespaces/inspection/jobs/inspect-ny-20261101t0530z', 200), ('/apis/batch/v1/namespaces/inspection/jobs/inspect-ny-20261101t0630z', 200)] |
| ✅ PASS | 清理后补跑轮次 0 调用、不重建 Job |  |
| ✅ PASS | 重启重提：两项均 already_deleted_archived 且不再发 DELETE | outcomes=[('0130-20261101T0530Z', 'already_deleted_archived'), ('0130-20261101T0630Z', 'already_deleted_archived')] |
| ✅ PASS | 重提没有新增 DELETE 请求 |  |
| ✅ PASS | 重启后计划点查询仍能看到已存结果 |  |
| ✅ PASS | 清理批次历史保留 2 批（重启不丢） | n=2 |
| ✅ PASS | 故障项 outcome=archive_failed_job_kept、未存档未删 | 模拟存档失败：控制器 SQLite 写入存档前出错，按预案保留 API 上的 Job，未发 DELETE |
| ✅ PASS | 同批另一项正常先删 |  |
| ✅ PASS | 模拟 API 上仅保留故障项 Job | jobs=['inspect-ny-20261101t0530z'] |
| ✅ PASS | 故障项没有发出 DELETE |  |
| ✅ PASS | 控制器库没有故障项的存档 |  |
| ✅ PASS | 续清：故障项现已存档并删除 |  |
| ✅ PASS | 续清：已删项幂等返回 |  |
| ✅ PASS | 最终模拟 API Job 清空 |  |
| ✅ PASS | 故障项存档终态与完成时间齐全 |  |
| ✅ PASS | 同批先删项全程只收到 1 次 DELETE |  |
| ✅ PASS | u1 已 archived 且 API 上对应 Job 已删 |  |
| ✅ PASS | 交错期间所有 HTTP 请求无失败 | [] |
| ✅ PASS | 两个计划点最终均 archived，未回退成 created/scheduled | statuses=[('0130-20261101T0530Z', 'archived'), ('0130-20261101T0630Z', 'archived')] |
| ✅ PASS | 模拟 API 最终没有 Job（存档点没有被重建） | jobs=[] |
| ✅ PASS | 全程 POST 创建仅来自前置补跑（无重建） | posts=2 |
| ✅ PASS | 两个存档都在且删除状态为 deleted |  |
| ✅ PASS | 丢回执后 API 上两个 Job 都真实存在 |  |
| ✅ PASS | 两项均按实际对象存档并删除 |  |
| ✅ PASS | 存档来源为 live_api_object，实际 Job 名/终态正确 | source=live_api_object |
| ✅ PASS | 未知 slot_uid 被 422 拒绝 | {"detail":"以下 slot_uid 不属于当前演练计划: ['not-a-real-uid']；可先 GET /api/slots 查看可选计划点"} |
| ✅ PASS | 空清理清单被 422 拒绝 |  |
| ✅ PASS | 重新配置后旧存档已随场景重置清空 |  |
