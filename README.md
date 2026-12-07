# 科技馆共享彩灯 / 讲解触发模拟后端

Python + SQLite + 纯标准库 HTTP 后端，用**数据模拟**多块小展台共用彩灯的灯序与人工接管，**不连接任何设备**。所有时间为整数毫秒；服务器使用虚拟时钟（`POST /clock` 推进），便于确定性演示与测试。

## 运行

```bash
python3 server.py --port 8000 --db museum.db   # 启动后端
python3 demo.py                                # 运行完整示例（自检 60 项）
```

## 模型与需求对应

| 需求 | 实现 |
|---|---|
| 展台登记可见区域与场景序列 | `booths` / `booth_zones` / `scenes` / `scene_actions`（创建场景时校验灯所在区域已登记） |
| 序列以整数毫秒计，多路灯各自时刻改变到指定亮级 | `scene_actions(at_ms, level)`；触发时按 `at_ms` 展开为已发动作 |
| 共享区域的灯叠加，达到馆方阈值才算亮 | 区域亮 = 各灯保守包络最大亮级之和 `>= zones.threshold` |
| 任意连续时间窗内亮时长不超过配置值，窗口跨场景一并计算 | `max_lit_in_windows` 在亮段边界及其 `-W` 平移处求精确最大值；历史亮段与计划亮段合并检查 |
| 本地触发可先检查等待多久可开场 | `POST /scenes/{id}/trigger {"dry_run": true}` → `earliest_start_ms` / `wait_ms`（候选对齐点 + 二分精化，返回值必经完整窗口检查） |
| 已发动作含实际生效时刻闭区间 | `issued_actions.lo_ms / hi_ms` |
| 回执携带真实生效毫秒；网络收到回执的时刻不用于亮度计算 | `confirmed_ms` 参与全部亮度计算；`received_at_ms` 仅存档 |
| 未回执时保守考虑区间中每一个可能生效时刻 | 保守包络：动作 k 在 `[lo_k, hi_{k+1})` 内都可能是当前生效动作，每时刻取所有可能亮级最大值 |
| 同一路动作按发送次序生效 | 每路灯 `sent_seq` 严格递增；包络前对区间做单调钳制（前缀 max、后缀 min） |
| 超过预计区间仍无回执 → 待核，禁止新点亮，直到现场确认 | 惰性检测 `pending 且 hi_ms < now` → 409 `pending_verification`；`POST /zones/{id}/site-confirm` 现场确认解除 |
| 接管只能从实际亮级和近窗历史接起，不能从旧计划虚构灯已灭 | 系统状态只由已发动作+回执推导；接管开始时取消 `lo_ms > now` 的旧计划动作；未确认灭灯（`lo_ms <= now` 的降级 pending）阻塞新点亮 → 409 `unconfirmed_off` |
| 接管期间普通触发不得悄悄推进已冻结场景 | 接管中所有普通触发 409 `takeover_active`，不改变任何状态 |
| 结束后从尚未播放的首段重新预演，不能重演已确认段 | `mode=resume` 从首个未确认段重定基；`mode=start` 遇已确认段 → 409 `partial_replay_forbidden`；全部确认 → 409 `already_completed` |
| 窗口已超的实际反馈仍可记录并单独标记 | 回执照常记录；若存在包含其真实生效时刻且已完全过去的越限窗口 → `flagged=1`（持久可查） |
| 没有足够安全时间前禁止新点亮 | 越限历史进入窗口检查，`earliest_start` 自动给出消解所需等待 |
| 后续分区可独立前进 | 一切约束按区域独立计算，互不影响 |

## 主要 API

| 方法/路径 | 说明 |
|---|---|
| `POST /zones` `{name, threshold, window_ms, max_lit_ms}` | 登记观众可见区域与馆方约束 |
| `POST /lights` `{name, zone, ack_slack_ms}` | 登记灯（`ack_slack_ms` = 生效闭区间宽度） |
| `POST /booths` `{name, zones:[...]}` | 展台登记可见区域 |
| `POST /scenes` `{booth, name, duration_ms, actions:[{light, at_ms, level}]}` | 登记场景序列 |
| `POST /scenes/{id}/trigger` `{dry_run?, mode?}` | 本地触发；`dry_run` 预检等待时长；`mode=resume` 从未播放首段重新预演 |
| `POST /receipts` `{action_id, effective_ms}` | 控制员回执（携带真实生效毫秒） |
| `POST /takeover/start` `/takeover/action` `{light, level}` `/takeover/end` | 人工接管 |
| `POST /zones/{id}/site-confirm` `{effective_ms}` | 现场确认，解除待核 |
| `GET /zones/{id}/status` `/zones/{id}/timeline?from_ms&to_ms` | 区域状态 / 亮灯时间线（保守与确认两套） |
| `GET /scenes/{id}` `GET /actions` | 场景分段状态 / 已发动作（含区间、回执、标记） |
| `GET/POST /clock` `{advance_ms?}` | 虚拟时钟 |

## 示例（demo.py）

- **阶段0**：L1、L2 各 60 亮级，单灯不达阈值不亮，同时在亮叠加到 120 才算亮。
- **阶段1**：SA1（L1 亮 3500ms）与 SB1（L2 亮 3500ms）单独都不越限（≤4000ms）；合放将超限，预检给出需等待 6700ms。
- **阶段2**：接管冻结 SA2 并取消未生效旧计划；普通触发被拒；灭灯回执未确认前新点亮等待；结束后从首段未播放处 resume，已确认段不能重演。
- **阶段3**：SB4 灭灯回执超区间未到 → 区域 B 待核禁点亮；区域 A 照常独立前进；现场确认后区域 B 恢复。
- **阶段4**：迟到的灭灯回执显示实际亮了 4610ms > 4000ms，仍记录并单独标记；新点亮被禁止直到窗口消解出足够安全时间（等待 5900ms）。
