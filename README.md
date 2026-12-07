# 科技馆共享彩灯 / 讲解触发模拟后端

Python + SQLite + 纯标准库 HTTP 后端，用**数据模拟**多块小展台共用彩灯的灯序与人工接管，**不连接任何设备**。所有时间为整数毫秒；服务器使用虚拟时钟（`POST /clock` 推进），便于确定性演示与测试。

## 运行

```bash
python3 server.py --port 8000 --db museum.db   # 启动后端
python3 demo.py                                # 灯控完整示例（自检 60 项）
python3 demo_booking.py                        # 停演改签完整示例（自检 113 项，含重启持久化）
python3 demo_prepay.py                         # 预付款结算完整示例（自检 106 项，含部分退汇/并发/重启）
# 研学器材借还（独立子系统，各自独立进程/数据库）：
python3 center.py --port 8100 --db center.db   # 中心
python3 counter.py --port 8201 --db counter_a.db --counter A --center http://127.0.0.1:8100
python3 demo_lending.py                        # 借还完整示例（自检 93 项，含断网/重启/乱序回传）
bash run_example.sh                            # 三进程端到端可复跑例子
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

---

# 停演改签（演示场次 / 团单 / 签到）

馆务为已有灯光场景登记多个**演示场次**；学校按**团单**整团占座、逐站签到；场次停演后受影响团单进入**改签**，系统按联合可行性发放资格并保护兑现安排。**参观登记不触发任何灯控。** 时间仍为整数毫秒，虚拟时钟只向前（回拨返回 409 `clock_backward`）。

## 数据模型

| 表 | 含义 |
|---|---|
| `show_sessions` | 挂在 `scenes` 下的演示场次：独立编号 `code`、起止毫秒（左闭右开）、人数上限、`scheduled/cancelled` |
| `group_orders` | 团单：人数、最晚结束时刻、首次登记时刻（排队次序）、`rebooking/eligible`、建议补场 |
| `order_stations` | 团单依次参观的站；站与原场景绑定，改签只能在原场景内换场次 |
| `tickets` | 每站一张票（整团同场次占座）：`held/checked_in/revoked/expired`，`generation` 区分原票与改签票 |
| `checkins` | 签到事实与回执编号；停演、改签均不删除，重试取回同一张回执 |

## 关键规则与实现对应

| 需求 | 实现 |
|---|---|
| 一场景多场次，独立编号/起止毫秒/人数上限 | `POST /sessions`（`code` 缺省自动生成，重复返回 `session_code_taken`） |
| 团单：人数、依次场次、最晚结束；所选场未停演、开场不早于当前、站间顺序、末站不超最晚时刻 | `POST /orders` 逐站校验 `session_cancelled/session_started/bad_sequence/deadline_exceeded` |
| 每站整团同场占座，全程都有座才办票 | 先全链容量校验，任一站不足整单 409 `capacity_exceeded`，不产生半票 |
| 左闭右开时段内顺序签到，重试取回原回执 | `POST /orders/{id}/checkin`：`[start_ms,end_ms)`；同站重复签到幂等返回同一 `receipt_no` |
| 下一站结束仍未签到，余下原票失效 | 惰性物化 `_materialize_expirations`（时钟前进/查询/签到时），票置 `expired` |
| 查询区分可签到/已签到/失效 | `GET /orders/{id}` 的 `tickets.open/checked_in/void` 与每站 `state`、回执 |
| 只能停演开场晚于当前毫秒的场次，且必须生效 | `POST /sessions/{code}/cancel`，已开场 409 `session_started`；无补场也置 `cancelled` |
| 撤销受影响团未签票并纳入改签；他团有效票与全部签到事实保留 | 仅撤销该场次上 `held` 票；`checked_in` 与其他团不动 |
| 改签只在原场景内换未停演场次，接在已签/有效站之后，不早于当前，不超原定最晚时刻 | `confirm_rebooking` 逐站校验 `wrong_scene/bad_sequence/deadline_exceeded` |
| 资格排队：变动前有资格者优先，其余按首次登记先后；能同时为大家排满才给资格 | `_recompute_eligibility` 两层 + `_joint_schedule` 回溯排程 |
| 取得资格=有行程可选；确认时其他有资格团仍能同时排满才出票 | 确认前 `_joint_pass` 联合校验，失败 409 `blocks_other_rebooking` 并保留原状态 |
| 新团单不得占掉兑现资格所需的最后一套安排 | `POST /orders` 用含本团试探占座的负载做联合校验，失败 409 `blocks_rebooking_guarantee` |
| 停演/确认/时钟相遇等价于某个完整办理顺序；重启后可继续使用 | 全局 `RLock` + SQLite 原子化每个请求；状态全部持久化，启动时重算资格 |

联合排程 `_joint_schedule` 按团单顺序做深度优先回溯：每个团枚举其所有满足顺序/时刻/容量的完整补场链，前团试探占座计入后团约束；只有所有团同时排满才返回方案，并据此写入每团 `suggested_session_ids`。

## 停演改签 API

| 方法/路径 | 说明 |
|---|---|
| `POST /sessions` `{scene,code?,start_ms,end_ms,capacity}` | 为场景登记演示场次；登记后自动重算改签资格 |
| `GET /sessions?scene_id=&include_cancelled=` | 列场次（含当前占座 `seats_taken`） |
| `POST /sessions/{code}/cancel` `{reason?}` | 停演未开场场次，撤销受影响团未签票并重算资格 |
| `POST /orders` `{name?,headcount,latest_end_ms,sessions:[code...]}` | 登记团单办票（`sessions` 可用编号或 id） |
| `GET /orders` / `GET /orders/{id}` | 团单列表 / 详情（票分类、每站状态与回执、资格与建议补场） |
| `POST /orders/{id}/checkin` `{station_seq?}` | 为下一站签到；重试幂等取回原回执 |
| `POST /orders/{id}/rebook` `{sessions:[code...]}` | 有资格老师确认余下各站具体补场编号 |

## 示例（demo_booking.py，自检 113 项）

- **阶段1-2**：办票全链校验；左闭右开签到、顺序签到、重试同回执；下一站结束未签到则余票失效，查询区分 `open/checked_in/void`。
- **阶段3-4**：停演约束与票撤销、他团及签到事实保留；资格按“变动前优先 + 首次登记次序”排队，联合排满才给资格。
- **阶段5（核心）**：老师所选行程**单独完全有座**，却会占掉另一团**唯一**可行补场 → 409 `blocks_other_rebooking` 且原状态不变；换成系统联合排程给的选法即可确认，之后按同一团单签到。
- **阶段6**：新团单若会占掉兑现资格所需的最后一套安排 → 409 `blocks_rebooking_guarantee`；资格兑现后保护解除。
- **阶段7**：关闭并重启同一数据库后，团单、改签资格、建议补场与历史回执全部继续可用。

### 手工复跑（curl 风格）

```bash
python3 server.py --port 8000 --db museum.db
# 1) 登记场景（沿用灯控接口）与两个场次
curl -s localhost:8000/sessions -d '{"scene":1,"code":"A1","start_ms":100,"end_ms":200,"capacity":10"}'
# 2) 团单办票（两站、最晚结束 1000）
curl -s localhost:8000/orders -d '{"headcount":8,"latest_end_ms":1000,"sessions":["A1","A2"]}'
# 3) 时钟进入签到时段后签到，重复调用取回同一回执
curl -s -X POST localhost:8000/clock -d '{"set_ms":150}'
curl -s localhost:8000/orders/1/checkin
curl -s localhost:8000/orders/1/checkin
# 4) 停演未开场的第二站，团单进入待改签
curl -s -X POST localhost:8000/sessions/A2/cancel
curl -s localhost:8000/orders/1      # 查看 rebooking/eligible/suggested_session_ids
# 5) 老师按建议或自选补场确认（联合校验不通过会 409 且保留原状态）
curl -s localhost:8000/orders/1/rebook -d '{"sessions":["A3"]}'
```

---

# 研学预付款结算（学校账户 / 模拟银行来款 / 退汇 / 核销 / 资金保障）

学校先交研学预付款，几个团分次到馆。柜台按学校开**预付款账户**，把已有团单在**首次签到前**纳入账户并固定每个原站序的费用（整数分，允许 0 分）；只录入**模拟银行事实**（来款、退汇通知），不做任何真实支付。纳入账户的团须持有效票**且**该站费用获足额付款保障才能签到，签到回执与费用核销一起生效；未纳入的团单照常办理。

## 资金恒等式（每笔来款）

```
实收净额 = 来款金额 − 累计退汇
净支用   = 已入账支用(核销+补款) − 已冲回
待用余额 = 实收净额 − 净支用          # 其中含“已保留给未来站”的标注金额
```

每轮办理（来款/退汇/纳入/签到/时钟前进）后对账户做一次完整重算，资金保障只是待用余额上的标注、每轮可挪动，因此上述恒等式始终成立。

## 数据模型

| 表 | 含义 |
|---|---|
| `prepay_accounts` / `prepay_enrollments` | 学校账户；团单纳入关系与纳入先后 `seq_no`（保障排队依据） |
| `prepay_station_fees` | 纳入时固定的每原站序费用（允许 0 分，之后不改） |
| `bank_inflows` | 模拟银行来款：流水编号、正整数金额、`general` 通用 / `directed` 限定单一团 |
| `bank_refunds` | 退汇通知：独立流水编号，引用某笔来款，累计不超过该笔实收 |
| `bank_journal` | 流水幂等账：同流水+同内容重放取回原结果，已用编号换内容 → 409 |
| `fee_settlements` | 一站一次核销，与签到回执同生死；凭原站序重试取回原核销单 |
| `fund_uses` | 每笔来款对每站的实付份额（核销/补款），带全局支用序号 `use_no` |
| `fee_supplements` / `fee_reversals` | 自动补款；退汇冲回（历史回执与原核销单不改，记为未补款） |
| `fund_reservations` | 资金保障标注（每轮重算，足额才保留；最晚结束时刻后释放） |

## 关键规则与实现对应

| 需求 | 实现 |
|---|---|
| 柜台按学校开账户；团单首次签到前纳入，固定每原站序费用，允许零分 | `POST /prepay-accounts`、`POST /prepay-accounts/{id}/enrollments`；已签到/已纳入 → 409 |
| 来款可全账户通用，也可限定给一个团；登记流水编号、正整数金额与适用范围 | `bank_inflows.scope`；`directed` 必须指向本账户内团单，否则 404 |
| 退汇有独立流水、引用某笔来款、正整数、累计不超过实收；合法退汇即使造成欠款也入账 | `POST /prepay-accounts/{id}/refunds`，超限 409 `refund_exceeds_inflow` |
| 相同流水+内容重放取回原结果，已用编号不能改写 | `bank_journal` 指纹：命中返回原结果（`idempotent_replay=true`），指纹不符 409 `flow_no_reused` |
| 签到按原合同校验票与时段；纳入团还须足额核销，回执与核销一起生效 | `checkin` 内先票/时段校验，再 `fee_settlements`+`fund_uses` 同事务写入，失败整体回滚 409 `payment_not_guaranteed` |
| 一站只核销一次，凭原站序重试取回原回执与原核销单 | `fee_settlements UNIQUE(order_id,station_seq)`；重试响应附 `fee_settlement` |
| 核销优先定向款、再通用款，同类按来款首次入账顺序 | `_applicable_inflows` 排序 `directed 优先, id 升序`；核销单 `shares` 可查各笔实付份额 |
| 改签仍用原站序和费用 | 费用按 `order_stations.seq` 固定，与票的 `generation` 无关 |
| 最晚结束时刻前未签到站（含等待补场）可保留保障；到达后释放 | `_reconcile_account` 对 `now >= latest_end_ms` 的团跳过保留并清空其标注 |
| 部分退汇先扣未实际核销/补款的份额（含保留款），不足再从最近支用冲回，可只冲一部分 | `register_refund` 两段式：先 `unused_balance`，再按 `use_no DESC` 冲 `fund_uses` |
| 冲回记为对应已签到站的未补款；历史回执与原核销单不改；补款被冲回同一分站费只欠一次 | `fee_reversals` 只追加；应补款 = `fee − 净支用`（按站单一口径，天然不重复） |
| 每轮先用未支用款按原签到先后补欠款（同站先定向后通用，可部分补），再按纳入先后+站序足额保留剩余站费，排不开继续下一站 | `_reconcile_account` 阶段1补欠款、阶段2重排保障；每轮先清 `fund_reservations` 再重建 |
| 查询可见每站保障状态、历史核销/补款/冲回、各笔来款未使用余额及其中已保留金额 | `GET /prepay-accounts/{id}/detail` 与 `GET /orders/{id}` 的 `prepay` 块 |
| 付款保障变化不撤销票、签到或改签资格 | 退汇/重算只动资金表；票与 `checkins` 永不被资金逻辑修改 |
| 并发等价于某个完整办理顺序、失败不留半笔、重启可继续 | 全局 `RLock` 串行化 + 异常 `rollback`；保障为派生状态，启动时按银行事实与历史核销重算 |

## 预付款 API

| 方法/路径 | 说明 |
|---|---|
| `POST /prepay-accounts` `{school}` | 柜台开账户 |
| `GET /prepay-accounts` / `GET /prepay-accounts/{id}/detail` | 账户列表 / 完整核对（实收、待用、已核销、应补款、每笔来款余额与保留、逐站保障与历史） |
| `POST /prepay-accounts/{id}/enrollments` `{order, fees:[分...] 或 {站序:分}}` | 首次签到前纳入团单并固定每原站序费用 |
| `POST /prepay-accounts/{id}/inflows` `{flow_no, amount_cents, scope?, order?}` | 登记模拟银行来款（`scope` 默认 `general`） |
| `POST /prepay-accounts/{id}/refunds` `{flow_no, ref_flow_no, amount_cents}` | 登记模拟银行退汇通知（自动冲回/重算保障） |
| `POST /orders/{id}/checkin` | 纳入团签到时回执与核销同事务生效，响应附 `fee_settlement` |

## 演练主线（demo_prepay.py，自检 106 项）

1. 开账户、两团纳入并固定费用；来款 3×100 后按纳入先后/站序保留 3 个站，第 4 站排不开无保障。
2. 老团第 1 站签到核销（IN-1 付 100，核销单可查份额、重试取回原单）；**部分退汇 IN-1 的 60**→ 冲回核销、产生欠款 → 自动用 IN-2 补款，**新团第 1 站保障被挪动消失**。
3. 新来款 IN-4 恢复新团第 1 站保障；两团继续签到。
4. **全额退回用于补款的来款 IN-2**：从最近支用开始先冲老团 2 站核销、再冲老团 1 站补款；同一分站费只欠一次，历史回执与原核销单不改，欠款逐站可核对。
5. 再来款先补欠款；时钟到最晚结束时刻后未签到站保障释放、款仍留在账户内。
6. 定向款优先、零分站核销、无保障拒签（票不撤销）、并发账目恒等、同流水并发重放只登记一次、重启后账目/回执/保障/补款历史继续可用。

### 手工复跑（curl 风格）

```bash
python3 server.py --port 8000 --db museum.db
# 1) 开账户、纳入团单 1（两站各 100 分）
curl -s localhost:8000/prepay-accounts -d '{"school":"示例小学"}'
curl -s localhost:8000/prepay-accounts/1/enrollments -d '{"order":1,"fees":[100,100]}'
# 2) 登记两笔通用模拟来款
curl -s localhost:8000/prepay-accounts/1/inflows -d '{"flow_no":"IN-1","amount_cents":100}'
curl -s localhost:8000/prepay-accounts/1/inflows -d '{"flow_no":"IN-2","amount_cents":100}'
# 3) 柜台核对：实收/待用/已核销/应补款、逐站保障
curl -s localhost:8000/prepay-accounts/1/detail
# 4) 进入签到时段后签到（回执与核销一起生效）
curl -s -X POST localhost:8000/clock -d '{"set_ms":1000}'
curl -s localhost:8000/orders/1/checkin
# 5) 部分退汇 IN-1 的 60 分：自动冲回、补欠款、重排保障
curl -s localhost:8000/prepay-accounts/1/refunds \
  -d '{"flow_no":"RF-1","ref_flow_no":"IN-1","amount_cents":60}'
# 6) 同流水同内容重放取回原结果；再查核对口径
curl -s localhost:8000/prepay-accounts/1/refunds \
  -d '{"flow_no":"RF-1","ref_flow_no":"IN-1","amount_cents":60}'
curl -s localhost:8000/prepay-accounts/1/detail
```

---

# 研学器材借还（中心 / 独立模拟柜台 / 断网借还 / 乱序回传核对）

器材常在一处借出、另一处归还。地下展区柜台断网时也要能收回器材、验收完好后当场借给下一团。本子系统与上面的团单/票/付款账**完全独立**，只引用既有签到回执编号（`/orders/{id}/checkin` 返回的 `receipt_no` 可直接用作 `checkin_receipt_no`），不修改任何原有表。纯数据模拟，不连接设备。

## 文件与进程

| 文件 | 角色 |
|---|---|
| `center.py` | 中心服务：登记、初配、凭据分配、分批回传核对、缺口/冲突留痕、重启续核 |
| `counter.py` | 模拟柜台：每台一个独立进程、独立 SQLite，预置资料后可完全断网运行 |
| `lending_common.py` | 共用工具：规范化 JSON、SHA-256 哈希链、HMAC-SHA256 签名、HTTP/SQLite 辅助 |
| `demo_lending.py` | 可复跑自检示例（93 项检查，含断网、重启、乱序回传、冲突） |
| `run_example.sh` | 真实独立进程的端到端复跑例子（含柜台/中心重启） |

凭据设计：每条交接记录（借出/归还）的内容做 SHA-256 哈希，并以前一条哈希为 `prev_hash` 形成**按器材编号的哈希链**；记录再用办理柜台的 HMAC 密钥签名。中心注册柜台时签发密钥，预置时把**全量柜台密钥目录**下发给每台柜台——因此归还台在联系不上中心和借出台时，仅凭本地目录就能验签并识别被改动过的回执。

## 运行

```bash
# 中心（默认 8100）
python3 center.py --port 8100 --db center.db
# 甲台、乙台：各自独立进程、独立数据库，--center 只在联网预置/回传时使用
python3 counter.py --port 8201 --db counter_a.db --counter A --center http://127.0.0.1:8100
python3 counter.py --port 8202 --db counter_b.db --counter B --center http://127.0.0.1:8100

python3 demo_lending.py     # 93 项自检（线程内起三服务，临时库，结束即清理）
bash run_example.sh         # 三进程端到端复跑（含乙台与中心重启）
```

## 数据模型

**中心库**：`categories`（类别）、`equipment`（器材编号→类别、状态、链尖/创世哈希、持有柜台）、`demo_scenes`（场景配一种类别）、`counters`（柜台与 HMAC 密钥）、`vouchers`（签到回执领用凭据：登记/分配/核销）、`equipment_events`（已核对哈希链，只追加）、`pending_records`（已收到但缺前置）、`sync_batches`（批次幂等账）、`conflicts`（冲突留痕）。

**柜台库**：`peers`（全量柜台密钥目录）、`equipment_catalog`（全量器材主数据）、`local_equipment`（本台库存 available/lent/quarantined）、`local_vouchers`（本台凭据）、`records`（本台交接记录与签名）、`lends`（借出回执台账，含归还回填）、`idempotency`（请求级幂等账）。

## 关键规则与实现对应

| 需求 | 实现 |
|---|---|
| 按编号登记器材及类别；场景配一种类别 | `POST /equipment`、`POST /scenes`（单一 `category`） |
| 未交给柜台的器材才能初配；初配后中央永不可重新配发 | `POST /equipment/allocate`，非 central 状态 409 `equipment_not_central`（与是否回传无关） |
| 签到回执交给指定柜台办一次领用；一只回执属一个柜台、只能领一次，归还后也不能再领 | `POST /vouchers` + `/vouchers/assign`（改派 409 `voucher_already_assigned`）；借出核销后 409 `voucher_consumed` |
| 与团单/票/付款账独立，原签到规则不变 | 独立库独立表，只存回执编号字符串，不引用/修改 `server.py` 任何数据 |
| 断网按编号从本台可借库存借出，记签到回执/器材/指定归还台（可指定本台），开借出回执 | `POST /lend`；校验本台持有、可借、凭据有效、**场景配套类别与器材类别一致**；回执含 HMAC 签名与 `prev_hash` |
| 归还只能由回执指定柜台办理 | 409 `wrong_return_counter` |
| 断网核验回执、识别改动 | 本地 `peers` 密钥目录 HMAC 验签 + 内嵌哈希自洽，失败 409 `receipt_tampered`；`POST /receipts/verify` 可只验不办 |
| 同一笔借出的归还只记一次 | `lends` 台账回填 + 幂等账双保险，409 `already_returned` |
| 完好立即入归还台可借库存、断网可再借；损坏隔离不能再借 | 归还同事务翻转 `local_equipment`：ok→`available`/at_counter=本台，damaged→`quarantined`；隔离后再借 409 |
| 借出后原柜台不能再借，除非确实归还到本台且验收完好 | 借出即置 `lent`；跨台归还在归还台建档；完好归还到本台才恢复 `available` |
| 持久化后才交付成功回执；重启后同请求重送取回原结果，不重复领用/归还/恢复权利 | 业务数据与 `idempotency` 同事务单次 commit 后才响应；重放返回 `idempotent_replay=true` 原结果 |
| 同一请求编号更换内容拒绝 | 指纹不符 409 `request_id_reused`（同步批次按 `batch_no` 同规则，中心侧 409 `batch_no_reused`） |
| 分批回传；按器材编号查经手顺序/当前状态/缺前置交接 | `POST /sync`（柜台）→ `POST /sync/batch`（中心）；`GET /equipment/{code}/chain` |
| 先收到后段不得覆盖未核对前段 | `prev_hash != 链尖` 挂 `pending_records`，已核对链只追加不更新 |
| 补齐后顺序与实际一致 | 哈希链成链校验 + `_drain_pending` 反复消化待补；每步 `prev_hash` 指向前一条哈希 |
| 旧批次重送不回退；冲突重送不改原记录 | 同哈希判定 duplicate/留痕；签名真实但业务不成立记 `conflicts` 且不上链；坏签名同表留痕 |
| 中心重启接着核对 | 启动即 `_drain_pending`；链、待补、冲突全部持久化 |
| 并发等价于某个完整办理顺序 | 中心/柜台各自全局 `RLock` + SQLite 事务串行化（8 并发同请求只产生一条记录） |

## 中心 API

| 方法/路径 | 说明 |
|---|---|
| `POST /categories` `{name}` / `GET /categories` | 类别登记/列表 |
| `POST /equipment` `{code,name,category}` / `GET /equipment` | 器材按编号登记/列表（含状态与持有柜台） |
| `POST /scenes` `{code,name,category}` / `GET /scenes` | 演示场景配置一种类别 |
| `POST /counters` `{code,name}` / `GET /counters` | 柜台注册（返回 HMAC 密钥）/列表 |
| `POST /vouchers` `{checkin_receipt_no,scene}` | 把既有签到回执登记为领用凭据 |
| `POST /vouchers/assign` `{checkin_receipt_no,counter}` | 凭据分配给唯一柜台（重复同柜台幂等） |
| `GET /vouchers` | 凭据及分配/核销状态 |
| `POST /equipment/allocate` `{equipment,counter}` | 中央初配（仅 central 在库可配，生成 genesis） |
| `GET /counters/{code}/provisioning` | 柜台预置包：库存/凭据/场景/全量密钥目录/全量器材主数据 |
| `POST /sync/batch` `{batch_no,counter,records:[{record,signature,signer}]}` | 分批回传，返回 verified/pending/duplicate/conflict 逐条结果 |
| `GET /equipment/{code}/chain` | **按器材编号**：已核对经手顺序、当前状态与持有柜台、待补交接及缺口原因 |
| `GET /pending` / `GET /conflicts` / `GET /status` | 全量待补/冲突留痕/总览 |

## 柜台 API（每台独立）

| 方法/路径 | 说明 |
|---|---|
| `POST /provision` | 联网拉取预置资料并落盘（落盘后即可断网） |
| `POST /mode` `{mode: online\|offline}` | 模拟断网/恢复；offline 下预置与回传被拒，借还验签照常 |
| `POST /lend` `{request_id,equipment,checkin_receipt_no,return_counter}` | 断网借出，返回带签名的借出回执 |
| `POST /return` `{request_id,lend_receipt,condition: ok\|damaged}` | 指定柜台断网验收归还 |
| `POST /receipts/verify` `{lend_receipt}` | 只验回执真伪与要素，不改状态 |
| `POST /sync` `{batch_no}` | 联网分批回传本台全部未回传记录（按批次号幂等） |
| `GET /inventory` / `GET /vouchers` / `GET /records` / `GET /lends` / `GET /catalog` / `GET /status` | 本台库存/凭据/记录/借出台账/器材主数据/总览 |

## 复跑例子主线（`run_example.sh` 实测输出）

1. 中心登记光学类、场景 S1、柜台 A/B、器材 EQ-1、签到回执 R-G1/R-G2，EQ-1 初配甲台；
2. 两台预置后切 offline；甲台凭 R-G1 借出 EQ-1 并指定乙台归还，同请求重放送回原回执；
3. 乙台断网验签通过、验收完好（`state=available, at_counter=B`），当场凭 R-G2 再借出，新记录 `prev_hash` 正是验收记录哈希；
4. **重启乙台进程**，原归还/借出请求重放均取原结果，不产生第二笔；
5. 恢复联网后**乙台批次先到**：中心 `verified=0, pending=2`，已核对链仍只有 genesis，不被后段覆盖；
6. **甲台批次后补**：自动成链，按编号查到 `allocation(CENTRAL) → lend(A) → return(B) → lend(B)`；
7. **重启中心进程**：链完整、状态 `lent`、待补清零，可接着核对后续批次。

### 手工 curl 速览

```bash
# 断网借出（甲台）
curl -s -X POST localhost:8201/lend -d '{"request_id":"L1","equipment":"EQ-1",
  "checkin_receipt_no":"R-G1","return_counter":"B"}'
# 断网验收归还（乙台，body 里带甲台返回的整份 lend_receipt）
curl -s -X POST localhost:8202/return -d '{"request_id":"R1","condition":"ok",
  "lend_receipt":{...甲台开出的借出回执...}}'
# 中心按器材编号核对
curl -s localhost:8100/equipment/EQ-1/chain | jq '.verified_chain[] | {seq,kind,signer_counter_code}'
```
