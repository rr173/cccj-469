#!/usr/bin/env bash
# =============================================================================
# 可复跑例子：甲台借出的器材，在断网的乙台验收完好并借给下一团；
# 恢复联网后中心先收到乙台记录、再补到甲台记录，仍能依次查到
# 首次借出 → 乙台验收 → 第二次借出。
#
# 三个进程各自独立运行、各自持久化（独立 SQLite 文件），全程纯标准库。
# 用法：bash run_example.sh
# =============================================================================
set -euo pipefail
cd "$(dirname "$0")"

WORK="$(mktemp -d /tmp/lending_example.XXXXXX)"
# 动态选取空闲端口，避免与残留进程冲突；三个进程各自独立数据库
pick_port() { python3 -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1]);s.close()'; }
CENTER=$(pick_port); PORT_A=$(pick_port); PORT_B=$(pick_port)
C="http://127.0.0.1:$CENTER"; A="http://127.0.0.1:$PORT_A"; B="http://127.0.0.1:$PORT_B"
trap 'kill $PID_C $PID_A $PID_B 2>/dev/null || true' EXIT

post() { curl -s -X POST "$1" -H 'Content-Type: application/json' -d "$2"; }
get()  { curl -s "$1"; }
say()  { printf '\n\033[1;36m== %s ==\033[0m\n' "$1"; }
wait_http() {  # $1=url ，最多等 10 秒
  for _ in $(seq 1 50); do curl -s -o /dev/null "$1" && return 0; sleep 0.2; done
  echo "服务未就绪: $1" >&2; return 1
}

say "0) 启动中心与两个独立柜台进程（各自数据库）"
python3 -I center.py  --port $CENTER --db "$WORK/center.db" >"$WORK/c.log" 2>&1 &
PID_C=$!
python3 -I counter.py --port $PORT_A --db "$WORK/a.db" --counter A --center "$C" >"$WORK/a.log" 2>&1 &
PID_A=$!
python3 -I counter.py --port $PORT_B --db "$WORK/b.db" --counter B --center "$C" >"$WORK/b.log" 2>&1 &
PID_B=$!
wait_http "$C/status"
wait_http "$A/status"
wait_http "$B/status"

say "1) 中心登记：类别/场景/柜台/器材/签到回执凭据，并把 EQ-1 初配给甲台"
post "$C/categories" '{"name":"光学类"}' >/dev/null
post "$C/scenes"     '{"code":"S1","name":"光的色散","category":"光学类"}'
post "$C/counters"   '{"code":"A","name":"甲台"}' >/dev/null
post "$C/counters"   '{"code":"B","name":"乙台"}' >/dev/null
post "$C/equipment"  '{"code":"EQ-1","name":"分光镜","category":"光学类"}'
post "$C/vouchers"   '{"checkin_receipt_no":"R-G1","scene":"S1"}' >/dev/null
post "$C/vouchers"   '{"checkin_receipt_no":"R-G2","scene":"S1"}' >/dev/null
post "$C/vouchers/assign" '{"checkin_receipt_no":"R-G1","counter":"A"}'
post "$C/vouchers/assign" '{"checkin_receipt_no":"R-G2","counter":"B"}'
post "$C/equipment/allocate" '{"equipment":"EQ-1","counter":"A"}'

say "2) 两柜台联网预置资料，然后切换到断网模式"
post "$A/provision" '{}'
post "$B/provision" '{}'
post "$A/mode" '{"mode":"offline"}'
post "$B/mode" '{"mode":"offline"}'

say "3) 断网：甲台按编号借出 EQ-1，记录签到回执 R-G1，指定乙台归还"
LEND1=$(post "$A/lend" '{"request_id":"REQ-L1","equipment":"EQ-1","checkin_receipt_no":"R-G1","return_counter":"B"}')
echo "$LEND1" | jq -c '{record_hash, lend_counter, return_counter, checkin_receipt_no}'
# 同一请求重送 -> 取回原结果（不重复领用）
post "$A/lend" '{"request_id":"REQ-L1","equipment":"EQ-1","checkin_receipt_no":"R-G1","return_counter":"B"}' \
  | jq -c '{replay: .idempotent_replay, record_hash}'

say "4) 断网：乙台在联系不上中心和甲台时验回执，验收完好并当场借给下一团"
RECEIPT=$(echo "$LEND1" | jq -c '{lend_receipt: .lend_receipt}')
post "$B/receipts/verify" "$RECEIPT" | jq -c '{valid, signer: .signer_counter, designated_return_counter, returnable_here}'
RET1=$(post "$B/return" "$(echo "$RECEIPT" | jq -c '. + {request_id:"REQ-R1", condition:"ok"}')")
echo "$RET1" | jq -c '{condition, state, at_counter}'
LEND2=$(post "$B/lend" '{"request_id":"REQ-L2","equipment":"EQ-1","checkin_receipt_no":"R-G2","return_counter":"A"}')
echo "$LEND2" | jq -c '{second_lend_hash: .record_hash, lend_counter, return_counter}'
RET1_HASH=$(echo "$RET1" | jq -r '.record_hash')
echo "$LEND2" | jq --arg h "$RET1_HASH" -c '{prev_hash_is_return: (.lend_receipt.record.prev_hash == $h)}'

say "5) 持久化重启乙台进程：原请求重送取回原结果，不产生第二次归还/领用"
kill $PID_B 2>/dev/null || true; wait $PID_B 2>/dev/null || true
python3 -I counter.py --port $PORT_B --db "$WORK/b.db" --counter B --center "$C" >>"$WORK/b.log" 2>&1 &
PID_B=$!
wait_http "$B/status"
post "$B/return" "$(echo "$RECEIPT" | jq -c '. + {request_id:"REQ-R1", condition:"ok"}')" \
  | jq -c '{replay: .idempotent_replay, record_hash}'
post "$B/lend" '{"request_id":"REQ-L2","equipment":"EQ-1","checkin_receipt_no":"R-G2","return_counter":"A"}' \
  | jq -c '{replay: .idempotent_replay, record_hash}'

say "6) 恢复联网：乙台先回传（中心缺前置，挂待补、不覆盖）"
post "$A/mode" '{"mode":"online"}' >/dev/null
post "$B/mode" '{"mode":"online"}' >/dev/null
post "$B/sync" '{"batch_no":"B-1"}' | jq -c '.center_result | {verified, pending, conflict}'
get "$C/equipment/EQ-1/chain" | jq -c '{verified_events: (.verified_chain|length), pending: (.pending_records|length)}'

say "7) 甲台后补首次借出记录：中心自动补齐成链，顺序与实际一致"
post "$A/sync" '{"batch_no":"A-1"}' | jq -c '.center_result | {verified, pending, conflict}'
get "$C/equipment/EQ-1/chain" | jq -r '
  "  handover chain:",
  (.verified_chain[] | "    seq=\(.seq) \(.kind)\t\(.signer_counter_code)\t\(.record_hash[0:12])...")'

say "8) 中心重启后仍可接着核对（同一数据库，新进程）"
kill $PID_C 2>/dev/null || true; wait $PID_C 2>/dev/null || true
python3 -I center.py --port $CENTER --db "$WORK/center.db" >>"$WORK/c.log" 2>&1 &
PID_C=$!
wait_http "$C/status"
get "$C/equipment/EQ-1/chain" | jq -c '{status_after_restart: .status, events: (.verified_chain|length), pending: (.pending_records|length)}'
get "$C/status" | jq -c '{boot_count, events_verified, pending_records, conflicts}'

printf '\n\033[1;32mdone. workdir: %s\033[0m\n' "$WORK"
trap - EXIT
