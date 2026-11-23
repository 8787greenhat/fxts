#!/bin/sh
# Clean-state load measurement, one instance at a time.
#
# Destructive by design: it deletes every topic, truncates the trading tables, and
# kills any running tradingd. Each measurement has to start from an empty broker and
# an empty database, or the numbers describe whatever an earlier run left behind.
#
#   scripts/measure.sh            # the laptop sweep below
#   OUTDIR=/tmp/m BIN=/tmp/tradingd scripts/measure.sh
#
# What it refuses to report is the point: an instance that never bound its port, a
# second member in the consumer group, or a topic carrying a previous run's backlog
# all produce numbers that look like results.
set -e
cd "$(dirname "$0")/.."

OUT="${OUTDIR:-/tmp/opencode}"
BIN="${BIN:-$OUT/tradingd}"
CONTAINER="${CONTAINER_PREFIX:-fxts-trading}"

set -a
. ./.env
set +a
export PORT="${PORT:-8090}" LOG_LEVEL="${LOG_LEVEL:-info}"
DURATION="${DURATION:-20s}"

RPK="podman exec $CONTAINER-redpanda rpk"
PSQL="podman exec $CONTAINER-postgres psql -U fxts -d fxts_trading"

# Every instance, not just one this script started: an instance left by an earlier
# run keeps the port and the group, so the new one dies on bind while the survivor
# stops consuming after its topics were deleted.
#
# -x matches the process name only. pgrep -f would match the shell running this
# script, whose command line contains the binary path, and kill the measurement.
kill_all() {
	for p in $(pgrep -x tradingd); do
		kill "$p" 2>/dev/null || true
	done
	sleep 2
}

reset() {
	kill_all
	$RPK topic delete fx.orders fx.accounts fx.quotes fx.trades \
		fx.orders.dlq fx.accounts.dlq fx.quotes.dlq --brokers 127.0.0.1:9092 >/dev/null
	podman compose --profile kafka up -d --force-recreate topics >/dev/null 2>&1
	$PSQL -c 'truncate accounts cascade' >/dev/null
}

# Ready means /healthz answers, the group has exactly one member, and lag is zero
# before the generator starts. -m alone: rpk refuses to combine --print-members with
# --print-lag-per-topic, and the summary carries both fields.
wait_ready() {
	# 127.0.0.1, not localhost: HOST is 0.0.0.0, so an IPv6-first curl is a
	# connection failure against a service that is actually up.
	i=0
	while [ $i -lt 20 ]; do
		body=$(curl -s -m 2 "http://127.0.0.1:$PORT/healthz" || true)
		[ "$body" = "ok" ] && break
		sleep 1
		i=$((i + 1))
	done
	[ "$(curl -s -m 2 "http://127.0.0.1:$PORT/healthz" || true)" = "ok" ] || {
		echo "FATAL: $1 never became ready"
		tail -5 "$OUT/tradingd-run.log"
		exit 1
	}
	$RPK group describe fxts-trading-orders -m --brokers 127.0.0.1:9092 \
		>"$OUT/group-$1.txt" 2>&1
	grep -q MEMBERS "$OUT/group-$1.txt" || { echo "FATAL: $1 group not described"; exit 1; }
	awk '$1=="MEMBERS" && $2!=1 { print "FATAL: " $1 " has " $2 " members"; exit 1 }' "$OUT/group-$1.txt"
	awk '$1=="TOTAL-LAG" && $2!=0 { print "FATAL: " $1 " starts at lag " $2; exit 1 }' "$OUT/group-$1.txt"
}

start() {
	nohup "$BIN" >"$OUT/tradingd-run.log" 2>&1 &
	echo $! >"$OUT/tradingd.pid"
	wait_ready "$1"
}

# Every ledger question a run must answer. status is stored uppercase, so a query
# written in lowercase reports "0 open" for every account and looks like a clean run.
check() {
	$PSQL -c "
	select count(*) accounts from accounts;
	select count(*) orders from orders;
	select count(*) open_orders from orders where status = 'OPEN';
	select count(*) closes from closes;
	-- quota = balance - the sum of open margins, docs/DATABASE.md.
	select count(*) invariant_violations from (
	  select a.account_id
	    from accounts a
	    left join orders o on o.account_id = a.account_id
	   group by a.account_id, a.balance, a.quota
	  having a.quota is distinct from
	         a.balance - coalesce(sum(o.margin) filter (where o.status = 'OPEN'), 0)
	);
	select count(*) double_closed from (
	  select order_id from closes group by order_id having count(*) > 1
	);
	select count(*) close_wrong_account from (
	  select c.close_id from closes c join orders o on o.order_id = c.order_id
	   where o.account_id is distinct from c.account_id
	);
	select count(*) non_positive_margin from (
	  select order_id from orders where margin <= 0
	);" >"$OUT/check-$1.txt"
}

measure() {
	name="$1" rate="$2" accounts="$3" symbols="$4" workers="$5"

	reset
	start "$name"
	curl -s -m 3 "http://127.0.0.1:$PORT/metrics" >"$OUT/m-$name-before.txt"
	(set -a; . ./.env; set +a; "$(dirname "$BIN")/loadgen" -rate "$rate" 		-duration "$DURATION" -accounts "$accounts" -symbols "$symbols" 		-close-ratio 0.5 -workers "$workers") >"$OUT/lg-$name.log" 2>&1
	# The backlog has to drain before counting: the report times commands, so
	# answers still in flight would read as unanswered.
	sleep 5
	curl -s -m 3 "http://127.0.0.1:$PORT/metrics" >"$OUT/m-$name-after.txt"
	$RPK group describe fxts-trading-orders -t --brokers 127.0.0.1:9092 \
		>"$OUT/lag-$name.txt" 2>&1 || true
	check "$name"
	grep -c WARN "$OUT/tradingd-run.log" >"$OUT/warn-$name.txt" || true
	echo "== $name rate=$rate accounts=$accounts workers=$workers done"
}

# With arguments — name rate accounts symbols workers — it runs one measurement,
# which is what DURATION=3s scripts/measure.sh quick 200 20 4 4 is for.
if [ $# -gt 0 ]; then
	measure "$1" "$2" "$3" "$4" "$5"
else
	# Where the p99 ≤ 50ms target holds on this machine, then the target itself. A
	# laptop cannot offer 2 000 cmd/s to a containerized broker; see docs/MEASUREMENT.md.
	measure r200 200 100 8 4
	measure r500 500 100 8 4
	measure r2000 2000 1000 20 12
fi
kill_all
echo ALL_DONE
