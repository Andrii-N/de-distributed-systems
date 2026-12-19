#!/usr/bin/env bash
#
# The spec's acceptance scenario against the Docker stack, checking its own result (design doc, section 13).
#
#   docker compose down && docker compose up -d --build
#   bash scripts/acceptance.sh
#
# M + S1 (no delay) + S2 (5-10 s per message):
#   Msg1 w=1 -> OK quickly, Msg2 w=2 -> OK quickly, Msg3 w=3 -> waits for S2,
#   Msg4 w=1 -> OK quickly while Msg3 still waits, S2 shows a prefix without Msg4, then all nodes converge.
#
# Every expectation prints PASS or FAIL. Exit code: 0 all passed, 1 something failed, 2 precondition not met.
# Git Bash: no argument here starts with "/", so MSYS path rewriting can't touch it (prefix
# MSYS_NO_PATHCONV=1 if you ever add one).

set -u

MASTER="localhost:8080"
S1="localhost:8081"
S2="localhost:8082"
QUICK_MS=1000          # "OK quickly": 5x below S2's minimum delay, room for Docker-on-Windows jitter
S2_MIN_DELAY_MS=5000   # REPLICATION_DELAY_MIN_MS of secondary2 in docker-compose.yml
ALL="Msg1 Msg2 Msg3 Msg4"

cd "$(dirname "$0")/.." || exit 2
tmp="$(mktemp -d)"
msg3_pid=""
passes=0
failures=0

cleanup() {
    [ -n "$msg3_pid" ] && kill "$msg3_pid" 2>/dev/null
    rm -rf "$tmp"
}
trap cleanup EXIT

# ---- helpers ----

ts()  { date +%T.%3N; }
say() { echo "$(ts) $*"; }
now_ms() { date +%s%3N; }

# check "description" command [args...]: PASS if the command succeeds
check() {
    local description="$1"; shift
    if "$@"; then
        passes=$((passes + 1)); echo "$(ts) PASS $description"
    else
        failures=$((failures + 1)); echo "$(ts) FAIL $description"
    fi
}

# post <json> <result file>: the response body, then a last line "<status> <time_total>"
post() {
    curl -s -X POST "$MASTER/messages" -H 'Content-Type: application/json' -d "$1" \
         -w '\n%{http_code} %{time_total}\n' > "$2"
}
status_of()  { tail -n 1 "$1" | cut -d' ' -f1; }
millis_of()  { tail -n 1 "$1" | awk '{ printf "%d", $2 * 1000 }'; }

# texts <host:port>: the node's message texts in list order, space-separated (no jq in Git Bash)
texts() {
    curl -s "$1/messages" | grep -o '"text":"[^"]*"' | cut -d'"' -f4 | tr '\n' ' ' | sed 's/ $//'
}

# wait_until <seconds> command [args...]: polls every 100 ms, succeeds as soon as the command does
wait_until() {
    local deadline=$(( $(now_ms) + $1 * 1000 )); shift
    until "$@"; do
        [ "$(now_ms)" -ge "$deadline" ] && return 1
        sleep 0.1
    done
}

is_quick_201()        { [ "$(status_of "$1")" = "201" ] && [ "$(millis_of "$1")" -lt "$QUICK_MS" ]; }
waited_for_s2()       { [ "$(status_of "$1")" = "201" ] && [ "$(millis_of "$1")" -ge "$S2_MIN_DELAY_MS" ]; }
node_lists()          { [ "$(texts "$1")" = "$2" ]; }
master_holds()        { [ "$(texts "$MASTER" | wc -w)" -eq "$1" ]; }
all_ready()           { for node in "$MASTER" "$S1" "$S2"; do
                            [ "$(curl -s -o /dev/null -w '%{http_code}' "$node/messages")" = "200" ] || return 1
                        done; }
all_converged()       { node_lists "$MASTER" "$ALL" && node_lists "$S1" "$ALL" && node_lists "$S2" "$ALL"; }
msg3_still_running()  { kill -0 "$msg3_pid" 2>/dev/null && [ ! -s "$tmp/msg3" ]; }
# The spec's S2: [Msg1, (Msg2), (Msg3)]: a strict prefix of the master's log, never Msg4 without Msg3
is_strict_prefix_without_msg4() {
    case "$1" in
        ""|"Msg1"|"Msg1 Msg2"|"Msg1 Msg2 Msg3") return 0 ;;
        *) return 1 ;;
    esac
}
show_lists() {
    echo "             master:     [$(texts "$MASTER")]"
    echo "             secondary1: [$(texts "$S1")]"
    echo "             secondary2: [$(texts "$S2")]"
}

# ---- preconditions ----

say "Waiting for master, secondary1 and secondary2 to answer (up to 30 s)"
if ! wait_until 30 all_ready; then
    say "Nodes are not reachable. Start the stack: docker compose up -d --build"
    exit 2
fi
if [ -n "$(texts "$MASTER")" ]; then
    say "The master's log is not empty: [$(texts "$MASTER")]. Ids must start at 1. Start fresh:"
    echo "    docker compose down && docker compose up -d --build"
    exit 2
fi

# ---- the scenario ----

say "Step 1: send Msg1, w=1 (expected: OK quickly)"
post '{"message":"Msg1","w":1}' "$tmp/msg1"
check "Msg1 -> $(status_of "$tmp/msg1") in $(millis_of "$tmp/msg1")ms (expected 201 under ${QUICK_MS}ms)" is_quick_201 "$tmp/msg1"

say "Step 2: send Msg2, w=2 (expected: OK quickly, secondary1 acks)"
post '{"message":"Msg2","w":2}' "$tmp/msg2"
check "Msg2 -> $(status_of "$tmp/msg2") in $(millis_of "$tmp/msg2")ms (expected 201 under ${QUICK_MS}ms)" is_quick_201 "$tmp/msg2"

say "Step 3: send Msg3, w=3, in the background (expected: waits for secondary2)"
post '{"message":"Msg3","w":3}' "$tmp/msg3" &
msg3_pid=$!
# Msg3 must own id 3 before Msg4 is sent, or Msg4 could take it (design doc, section 10)
check "Msg3 appended on the master as id 3" wait_until 5 master_holds 3

say "Step 4: send Msg4, w=1, while Msg3 is waiting (expected: OK quickly)"
post '{"message":"Msg4","w":1}' "$tmp/msg4"
if msg3_still_running; then msg3_running_at_msg4=0; else msg3_running_at_msg4=1; fi
s2_at_msg4="$(texts "$S2")"
master_at_msg4="$(texts "$MASTER")"
check "Msg4 -> $(status_of "$tmp/msg4") in $(millis_of "$tmp/msg4")ms (expected 201 under ${QUICK_MS}ms)" is_quick_201 "$tmp/msg4"
check "Msg3 was still waiting when Msg4 was answered" [ "$msg3_running_at_msg4" -eq 0 ]

say "Step 5: check messages right after Msg4"
check "master lists [$master_at_msg4] (expected [$ALL])" [ "$master_at_msg4" = "$ALL" ]
# Msg4 was w=1: the master answered before secondary1 had it, so give it a moment
check "secondary1 lists [$ALL]" wait_until 1 node_lists "$S1" "$ALL"
check "secondary2 lists [$s2_at_msg4] (expected a strict prefix of [Msg1 Msg2 Msg3], no Msg4)" \
      is_strict_prefix_without_msg4 "$s2_at_msg4"
show_lists

say "Step 6: wait for Msg3 (expected: OK after secondary2's delay, at least ${S2_MIN_DELAY_MS}ms)"
wait "$msg3_pid"
msg3_pid=""
say "Msg3 answered"
check "Msg3 -> $(status_of "$tmp/msg3") in $(millis_of "$tmp/msg3")ms (expected 201, at least ${S2_MIN_DELAY_MS}ms)" \
      waited_for_s2 "$tmp/msg3"

say "Step 7: eventual consistency (expected: all nodes list [$ALL] within 15 s)"
check "all three nodes list [$ALL]" wait_until 15 all_converged
show_lists

# ---- evidence and summary ----

log_file="acceptance-$(date +%Y%m%d-%H%M%S).log"
if docker compose logs --no-log-prefix > "$log_file" 2>&1; then
    say "Container logs saved to $log_file"
else
    say "Could not save container logs (docker compose logs failed); see $log_file"
fi

echo
if [ "$failures" -eq 0 ]; then
    say "ACCEPTANCE PASSED: $passes checks"
    exit 0
fi
say "ACCEPTANCE FAILED: $failures of $((passes + failures)) checks failed"
exit 1
