#!/bin/bash
# Watch the IB Gateway API socket and notify on Telegram when the Gateway
# goes away and comes back.
#
# IBC restarts IB Gateway in place (daily auto-restart, and the Sunday cold
# restart when TWS_COLD_RESTART is set). The container stays up, but the
# socket drops and orders cannot route while it is down.
#
# Runs inside the container. Started by docker-entrypoint.sh.

set -uo pipefail

SCRIPT_PATH="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=./telegram.sh
source "${SCRIPT_PATH}/telegram.sh"

IB_API_PORT="${IB_API_PORT:-4002}"
POLL_INTERVAL="${NOTIFY_POLL_INTERVAL:-15}"

# Optional instance label so shared chat topics show which algo restarted.
NAME_PREFIX=""
if [ -n "${TELEGRAM_ALGO_NAME:-}" ]; then
	NAME_PREFIX="[${TELEGRAM_ALGO_NAME}] "
fi

api_up() {
	bash -c "</dev/tcp/127.0.0.1/${IB_API_PORT}" >/dev/null 2>&1
}

now() {
	date -u '+%Y-%m-%d %H:%M:%S UTC'
}

state="unknown"
while true; do
	if api_up; then
		if [ "$state" = "down" ]; then
			telegram_send "${NAME_PREFIX}IB Gateway API is back up on 127.0.0.1:${IB_API_PORT} at $(now). Gateway restarted."
		fi
		state="up"
	else
		if [ "$state" = "up" ]; then
			telegram_send "${NAME_PREFIX}IB Gateway API on 127.0.0.1:${IB_API_PORT} went down at $(now). Waiting for it to come back."
		fi
		state="down"
	fi
	sleep "$POLL_INTERVAL"
done
