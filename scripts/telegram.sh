#!/bin/bash
# Shared Telegram notifier. Sourced, not executed.
#
# Requires TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID. If either is unset the
# send is a no-op, so notifications are opt-in and never break the caller.

telegram_send() {
	local text="$1"

	if [ -z "${TELEGRAM_BOT_TOKEN:-}" ] || [ -z "${TELEGRAM_CHAT_ID:-}" ]; then
		return 0
	fi

	local thread_args=()
	if [ -n "${TELEGRAM_MESSAGE_THREAD_ID:-}" ]; then
		thread_args+=(--form-string "message_thread_id=${TELEGRAM_MESSAGE_THREAD_ID}")
	fi

	curl -sS -m 10 -X POST \
		"https://api.telegram.org/bot${TELEGRAM_BOT_TOKEN}/sendMessage" \
		--form-string "chat_id=${TELEGRAM_CHAT_ID}" \
		--form-string "text=${text}" \
		"${thread_args[@]}" >/dev/null \
		|| echo "telegram: failed to send message" >&2
}
