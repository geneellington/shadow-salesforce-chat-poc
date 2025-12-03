#!/usr/bin/env bash
set -euo pipefail
source ./test.env

echo "== session_start for $SF_CHAT_ID =="
curl -s -X POST "$URL" \
  -H "Content-Type: application/json" \
  -d "{\"sfChatId\":\"$SF_CHAT_ID\",\"eventType\":\"session_start\"}" \
  | jq .
echo "Done."
