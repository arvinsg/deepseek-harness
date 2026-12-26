#!/bin/bash
# Restart loop for the Feishu <-> DSH bridge. Run inside tmux or nohup.
set -u
HERE="$(cd "$(dirname "$(readlink -f "$0")")" && pwd)"
export PATH="${DSH_NODE_BIN_DIR:-$HOME/.nvm/versions/node/v24.22.3/bin}:$PATH"
export TZ="${DSH_TZ:-Asia/Shanghai}"
export BRIDGE_ENV_FILE="${BRIDGE_ENV_FILE:-$HERE/.env}"
LOG_FILE="${BRIDGE_LOG_FILE:-$HERE/bridge.log}"
cd "$HERE"
while true; do
  echo "[$(date -Is)] starting bridge (${BRIDGE_ENV_FILE})"
  node bridge.mjs >> "$LOG_FILE" 2>&1
  code=$?
  echo "[$(date -Is)] bridge exited code=$code; restarting in 5s"
  sleep 5
done
