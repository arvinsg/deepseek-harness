#!/bin/bash
# Restart loop for the DSH Web UI host (uses the same DSH_HOME/workspace as the bridge by default).
set -u
HERE="$(cd "$(dirname "$(readlink -f "$0")")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
export PATH="${DSH_NODE_BIN_DIR:-$HOME/.nvm/versions/node/v24.22.3/bin}:$PATH"
export TZ="${DSH_TZ:-Asia/Shanghai}"

# Optional machine-local settings (not committed): host/port/cwd/trusted hosts.
if [ -f "$HERE/web.env" ]; then
  set -a
  # shellcheck disable=SC1091
  . "$HERE/web.env"
  set +a
fi

cd "${DSH_WEB_CWD:-$HOME/data/workspace/agent}"
HOST="${DSH_WEB_HOST:-127.0.0.1}"
PORT="${DSH_WEB_PORT:-3080}"
ARGS=(--profile web --no-open --host "$HOST" --port "$PORT")
IFS=',' read -ra TRUSTED_HOSTS <<< "${DSH_WEB_TRUSTED_HOSTS:-}"
for trusted in "${TRUSTED_HOSTS[@]}"; do
  trusted="$(echo "$trusted" | xargs)"
  [ -n "$trusted" ] && ARGS+=(--trusted-host "$trusted")
done

while true; do
  echo "[$(date -Is)] starting dsh web"
  node "$ROOT/apps/cli/lib/bin.js" "${ARGS[@]}" >> "$HERE/web.log" 2>&1
  code=$?
  echo "[$(date -Is)] dsh web exited code=$code; restarting in 5s"
  sleep 5
done
