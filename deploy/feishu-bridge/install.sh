#!/bin/bash
# Bootstrap the Feishu <-> DSH bridge on a new Linux/macOS machine.
# Adjust DSH_NODE_BIN_DIR / .env paths for the target machine first.
set -euo pipefail

HERE="$(cd "$(dirname "$(readlink -f "$0")")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
export PATH="${DSH_NODE_BIN_DIR:-$HOME/.nvm/versions/node/v24.22.3/bin}:$PATH"
export CI="${CI:-true}"

echo "== bridge dir: $HERE"
echo "== dsh repo:   $ROOT"

if ! command -v node >/dev/null 2>&1; then
  echo "ERROR: node not found. Install Node ^24.22.3 (or >=26.13.1) and set DSH_NODE_BIN_DIR." >&2
  exit 1
fi
echo "== node: $(node -v)"

if [ ! -f "$ROOT/apps/cli/lib/bin.js" ]; then
  echo "== building dsh from source (first time)…"
  (cd "$ROOT" && command -v pnpm >/dev/null 2>&1 || { echo "ERROR: pnpm not found (need pnpm 11.28.5)"; exit 1; }
   pnpm install --frozen-lockfile
   pnpm run build)
fi

if [ ! -d "$HERE/node_modules" ]; then
  echo "== installing bridge dependencies…"
  (cd "$HERE" && npm install --no-audit --no-fund)
fi

if [ ! -f "$HERE/.env" ]; then
  cp "$HERE/.env.example" "$HERE/.env"
  chmod 600 "$HERE/.env"
  echo "== created $HERE/.env — fill in FEISHU_APP_ID / FEISHU_APP_SECRET / proxy / paths"
fi

mkdir -p "$HOME/.dsh"
if [ ! -f "$HOME/.dsh/cordis.patch.yml" ]; then
  cp "$HERE/dsh-home/cordis.patch.yml.example" "$HOME/.dsh/cordis.patch.yml"
  echo "== created ~/.dsh/cordis.patch.yml — adjust provider URL / model ids if needed"
fi
if [ ! -f "$HOME/.dsh/.credentials.yaml" ]; then
  cp "$HERE/dsh-home/credentials.yaml.example" "$HOME/.dsh/.credentials.yaml"
  chmod 600 "$HOME/.dsh/.credentials.yaml"
  echo "== created ~/.dsh/.credentials.yaml — fill in MODEL_API_KEY (chmod 600)"
fi

WORKSPACE="$(grep -E '^DSH_WORKSPACE=' "$HERE/.env" 2>/dev/null | cut -d= -f2- || true)"
WORKSPACE="${WORKSPACE:-$HOME/data/workspace/agent}"
mkdir -p "$WORKSPACE/inbox/feishu"
if [ ! -f "$WORKSPACE/AGENTS.md" ] && [ -f "$HERE/AGENTS.md.example" ]; then
  cp "$HERE/AGENTS.md.example" "$WORKSPACE/AGENTS.md"
  echo "== created $WORKSPACE/AGENTS.md — Feishu schedule/Markdown conventions"
fi
echo "== workspace: $WORKSPACE"

cat <<EOF

Next steps:
  1. Fill $HERE/.env (Feishu App ID/Secret, proxy, allowlist, paths).
  2. Fill ~/.dsh/.credentials.yaml with MODEL_API_KEY (chmod 600).
  3. Start the bridge in tmux:
       tmux new-session -d -s dsh-feishu "$HERE/start-bridge.sh"
     tail -f $HERE/bridge.log
  4. Send /status to the bot in Feishu.
EOF
