# Remote Web UI

Run the DSH Web UI using the same `DSH_HOME`, model configuration, credentials, and workspace as the Feishu bridge.

## Deployment

- tmux session example: `dsh-web`
- script: `deploy/remote-web/start-web.sh`
- log: `deploy/remote-web/web.log` (contains the launch token URL; the token rotates on restart)
- local settings: create `deploy/remote-web/web.env` (ignored by git), for example:

  ```bash
  DSH_WEB_HOST=192.0.2.10
  DSH_WEB_PORT=3080
  DSH_WEB_CWD=/home/youruser/data/workspace/agent
  DSH_WEB_TRUSTED_HOSTS=192.0.2.10,my-host.example.internal
  ```

- open from browser: `http://<host>:<port>/?token=<token from web.log>`
- alternative (SSH tunnel, no direct port access):

  ```bash
  ssh -N -L 3080:127.0.0.1:3080 <ssh-host>
  # then open http://127.0.0.1:3080/?token=<token>
  ```

## Start / restart

```bash
tmux kill-session -t dsh-web 2>/dev/null || true
tmux new-session -d -s dsh-web /path/to/deepseek-harness/deploy/remote-web/start-web.sh
tail -f deploy/remote-web/web.log
```

The log prints the tokenized URL on startup. The launch token changes on restart; signed browser cookies remain valid until expiry.

## Sharing with the Feishu bridge

- Both processes use `DSH_HOME=~/.dsh` by default:
  - model config: `~/.dsh/cordis.patch.yml` (shared by every profile)
  - API keys: `~/.dsh/.credentials.yaml`
  - sessions: `~/.dsh/sessions/`
  - storages: `~/.dsh/storages/`
- DSH holds a cross-process write lock per session. A session owned by the Feishu SDK runtime cannot be opened simultaneously in the Web host, and vice versa. Use the Web UI for Web sessions and the Feishu bot for Feishu sessions; seamless takeover of the same live session would require unifying on a single runtime.
- Edit the home patch (`~/.dsh/cordis.patch.yml`) for model changes shared by both sides; changes saved from the Web settings UI may be written under `~/.dsh/profiles/web/cordis.patch.yml`, which the home patch takes precedence over.
- Security: plain HTTP should only be exposed on a trusted network/VPN; prefer an SSH tunnel to loopback or configure TLS (`--tls-cert`/`--tls-key`) when exposing a remote port.
