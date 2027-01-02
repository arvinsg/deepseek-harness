# Feishu <-> DeepSeek Harness (DSH) Bridge

English | [中文](README.zh.md)

A self-hosted bridge that connects a Feishu (Lark) self-built app bot to a persistent DeepSeek Harness SDK runtime. It lets you chat with the agent from Feishu, send images/files, create per-topic group chats, switch working directories, manage DSH Web projects, return generated files, and receive scheduled task output.

## Features

- Long-connection Feishu bot using `@larksuiteoapi/node-sdk` (works behind an HTTP proxy if configured).
- Persistent `dsh --profile sdk` child process over stdio JSON-RPC.
- Multiple sessions per Feishu chat; `/new` creates a dedicated Feishu group bound to one DSH session.
- Session title sync back to DSH (`session/rename`) and Feishu group name (two-way refresh).
- Group deletion / bot removal cleanup of session state and `~/.dsh/sessions` files.
- Working directory switching with `/cwd`; DSH Web project integration with `/projects`, `/project new`, `/project use`.
- Image/file upload from Feishu into the workspace and automatic return of images, PDFs, and other deliverables.
- Each request gets one receipt and a separate final notification. Long replies span multiple cards. Progress cards show tool names and elapsed time. Delivery retries reuse the same Feishu UUID for each message.
- Feishu-friendly Markdown normalization: ATX headings are converted to bold section markers, GFM tables are flattened to readable lists, bare URLs become clickable links.
- Optional AI card directive at the start of a reply:

  ```html
  <!-- feishu-card {"title":"Daily Digest","template":"blue"} -->
  ```

  Supported templates are Feishu header colors (`blue`, `grey`, `red`, `green`, `yellow`, `orange`, `turquoise`, `wathet`, `violet`, `indigo`, `purple`, `carmine`).
- Scheduled tasks send start and result cards by default. ArvinBrain can route individual schedules to a news card, a Feishu document, Obsidian or both reading destinations.
- `/schedules` lists the tasks stored in the current instance's `DSH_HOME/storages/schedule.json`.
- Per-session DSH model selection: `/models` lists models from the SDK runtime provider catalog, `/model <selector>` switches the current session model and persists a `model/selection` event, and `/model default` restores the initialized route. SDK RPCs `models/list`, `session/selectModel`, and `session/model` back this feature; resumed sessions preserve their recorded model selection.
- Multiple instances can run side by side using `BRIDGE_ENV_FILE`, `BRIDGE_LOG_FILE`, `BRIDGE_STATE`, and `DSH_HOME`.

## Repository layout

```text
deploy/feishu-bridge/
  bridge.mjs          # main bridge process
  start-bridge.sh     # restart loop
  install.sh          # bootstrap helper
  .env.example        # configuration template (copy to .env)
  AGENTS.md.example   # optional workspace instructions
  dsh-home/           # model config / credentials examples
```

## Setup

1. Build DSH from the repository root (Node ^24.22.3 or >=26.13.1, pnpm 11.28.5):

   ```bash
   CI=true pnpm install --frozen-lockfile
   pnpm run build
   ```

2. Initialize the bridge directory:

   ```bash
   cd deploy/feishu-bridge
   ./install.sh
   ```

3. Fill `.env` (copy `.env.example`):

   - `FEISHU_APP_ID`, `FEISHU_APP_SECRET`
   - `FEISHU_PROXY` if outbound requests to Feishu need a proxy
   - `FEISHU_ALLOWED_OPEN_IDS` (comma-separated `open_id`s; strongly recommended)
   - `DSH_WORKSPACE`, `DSH_REPO`, `DSH_PROVIDER`, `DSH_MODEL`, `BRIDGE_STATE`

4. Fill `~/.dsh/.credentials.yaml` (chmod 600) with the API key referenced by `~/.dsh/cordis.patch.yml`.

5. Start in tmux or another process supervisor:

   ```bash
   tmux new-session -d -s dsh-feishu "$PWD/start-bridge.sh"
   tail -f bridge.log
   ```

## Feishu app configuration

Create a Feishu **self-built app**:

- Enable bot capability.
- Events: use long-connection mode and subscribe to `im.message.receive_v1`; optionally `im.chat.updated_v1`, `im.chat.disbanded_v1`, `im.chat.member.bot.deleted_v1`.
- Permissions: `im:message`, `im:message:send_as_bot`, `im:message.p2p_msg:readonly`, `im:message.group_at_msg:readonly`, `im:resource` (and group message permissions if you need non-@ group messages).
- Publish a version and add users to the app availability scope.
- Put sender `open_id`s into `FEISHU_ALLOWED_OPEN_IDS`.

## Commands

| Command | Description |
|---|---|
| `/new [title] [--model <n\|name\|id>]` | Create a new group chat bound to a fresh session, optionally selecting the DSH model |
| `/sessions` | List sessions |
| `/switch <n\|prefix>` | Switch active session in a private chat |
| `/title <title>` | Rename the session and its group chat |
| `/cwd [dir\|default]` | Show or change the session working directory |
| `/models` | List DSH provider models with default/current markers |
| `/model [n\|name\|id]` | Show or switch the current DSH session model; `/model default` restores the initialized default |
| `/projects` | List projects registered in DSH Web |
| `/project new <n\|title\|path> [\| group title]` | Create a project group chat |
| `/project use <n\|title\|path>` | Switch current session working directory to a project |
| `/schedules` | List scheduled tasks for this instance |
| `/arvinui projects` | List projects from a remote Arvin UI instance |
| `/arvinui sessions <project>` | List sessions in an Arvin UI project |
| `/arvinui new <project> [\| group title]` | Create a Feishu group bound to a new Arvin UI session |
| `/arvinui use <project> <session> [\| group title]` | Create a Feishu group bound to an existing Arvin UI session |
| `/status` | Show current session, model, cwd, runtime state |
| `/whoami` | Show sender open_id and chat_id |
| `/compact` | Forward context compaction to DSH |
| `/help` | Show help |

## Arvin UI integration

When `ARVINUI_BASE_URL` and `ARVINUI_TOKEN` are configured, the bridge can delegate Feishu conversations to an existing Arvin UI instance (Claude Code / Codex / Antigravity web UI) over its HTTP + WebSocket API:

- `/arvinui projects` lists projects;
- `/arvinui sessions <project>` lists sessions and supports `new` / session-number shortcuts;
- `/arvinui new <project>` creates an Arvin UI session and a bound Feishu group;
- `/arvinui use <project> <session>` reuses an existing Arvin UI session in a new bound Feishu group;
- messages in the bound group are sent via Arvin UI `/ws` `chat.send` using `bypassPermissions` (session creation and messages also appear in Arvin UI Web);
- group removal only removes the bridge mapping and keeps the Arvin UI session;
- first version forwards text/links only (no Feishu attachments to Arvin UI);
- if an Arvin UI session is already bound to a Feishu group, `/arvinui use` returns the existing group instead of creating a duplicate.

The Arvin UI token is a powerful credential. Keep it only in untracked `.env` files with mode 600 and never commit it.

## Multiple app instances

`start-bridge.sh` supports per-instance overrides:

```bash
BRIDGE_ENV_FILE=/path/to/.env.old \
BRIDGE_LOG_FILE=/path/to/bridge-old.log \
DSH_HOME=/path/to/.dsh-old \
/path/to/start-bridge.sh
```

- Set `BRIDGE_STATE` in each env file so instances keep separate state.
- `BRIDGE_PROJECTS_HOME` can point to a shared DSH home for read-only project listing (`/projects`, `/project use`). Sessions from an instance with a different `DSH_HOME` cannot be attached to the Web project's session list; use an instance that shares the Web `DSH_HOME` for full project integration.
- Use distinct `DSH_HOME` directories when schedules are used, so only one host owns each schedule store.

## Delivery and long tasks

Tool updates are sampled every 30 seconds and each tool name appears at most once per request. The bridge reports elapsed time after five minutes without a notification and warns after ten minutes without runtime activity. The final notification carries the answer. A queued request gets its receipt when queued.

`DSH_TIMEOUT_MS` and `ARVINUI_TIMEOUT_MS` default to three hours (10800000 ms). They control the long-task notice. The bridge keeps the session queue occupied while the task runs. DSH waits for the SDK completion barrier and matches the prompt receipt to its recorded turn. Arvin UI checks the original run after 30 minutes of inactivity, when the time budget expires, or when the connection closes. A disconnected bridge follows that run through the HTTP API. Keep the bridge running until pending deliveries finish. Its queue and active observers live in memory.

Set `DSH_WEB_FALLBACK=1` only on the instance sharing its session store with the local DSH Web server. When Web holds the write lock on an idle session, the bridge can submit an ordinary prompt to that agent and read the matching result. This path uses the Web agent's permissions and model. Answer approval requests in Web. Busy sessions and native commands require the owning instance. The default is disabled.

Run `node --test bridge.test.mjs` in this directory to exercise delivery and recovery with simulated services.

## ArvinBrain

Set `ARVIN_BRAIN_HOME` to a private directory per bot outside the repository. Put a JSON object in `routes.json` mapping existing DSH schedule IDs to the following destinations. Restart the bridge after changing the map. Keep each destination in a separate scheduled turn.

- `news` sends a mobile bulletin directly to the chat. Oversized briefs prioritize up to seven linked items.
- `blog` and `course` publish Feishu documents and send a read link. `cognition` also creates an Obsidian note.
- `papers` and `github` publish Markdown notes only. Include public HTTPS sources in the generated text.

Feishu needs document creation, editing, collaborator and file deletion permissions. Markdown conversion is optional. The bridge grants view access to the bound group or owner. Only documents recorded as created by this bot are sent to the recycle bin after 90 days. Private `jobs/` records retain pending content for retries, including across restarts. If creation has an unknown outcome, check the document before reconciling its ID. The bridge keeps completed delivery receipts and removes the queued body.

Set `ARVIN_BRAIN_GIT_DIR` to a dedicated bare Git repository outside the source tree. Configure its author, a writable GitHub `origin` with an initialized `main` branch, and a repository-scoped deploy key. Each push starts from the latest remote tree. Existing notes with the same content ID keep their edits. Conflicting files block delivery and require review. With this setting absent, scheduled Markdown stays under `notes/` on the server. Each Obsidian client pulls the private repository independently.

Senders listed in `FEISHU_ALLOWED_OPEN_IDS` can ask to save the current discussion in Chinese or use `/doc` (Feishu), `/note` (GitHub) or `/both`. In a bound session, only the owner can publish. The bridge sends the links to the requesting chat after the agent returns a complete Markdown article. It stores requested notes under `inbox/` and scheduled notes under `feeds/认知/`, `feeds/论文/` or `feeds/GitHub/`. For a new scheduled task, start its saved prompt with `[ArvinBrain:doc]`, `[ArvinBrain:note]` or `[ArvinBrain:both]`. An explicit schedule ID mapping takes precedence.

Run `node --test bridge.test.mjs arvin-brain.test.mjs` for simulated delivery and recovery checks.

## Environment variables

See `.env.example` for the full list. Important ones:

- `BRIDGE_ENV_FILE`: env file path (default `.env` next to `bridge.mjs`)
- `BRIDGE_LOG_FILE`: log file for `start-bridge.sh`
- `BRIDGE_STATE`: state JSON path
- `DSH_HOME`: DSH home (default `~/.dsh`)
- `DSH_WORKSPACE`, `DSH_REPO`, `DSH_PROFILE`, `DSH_PROVIDER`, `DSH_MODEL`
- `DSH_PERMISSION_MODE`, `DSH_TIMEOUT_MS`, `DSH_AUTO_APPROVE`
- `FEISHU_ALLOWED_OPEN_IDS`, `FEISHU_ALLOWED_CHAT_IDS`, `FEISHU_GROUP_REQUIRE_MENTION`

## Security notes

- Do not commit `.env`, state files, logs, or credentials.
- Use allowlists (`FEISHU_ALLOWED_OPEN_IDS` / `FEISHU_ALLOWED_CHAT_IDS`) when the bot is shared.
- `danger-full-access` gives the agent broad host permissions; isolate untrusted users with separate OS users/containers and workspaces.
- Keep `DSH_PERMISSION_MODE` and app availability scoped appropriately.
- The bridge's Feishu app secret and model API keys should only live in restricted-permission local files.
