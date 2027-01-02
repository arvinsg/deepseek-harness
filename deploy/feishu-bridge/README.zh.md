# 飞书与 DeepSeek Harness（DSH）桥接服务

[English](README.md) | 中文

这个自托管服务将飞书（Lark）自建应用机器人连接到常驻的 DeepSeek Harness SDK 运行时。你可以在飞书中与 agent（智能体）对话、发送图片和文件、按主题创建群聊、切换工作目录、管理 DSH Web 项目，并接收生成的文件和定时任务结果。

## 功能

- 飞书机器人通过 `@larksuiteoapi/node-sdk` 建立长连接，支持配置 HTTP 代理。
- 常驻的 `dsh --profile sdk` 子进程通过标准输入输出进行 JSON-RPC 通信。
- 每个飞书聊天可管理多个会话。使用 `/new` 创建绑定单个 DSH 会话的专属群聊。
- 通过 `session/rename` 双向同步 DSH 会话标题和飞书群名。
- 解散群聊或移除机器人时，清理会话状态和 `~/.dsh/sessions` 下的会话文件。
- 通过 `/cwd` 切换工作目录，通过 `/projects`、`/project new` 和 `/project use` 使用 DSH Web 项目。
- 将飞书图片和文件上传到工作区，并自动返回图片、PDF 等交付文件。
- 每个请求收到一次回执和一条独立的结果通知。长回复会拆分成多张卡片。进度卡显示工具名称和等待时长。重试发送时，同一条消息复用同一个飞书 UUID。
- 适配飞书的 Markdown 显示，将 ATX 标题转为加粗的分节标记、GFM 表格转为易读的列表、裸 URL 转为可点击的链接。
- AI（人工智能）回复开头可添加卡片指令。

  ```html
  <!-- feishu-card {"title":"Daily Digest","template":"blue"} -->
  ```

  可用模板对应飞书标题颜色（`blue`、`grey`、`red`、`green`、`yellow`、`orange`、`turquoise`、`wathet`、`violet`、`indigo`、`purple`、`carmine`）。
- 定时任务默认发送开始通知和最终结果。ArvinBrain 可按任务指定新闻卡片、飞书文档、Obsidian 或双端阅读。
- `/schedules` 列出当前实例 `DSH_HOME/storages/schedule.json` 中的任务。
- 每个 DSH 会话可独立选择模型。`/models` 列出 SDK 运行时提供方目录中的模型，`/model <selector>` 切换当前会话的模型并持久化 `model/selection` 事件，`/model default` 恢复初始化时的模型路由。该功能使用 SDK RPC `models/list`、`session/selectModel` 和 `session/model`，恢复会话时保留已记录的模型选择。
- 使用 `BRIDGE_ENV_FILE`、`BRIDGE_LOG_FILE`、`BRIDGE_STATE` 和 `DSH_HOME` 并行运行多个实例。

## 仓库布局

```text
deploy/feishu-bridge/
  bridge.mjs          # main bridge process
  start-bridge.sh     # restart loop
  install.sh          # bootstrap helper
  .env.example        # configuration template (copy to .env)
  AGENTS.md.example   # optional workspace instructions
  dsh-home/           # model config / credentials examples
```

## 安装

1. 在仓库根目录构建 DSH（Node ^24.22.3 或 >=26.13.1，pnpm 11.28.5）。

   ```bash
   CI=true pnpm install --frozen-lockfile
   pnpm run build
   ```

2. 初始化桥接服务目录。

   ```bash
   cd deploy/feishu-bridge
   ./install.sh
   ```

3. 复制 `.env.example` 为 `.env` 并填写配置。

   - `FEISHU_APP_ID`、`FEISHU_APP_SECRET`
   - 出站请求需要通过代理访问飞书时，填写 `FEISHU_PROXY`
   - `FEISHU_ALLOWED_OPEN_IDS`（强烈建议配置，用逗号分隔多个 `open_id`）
   - `DSH_WORKSPACE`、`DSH_REPO`、`DSH_PROVIDER`、`DSH_MODEL`、`BRIDGE_STATE`

4. 将 `~/.dsh/cordis.patch.yml` 引用的 API 密钥填入 `~/.dsh/.credentials.yaml`，文件权限设为 600。

5. 通过 tmux 或其他进程管理器启动。

   ```bash
   tmux new-session -d -s dsh-feishu "$PWD/start-bridge.sh"
   tail -f bridge.log
   ```

## 飞书应用配置

创建飞书**自建应用**。

- 启用机器人能力。
- 在事件配置中选择长连接模式，订阅 `im.message.receive_v1`。可按需订阅 `im.chat.updated_v1`、`im.chat.disbanded_v1`、`im.chat.member.bot.deleted_v1`。
- 开通 `im:message`、`im:message:send_as_bot`、`im:message.p2p_msg:readonly`、`im:message.group_at_msg:readonly` 和 `im:resource` 权限。需要接收未 @ 机器人的群消息时，另开通相应群消息权限。
- 发布版本并将用户添加到应用可用范围。
- 将发送者的 `open_id` 写入 `FEISHU_ALLOWED_OPEN_IDS`。

## 命令

| 命令 | 说明 |
|---|---|
| `/new [title] [--model <n\|name\|id>]` | 新建绑定新会话的群聊，可指定 DSH 模型 |
| `/sessions` | 列出会话 |
| `/switch <n\|prefix>` | 切换私聊中的活动会话 |
| `/title <title>` | 重命名会话及其群聊 |
| `/cwd [dir\|default]` | 查看或更改会话工作目录 |
| `/models` | 列出 DSH 提供方的模型并标记默认模型和当前模型 |
| `/model [n\|name\|id]` | 查看或切换当前 DSH 会话的模型，使用 `/model default` 恢复初始化默认值 |
| `/projects` | 列出在 DSH Web 注册的项目 |
| `/project new <n\|title\|path> [\| group title]` | 创建项目群聊 |
| `/project use <n\|title\|path>` | 将当前会话的工作目录切换到项目目录 |
| `/schedules` | 列出该实例的定时任务 |
| `/arvinui projects` | 列出远端 Arvin UI 实例中的项目 |
| `/arvinui sessions <project>` | 列出 Arvin UI 项目中的会话 |
| `/arvinui new <project> [\| group title]` | 创建飞书群并绑定新建的 Arvin UI 会话 |
| `/arvinui use <project> <session> [\| group title]` | 创建飞书群并绑定已有的 Arvin UI 会话 |
| `/status` | 查看当前会话、模型、工作目录及运行状态 |
| `/whoami` | 查看发送者的 open_id 和 chat_id |
| `/compact` | 向 DSH 转发上下文压缩请求 |
| `/help` | 查看帮助 |

## 接入 Arvin UI

配置 `ARVINUI_BASE_URL` 和 `ARVINUI_TOKEN` 后，桥接服务可通过 HTTP 和 WebSocket API 将飞书对话交给已有的 Arvin UI 实例（Claude Code / Codex / Antigravity 网页界面）处理。

- `/arvinui projects` 列出项目。
- `/arvinui sessions <project>` 列出会话，支持 `new` 和会话编号快捷操作。
- `/arvinui new <project>` 创建 Arvin UI 会话和绑定的飞书群聊。
- `/arvinui use <project> <session>` 在新建的飞书群聊中复用已有 Arvin UI 会话。
- 绑定群聊的消息通过 Arvin UI `/ws` 的 `chat.send` 发送，权限模式为 `bypassPermissions`。Arvin UI 网页端也会显示新建的会话和消息。
- 移除群聊时仅清理桥接映射，保留 Arvin UI 会话。
- 当前版本只向 Arvin UI 转发文本和链接，飞书附件除外。
- 如果 Arvin UI 会话已绑定飞书群聊，`/arvinui use` 返回已有群聊，避免重复创建。

Arvin UI 令牌权限较高，请仅保存在权限为 600 且不受版本控制的 `.env` 文件中，严禁提交。

## 多应用实例

`start-bridge.sh` 支持按实例覆盖配置。

```bash
BRIDGE_ENV_FILE=/path/to/.env.old \
BRIDGE_LOG_FILE=/path/to/bridge-old.log \
DSH_HOME=/path/to/.dsh-old \
/path/to/start-bridge.sh
```

- 在各环境文件中分别设置 `BRIDGE_STATE`，使不同实例独立保存状态。
- `BRIDGE_PROJECTS_HOME` 可指向共享 DSH 主目录，用于只读的项目查询（`/projects`、`/project use`）。使用不同 `DSH_HOME` 的实例无法将会话挂到 Web 项目的会话列表。需要完整项目集成时，使用与 Web 共享 `DSH_HOME` 的实例。
- 使用定时任务时，为各实例分配独立的 `DSH_HOME` 目录，确保每个定时任务存储仅由一个宿主管理。

## 消息发送与长任务

每 30 秒采样一次工具进度，每个请求中的同一工具名称最多显示一次。连续 5 分钟没有通知时，桥接服务会报告等待时长。连续 10 分钟没有运行时活动时会发出提醒。最终通知包含答案正文。排队的请求在入队时收到回执。

`DSH_TIMEOUT_MS` 和 `ARVINUI_TIMEOUT_MS` 默认均为 3 小时（10800000 毫秒），用于控制长任务提醒。任务运行期间，桥接服务保留该任务在会话队列中的位置。DSH 等待 SDK 确认处理结束，并将请求回执与记录的轮次匹配。Arvin UI 在连续 30 分钟没有活动、达到等待时限或连接关闭时核对原任务状态。连接中断后，桥接服务通过 HTTP API 继续跟踪该任务。队列和活动观察器保存在内存中，请保持服务运行至待发消息全部发送完毕。

仅在与本地 DSH Web 服务共享会话存储的实例上设置 `DSH_WEB_FALLBACK=1`。当 Web 持有空闲会话的写锁时，桥接服务可向该 agent 提交普通请求并读取对应结果。此路径使用 Web 端 agent 的权限和模型。请在 Web 端处理审批请求。忙碌会话和原生命令需要在持有会话的实例中处理。此功能默认关闭。

在本目录运行 `node --test bridge.test.mjs`，通过模拟服务验证消息发送与恢复。

## ArvinBrain

为每个机器人单独设置 `ARVIN_BRAIN_HOME`，指向仓库外的私有目录。在 `routes.json` 中写入 JSON 对象，把现有 DSH 定时任务 ID 映射到以下发布方式。修改映射后重启桥接服务。不同去向的任务应使用独立轮次。

- `news` 直接向聊天发送手机简报。篇幅过长时，优先展示最多七条带链接的内容。
- `blog` 和 `course` 发布飞书文档并发送阅读链接。`cognition` 同时创建 Obsidian 笔记。
- `papers` 和 `github` 只发布 Markdown 笔记。生成正文时须提供可公开查阅的 HTTPS 来源。

飞书应用需要创建、编辑文档、添加协作者和删除文件的权限。Markdown 转换权限可选。桥接服务为绑定群聊或所有者授予阅读权限。仅将记录为当前机器人创建且已满 90 天的文档移入回收站。私有 `jobs/` 记录保留待发布正文，重启后可继续重试。创建结果不明确时，先核对文档再修复对应 ID。发布完成后保留回执，移除排队正文。

将 `ARVIN_BRAIN_GIT_DIR` 指向源码目录外的专用 Git 裸仓库，配置提交作者、具有写权限的 GitHub `origin`、已初始化的 `main` 分支和仓库专用部署密钥。每次推送基于远端最新版本，同一内容 ID 的笔记保留已有编辑，同名冲突会暂停投递，等待核对。未设置此项时，定时任务的 Markdown 保存在服务器 `notes/` 中。各台 Obsidian 设备分别从私有仓库拉取。

`FEISHU_ALLOWED_OPEN_IDS` 中的用户可以说「整理成飞书文档」「保存到 Obsidian」「同时保存到飞书文档和知识库」，也可以用 `/doc`、`/note`、`/both`。绑定会话仅允许所有者发布。模型返回完整 Markdown 文章后，桥接服务向发起请求的聊天发送链接。手动笔记进入 `inbox/`，订阅文章分栏保存到 `feeds/认知/`、`feeds/论文/` 和 `feeds/GitHub/`。新定时任务的提示词可用 `[ArvinBrain:doc]`、`[ArvinBrain:note]` 或 `[ArvinBrain:both]` 开头指定去向，任务 ID 映射优先。

运行 `node --test bridge.test.mjs arvin-brain.test.mjs`，通过模拟服务验证发布与恢复。

## 环境变量

完整列表见 `.env.example`。常用配置如下。

- `BRIDGE_ENV_FILE` 指定环境文件路径，默认为 `bridge.mjs` 同目录下的 `.env`
- `BRIDGE_LOG_FILE` 指定 `start-bridge.sh` 的日志文件
- `BRIDGE_STATE` 指定状态 JSON 文件路径
- `DSH_HOME` 指定 DSH 主目录，默认为 `~/.dsh`
- `DSH_WORKSPACE`、`DSH_REPO`、`DSH_PROFILE`、`DSH_PROVIDER`、`DSH_MODEL`
- `DSH_PERMISSION_MODE`、`DSH_TIMEOUT_MS`、`DSH_AUTO_APPROVE`
- `FEISHU_ALLOWED_OPEN_IDS`、`FEISHU_ALLOWED_CHAT_IDS`、`FEISHU_GROUP_REQUIRE_MENTION`

## 安全说明

- 严禁提交 `.env`、状态文件、日志或凭据。
- 多人共用机器人时，通过允许列表（`FEISHU_ALLOWED_OPEN_IDS` / `FEISHU_ALLOWED_CHAT_IDS`）限制访问范围。
- `danger-full-access` 授予 agent 广泛的宿主权限。请使用独立的操作系统用户、容器或工作区隔离不受信任的用户。
- 根据使用场景设置 `DSH_PERMISSION_MODE` 和应用可用范围。
- 飞书应用密钥和模型 API 密钥仅应保存在权限受限的本地文件中。
