# omp-superagent

把本地输入或飞书消息交给 OMP 处理：主控负责判断和派单，每个工单由独立的 Worker 会话执行。Tern 展示这些会话；Bun 进程负责消息接入、工单状态和本地控制命令。

## 准备环境

- Git、Bun 1.4（使用 1.4.4 验证）。
- 启动运行时的终端需要在 `PATH` 中找到支持 `--session-id` 的 OMP（例如 19.7.0）和 Tern，并能通过 `tern ls --json` 连接正在运行的 Tern。先确认 OMP 已配置模型、可以对话。Tern 需要有一个名为 `sa-main` 的会话；首次使用时运行 `tern new session sa-main` 创建它。
- 飞书为可选接入，需要已配置并登录的 `lark-cli` 和启用了 `im.message.receive_v1` 的飞书机器人。

把 `omp-superagent/` 和 `dsh-superagent-prototype/` 放在同一父目录下。在该父目录执行：

```sh
git clone https://github.com/deepseek-ai/dsh-superagent-prototype.git
git -C dsh-superagent-prototype checkout --detach 8c32a9dc5d72c033816c6a8110b37f40cf94fba4
cd omp-superagent
bun install --frozen-lockfile
bun run check
```

`omp-superagent` 直接引用同级仓库的 TypeScript 源码。保留 `dsh-superagent-prototype/` 这个目录名和上述版本即可；无需构建或启动它。

OMP 工作区默认为 `omp-superagent` 仓库根目录。要改用其他目录，在启动运行时和执行 `sa` 命令时都设置 `OMP_SA_WORKSPACE`。该配置支持绝对路径；相对路径以仓库根目录为基准。日常从仓库根目录运行时，可以把配置写进本地 `.env`。例如，已有实例要继续使用父目录和其中的 `.state/`，在仓库的 `.env` 中加入：

```dotenv
OMP_SA_WORKSPACE=..
```

## 本地启动

在 `omp-superagent/` 中启动运行时：

```sh
bun run start local
```

看到 `SA_READY` 后，在同目录另开一个终端：

```sh
bun run sa status
bun run sa send local '查看这个工作区有哪些项目'
bun run sa inbox
bun run sa tickets
```

`send` 返回入箱序号和话题 ID，主控随后评估消息。用 `bun run sa watch` 查看运行事件；在运行时所在的终端按 `Ctrl+C` 停止服务。每个工作区运行一个实例；SQLite 数据库和本地 Unix 控制 socket 都位于工作区的 `.state/` 下。

## 可选：接入飞书

1. 运行 `lark-cli auth status --json`，确认用户身份及其 `openId`。机器人需要能接收消息事件；要回复消息，还需要能向对应会话发消息。
2. 如需启用飞书回复和历史补拉，在工作区根目录执行 `mkdir -m 700 -p .state`，并在启动前创建 `.state/feishu-replies.json`。填入 `owner`（已登录用户的 `ou_` 开头的 `openId`）和 `since`（开始接收消息的 Unix 毫秒时间戳，可用 `bun -e 'console.log(Date.now())'` 获取）。配置和数据库都留在本地。
3. 运行 `bun run start local feishu`，或先启动本地模式再执行 `bun run sa load feishu`。绑定 owner 后，群聊默认关闭，可以用以下方式允许指定群中的 @ 消息（先替换示例群 ID）：

   ```sh
   bun run sa settings '{"feishu":{"chats":[{"chatId":"oc_REPLACE","listen":"mentions"}]}}'
   bun run sa status
   ```

改过 `feishu-replies.json` 后重启运行时；`bun run sa settings` 的设置在运行中生效。接入失败时先核对 CLI 登录用户是否与 `owner` 一致、机器人是否已订阅消息事件。
