# omp-superagent

把本地输入或飞书消息交给 OMP 处理：主控负责判断和派单，每个工单由独立的 Worker 会话执行。Tern 展示这些会话；Bun 进程负责消息接入、工单状态和本地控制命令。

## 准备环境

- Git、Bun 1.4（使用 1.4.4 验证）。
- 启动运行时的终端需要在 `PATH` 中找到支持 `--session-id` 的 OMP（例如 19.7.0）和 Tern，并能通过 `tern ls --json` 连接正在运行的 Tern。先确认 OMP 已配置模型、可以对话。Tern 需要有一个名为 `sa-main` 的会话；首次使用时运行 `tern new session sa-main` 创建它。
- 飞书为可选接入，需要已配置并登录的 `lark-cli` 和启用了 `im.message.receive_v1` 的飞书机器人。

选一个专用目录作为工作区，把本仓库克隆为其中的 `omp-superagent/`。运行时会以它的上一级目录作为 OMP 工作区，并在该目录下写入 `.state/`。在工作区根目录执行：

```sh
git clone https://github.com/deepseek-ai/dsh-superagent-prototype.git
git -C dsh-superagent-prototype checkout --detach 8c32a9dc5d72c033816c6a8110b37f40cf94fba4
cd omp-superagent
bun install --frozen-lockfile
bun run check
```

`omp-superagent` 直接引用同级仓库的 TypeScript 源码。保留 `dsh-superagent-prototype/` 这个目录名和上述版本即可；无需构建或启动它。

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

## 可选：接入企业微信

通过[企业微信智能机器人 API 长连接](https://developer.work.weixin.qq.com/document/path/101463)，使用独立机器人身份收发内部单聊。当前接收名单内成员的普通文本，确认和结果发回同一个机器人单聊。群聊、附件和个人微信聊天不在接入范围内。

1. 由企业超级管理员创建试点智能机器人，在机器人配置中开启「API 模式」→「长连接」，记录 `BotID`、`Secret` 和试点成员的企业微信 `userid`。超级管理员创建的机器人会在消息回调里收到成员的明文 `userid`。
2. 由部署人员在工作区 `.state/wecom.json` 中写入 `{"botId":"BOT_ID","secret":"BOT_SECRET"}`，文件权限设为 `0600`。用部署环境的密钥管理或受保护的本地编辑器录入实际值，避免把 Secret 放进命令行、聊天、文档或 Git。部署主机需能访问 `wss://openws.work.weixin.qq.com`，每个机器人同时运行一个连接。
3. 先启动本地模式，再配置名单并加载来源（替换 `USER_ID`）。`sources` 设置会替换整个来源映射；如已配置其他来源，先执行 `bun run sa settings` 查看现有设置，在更新时保留原来的条目。

   ```sh
   bun run sa settings '{"sources":{"wecom":{"allowed":[{"id":"USER_ID"}]}}}'
   bun run sa load wecom
   bun run sa status
   ```

4. 名单内成员打开机器人单聊，发一条明确的测试请求，检查 `bun run sa inbox` 和 `bun run sa tickets`，并在原单聊确认收到了回执与结果。用不在名单的试点账号发一条文本，确认未进入收件箱。

名单变更立即生效。轮换凭据时先 `bun run sa unload wecom`，更新密钥文件后再 `bun run sa load wecom`；正常断线由 SDK 自动重连。若另一实例接管连接，当前来源停止，排除重复实例后再加载。
