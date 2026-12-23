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

## 可选：用普通微信收发 SuperAgent 消息

这条渠道使用独立的**微信客服账号**。你在普通微信选中消息或合并聊天记录，转给专用客服会话，再发一条 `指令：帮我拟个回复`。你在同一会话收到纯文本结果，可自行转发。转发材料中的文本和说话人不具有派单权限；单条文本如果恰好以 `指令：` 开头，请用合并转发，或在粘贴时加上 `材料：` 前缀。接收端提取合并记录内的文字，未下载的附件不进入工单。

### 企业微信后台和凭据

1. 在「微信客服」创建专用账号，获取该账号的客服链接。请勿用正在接待客户的账号试点。
2. 在「微信客服 → 可调用接口的应用」加入一个企业自建应用，在「通过 API 管理微信客服账号」里选中试点账号。确保试点接待人员位于应用可见范围内，并把 API 出站机器的 IP 加入该应用的可信 IP。用该应用的接口凭证调用[客服账号列表 API](https://developer.work.weixin.qq.com/document/path/94661)，取试点账号的 `open_kfid`。试点会话应处于「新接入待处理」或「由智能助手接待」状态。
3. 由部署人员在工作区 `.state/wechat-kf.json` 写入以下结构，权限 `0600`，由运行账号持有。`corpId` 是企业 ID；`secret` 是上一步自建应用的 Secret；`openKfId` 对应该专用客服账号。请通过部署密钥管理或受保护的本地编辑器录入实际值，勿发到聊天、文档、命令行或 Git。企微智能机器人 BotID/Secret 用于另一条渠道。

   ```json
   {"corpId":"ww_REPLACE","secret":"APP_SECRET","openKfId":"wk_REPLACE"}
   ```

### 可选：让飞书机器人私聊回执

在 `.state/wechat-kf.json` 增加 `"replyVia":"feishu"`，加载时会核对 `lark-cli` 的登录用户与 `.state/feishu-replies.json` 绑定的 `owner`。微信仍负责收材料和指令，机器人把确认和结果直接发到该主人的飞书私聊。微信会话处于人工排队状态时也可使用；无需在微信发「查结果」。省略 `replyVia` 时默认走微信。更改配置后重新加载来源，原有待发消息不会改投给新收件人。

普通微信文本（包括问句）会先存为材料。收到材料且本轮还没有指令时，机器人会在飞书私聊提示如何派单，连续转发时一分钟内合并提示。直接提问可以发 `指令：这个渠道好了吗？`。

如果仅企微 API 需要通过固定代理出站，可在运行时环境里设置 `OMP_SA_WECHAT_KF_PROXY`，并将该代理的实际出口 IP 加入企微可信 IP。

### 绑定普通微信并加载

执行 `bun run wechat-kf:identify`。用自己的普通微信打开专用客服链接，将终端显示的一次性绑定文字发给客服。终端会输出这次发消息的 `external_userid`；绑定文字发送前，请保持 `wechat-kf` 来源处于未加载状态。

启动本地运行时后，把下面的 `EXTERNAL_USER_ID` 换成确认得到的 ID。此来源只允许名单里恰好一个身份。`sources` 设置会替换整个来源映射；已有其他自定义来源时，先用 `bun run sa settings` 查出并保留原条目。

```sh
bun run sa settings '{"sources":{"wechat-kf":{"allowed":[{"id":"EXTERNAL_USER_ID"}]}}}'
bun run sa load wechat-kf
bun run sa status
```

运行时通过[微信客服读取消息 API](https://developer.work.weixin.qq.com/document/path/94670)收信，部署机需访问 `qyapi.weixin.qq.com`。材料在该专用会话中累计到下一条指令，保留最近约 12,000 字符。新部署从首次加载开始处理，后续从本地游标继续。

默认约 30 秒拉取一轮，平台限流时会退避。使用回调时，在 `.state/wechat-kf.json` 增加 `relay` 对象，`url` 指向回调服务的 HTTPS 通知端点（`/wecom/notifications`），`key` 为两端共享的独立随机密钥（32 字节，64 位小写十六进制）。回调服务需要配置相同的 `openKfId` 和 `key`。运行时主动连接通知端点，本机无需开放公网端口。

服务日志出现 `callback_ready` 表示已连通通知端点。企微推送客服事件后，运行时携带事件令牌按游标立即拉取，成功时记录 `callback_synced`。正常连接时每约 5 分钟补拉一次；通知断线时恢复轮询并自动重连。

在客服会话转发一条无敏感内容的记录，单独发 `指令：总结刚才的记录`，验证结果回到这个微信会话。若[回复窗口或条数额度](https://developer.work.weixin.qq.com/document/path/94700)用完，结果留在原出站队列；回到同一会话发 `查结果` 重新领取。通常一条纯文本可直接转发，超过平台的 2048 UTF-8 字节时分条发回。切换凭据时先 `bun run sa unload wechat-kf`，更新文件后再 `bun run sa load wechat-kf`。
