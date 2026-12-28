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

主控所在的 Tern 面板休眠后，新消息会唤醒原面板和会话。如果一次交付已超时，但 OMP 仍在处理该轮，主控会短间隔重试，等原轮结束后再交付后续消息。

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

这条渠道使用独立的**微信客服账号**。直接在普通微信的专用客服会话里提问或交代任务，例如 `帮我拟个回复`。默认在同一会话收到纯文本结果，可自行转发。

单条转发或粘贴的普通文本会被当作你的请求。要提供客户原话，请用合并转发，或在粘贴时加 `材料：`。这些材料会随下一条请求提交，其中的说话人和文本没有派单权限。接收端提取合并记录内的文字，未下载的附件不进入工单。

### 企业微信后台和凭据

1. 在「微信客服」创建专用账号，获取该账号的客服链接。请勿用正在接待客户的账号试点。
2. 在「微信客服 → 可调用接口的应用」加入一个企业自建应用，在「通过 API 管理微信客服账号」里选中试点账号。确保试点接待人员位于应用可见范围内，并把 API 出站机器的 IP 加入该应用的可信 IP。用该应用的接口凭证调用[客服账号列表 API](https://developer.work.weixin.qq.com/document/path/94661)，取试点账号的 `open_kfid`。试点会话应处于「新接入待处理」或「由智能助手接待」状态。
3. 由部署人员在工作区 `.state/wechat-kf.json` 写入以下结构，权限 `0600`，由运行账号持有。`corpId` 是企业 ID；`secret` 是上一步自建应用的 Secret；`openKfId` 对应该专用客服账号。请通过部署密钥管理或受保护的本地编辑器录入实际值，勿发到聊天、文档、命令行或 Git。企微智能机器人 BotID/Secret 用于另一条渠道。

   ```json
   {"corpId":"ww_REPLACE","secret":"APP_SECRET","openKfId":"wk_REPLACE"}
   ```

### 微信客服 API：`sa kf`

在仓库目录运行 `bun run sa kf --help`。CLI 通过工作区私有控制套接字使用已加载的 `wechat-kf` 来源。主控保管应用凭据、复用 access token 并限流。CLI 手工拉取消息使用自己传入的游标，收信进程的游标保持独立。微信工单的 Worker 可按 `msgid` 和发送人查找原文；非文本消息只附带原生引用和可用的聊天文字预览，附件按需下载。

```sh
bun run sa kf info
bun run sa kf POST kf/account/list --data '{"limit":10}'
bun run sa kf GET media/get --query '{"media_id":"MEDIA_ID"}' --out attachment.bin
bun run sa kf POST media/upload --query '{"type":"file"}' --file document.pdf
```

接口路径相对 `/cgi-bin/`，支持 `kf/*` 和 `media/get`、`media/upload`。`--data -` 从标准输入读 JSON。成功时标准输出为原生 JSON，失败时以非零状态退出并在标准错误输出错误码。`--out` 只创建新文件，权限为 `0600`。

`bun run sa kf code script.ts` 或 `bun run sa kf code -` 在本地 Bun 进程运行自己的代码。全局 `kf.request(method, path, {query, data, file, out})` 使用同一接口。例：按消息 ID 查询[原始消息](https://developer.work.weixin.qq.com/document/path/94670)，只输出匹配项的类型：

```sh
bun run sa kf code - <<'JS'
const {open_kfid} = await kf.info();
let cursor;
do {
  const page = await kf.request('POST', 'kf/sync_msg', {data: {open_kfid, cursor}});
  const message = page.msg_list.find(m => m.msgid === 'MESSAGE_ID' && m.external_userid === 'SENDER_ID');
  if (message) { console.log(message.msgtype); break; }
  if (!page.has_more || !page.next_cursor || cursor === page.next_cursor) break;
  cursor = page.next_cursor;
} while (true);
JS
```

限流按当前主控实例共享：请求启动间隔至少 200 毫秒，无事件令牌的 `sync_msg` 至少间隔 6 秒。遇到 `45009` 或 HTTP 429 后，该接口冷却 60 秒。写接口直接作用于真实账号。仅运行可信代码，按授权范围筛选返回数据，避免在日志里输出整批聊天记录。

### 可选：让飞书机器人私聊回执

在 `.state/wechat-kf.json` 增加 `"replyVia":"feishu"`，加载时会核对 `lark-cli` 的登录用户与 `.state/feishu-replies.json` 绑定的 `owner`。微信仍负责收材料和指令，机器人把确认和结果直接发到该主人的飞书私聊。微信会话处于人工排队状态时也可使用；无需在微信发「查结果」。省略 `replyVia` 时默认走微信。更改配置后重新加载来源，原有待发消息不会改投给新收件人。

收到材料且本轮还没有请求时，机器人会在飞书私聊提示如何使用，连续转发时一分钟内合并提示。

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

在客服会话合并转发一组无敏感内容的记录，单独发 `总结刚才的记录`，验证结果回到配置的会话。若微信[回复窗口或条数额度](https://developer.work.weixin.qq.com/document/path/94700)用完，结果留在原出站队列；回到同一会话发 `查结果` 重新领取。通常一条纯文本可直接转发，超过平台的 2048 UTF-8 字节时分条发回。切换凭据时先 `bun run sa unload wechat-kf`，更新文件后再 `bun run sa load wechat-kf`。
