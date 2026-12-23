import { open } from 'node:fs/promises';
import { WSAuthFailureError, WSClient, WSReconnectExhaustedError } from '@wecom/aibot-node-sdk';
import { z } from 'zod';
import type { Context, Provider } from '../registry.ts';

const authTimeout = 10_000;
const maxReplyBytes = 20_480;
const truncated = '…';
const maxPrefixBytes = maxReplyBytes - Buffer.byteLength(truncated);
const credentialsSchema = z.strictObject({ botId: z.string().trim().min(1), secret: z.string().trim().min(1) });
const singleText = z.object({
  aibotid: z.string(), msgid: z.string().min(1), chattype: z.literal('single'), msgtype: z.literal('text'),
  from: z.object({ userid: z.string().min(1) }), text: z.object({ content: z.string().trim().min(1) }),
  compat_info: z.undefined().optional(), // Channels and other assistants can also produce message callbacks.
});

const privateLogger = { debug() {}, info() {}, warn() {}, error() {} }; // SDK logs can include full frames.

function replyText(text: string) {
  if (Buffer.byteLength(text) <= maxReplyBytes) return text;
  let bytes = 0;
  let end = 0;
  for (const char of text) {
    bytes += Buffer.byteLength(char);
    if (bytes > maxPrefixBytes) break;
    end += char.length;
  }
  return text.slice(0, end) + truncated;
}

export async function connectWecom(ctx: Context, botId: string, client: WSClient) {
  const { signal, wecom } = ctx;
  if (!wecom) throw new Error('WeCom is not configured');
  signal.throwIfAborted();
  const namespace = `${encodeURIComponent(botId)}:`;
  const startup = Promise.withResolvers<void>();
  let firstAuth = true;
  let ready = false;
  let authTimer: NodeJS.Timeout | undefined;
  const fail = (event: string) => {
    ready = false;
    ctx.log(event);
    if (firstAuth) startup.reject(new Error(`WeCom ${event}`));
    else ctx.failed();
  };
  const authDeadline = () => {
    clearTimeout(authTimer);
    authTimer = setTimeout(() => fail('authentication_timeout'), authTimeout);
  };
  const abort = () => {
    ready = false;
    clearTimeout(authTimer);
    if (firstAuth) startup.reject(signal.reason);
    client.disconnect();
  };
  signal.addEventListener('abort', abort, { once: true });
  client.on('connected', () => { if (!firstAuth) authDeadline(); });
  client.on('authenticated', () => {
    clearTimeout(authTimer);
    ready = true;
    if (firstAuth) startup.resolve();
    firstAuth = false;
    ctx.log('authenticated');
  });
  client.on('disconnected', () => {
    ready = false;
    if (!firstAuth) clearTimeout(authTimer);
    ctx.log('disconnected');
  });
  client.on('event.disconnected_event', () => fail('connection_replaced'));
  client.on('error', error => {
    if (error instanceof WSAuthFailureError) fail('authentication_failed');
    else if (error instanceof WSReconnectExhaustedError) fail('reconnect_exhausted');
    else ctx.log('connection_error');
  });
  client.on('message.text', frame => {
    if (!ready) return;
    const parsed = singleText.safeParse(frame.body);
    if (!parsed.success || parsed.data.aibotid !== botId) return;
    const { msgid, from: { userid }, text } = parsed.data;
    if (!wecom.allows(userid)) return;
    const id = namespace + msgid;
    ctx.emit({ id, sender: userid, thread: namespace + userid, text: text.content, human: true, addressed: 'direct',
      channel: { address: { messageId: id, botId, userId: userid } } });
  });
  ctx.channel(async ({ channel: { thread, address }, text }, delivery) => {
    const { userId } = address;
    if (!userId || address.botId !== botId || thread !== namespace + userId || !wecom.allows(userId)) return 'gone';
    delivery.throwIfAborted();
    if (!ready || !client.isConnected) throw new Error('WeCom is disconnected');
    // Delayed acknowledgements and results use the durable DM address, independent of callback request IDs.
    const body = { chat_type: 1, msgtype: 'markdown' as const, markdown: { content: replyText(text) } };
    await client.sendMessage(userId, body);
    return 'sent';
  });

  authDeadline();
  try {
    client.connect();
    await startup.promise;
  } catch (error) {
    signal.removeEventListener('abort', abort);
    clearTimeout(authTimer);
    client.disconnect();
    throw error;
  }
}

const start: Provider = async ctx => {
  const configPath = ctx.wecom?.configPath;
  if (!configPath) throw new Error('WeCom is not configured');
  const credentials = await (async () => {
    try {
      await using file = await open(configPath, 'r');
      const info = await file.stat();
      if (!info.isFile() || (info.mode & 0o077) !== 0) throw new Error();
      return credentialsSchema.parse(JSON.parse(await file.readFile('utf8')));
    } catch {
      ctx.log('invalid_credentials_file');
      throw new Error('WeCom requires a private .state/wecom.json with botId and secret');
    }
  })();
  await connectWecom(ctx, credentials.botId, new WSClient({ ...credentials, logger: privateLogger,
    maxAuthFailureAttempts: 0, wsOptions: { handshakeTimeout: authTimeout } }));
};

export default start;
