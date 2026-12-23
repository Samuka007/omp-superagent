import { execFile, spawn } from 'node:child_process';
import { createInterface } from 'node:readline';
import { promisify } from 'node:util';
import { setTimeout as sleep } from 'node:timers/promises';
import { z } from 'zod';
import type { Message, Provider } from '../registry.ts';
import { acceptsFeishu, type FeishuAccess } from './config.ts';

const key = 'im.message.receive_v1';
const env = { ...process.env, LARKSUITE_CLI_NO_UPDATE_NOTIFIER: '1', LARKSUITE_CLI_NO_SKILLS_NOTIFIER: '1' };
const exec = promisify(execFile);
const identity = z.object({ appId: z.unknown().optional(), identities: z.object({ user: z.object({ openId: z.string().startsWith('ou_') }) }) });
const appIdentity = z.string().regex(/^cli_[a-zA-Z0-9]+$/);
const botIdentity = z.object({ bot: z.object({ open_id: z.string().regex(/^ou_[a-zA-Z0-9]+$/) }) });
const optionalLink = z.string().min(1).optional().catch(undefined);
const mention = z.object({ id: z.string(), key: optionalLink, name: optionalLink });
const eventSchema = z.object({
  chat_type: z.enum(['p2p', 'group']), sender_type: z.enum(['user', 'bot', 'app']), message_type: z.string().optional(),
  chat_id: z.string().startsWith('oc_'), message_id: z.string().startsWith('om_'),
  root_id: optionalLink, parent_id: optionalLink, reply_to: optionalLink, thread_id: optionalLink,
  create_time: z.unknown().optional(), mentions: z.array(z.unknown()).optional().catch(undefined),
  sender_id: z.string(), content: z.string().trim().min(1),
  message_app_link: z.url().optional().catch(undefined),
});

export function normalize(event: unknown, owner: string, access?: FeishuAccess): Message | undefined {
  const parsed = eventSchema.safeParse(event);
  if (!parsed.success) return;
  const m = parsed.data;
  const direct = m.chat_type === 'p2p';
  const human = m.sender_type === 'user';
  // No configured access means the original owner-only private-text receiver, including unbound service.
  if (!access?.config && (!direct || !human || m.sender_id !== owner || m.message_type !== 'text')) return;
  const parent = m.parent_id ?? (access?.config ? m.reply_to : undefined);
  const time = typeof m.create_time === 'string' && /^\d+$/.test(m.create_time) ? Number(m.create_time) : 0;
  const feishu: NonNullable<Message['feishu']> = {
    chatId: m.chat_id, createdAt: Number.isSafeInteger(time) ? time : 0,
  };
  if (m.root_id) feishu.rootId = m.root_id;
  if (parent) feishu.parentId = parent;
  if (m.thread_id) feishu.threadId = m.thread_id;
  const topic = m.root_id || parent || m.thread_id || m.message_id;
  const message: Message = { id: m.message_id, thread: `${m.chat_id}:${topic}`, sender: m.sender_id, text: m.content, feishu };
  if (!access?.config) return message;

  feishu.direct = direct;
  feishu.mentioned = false;
  feishu.messageId = m.message_id;
  message.human = human;
  if (m.message_app_link) message.url = m.message_app_link;
  // Mention identity comes from Feishu's metadata only; names and content are display text.
  for (const item of m.mentions ?? []) {
    const parsedMention = mention.safeParse(item);
    if (!parsedMention.success) continue;
    const { id, key, name } = parsedMention.data;
    const rendered = name ? `@${name}` : undefined;
    if (id === access.botId || id === access.appId) {
      feishu.mentioned = true;
      const token = rendered ?? key;
      if (!direct && token) feishu.botMention ??= token;
    }
    if (key && rendered) message.text = message.text.replaceAll(key, () => rendered);
  }
  return acceptsFeishu(message, access) ? message : undefined;
}

/** Wait before restarting the consumer: 1s after a run that stayed up for a minute, otherwise exponential backoff up to 60s. */
export const consumerRetry = (previous: number | undefined, ranMs: number): number =>
  previous === undefined || ranMs >= 60_000 ? 1000 : Math.min(previous * 2, 60_000);

/** With replies bound to an owner, a mismatched CLI user fails the load loudly; no ids in logs. */
export const verifyOwner = (authenticated: string, configured: string | undefined): string | undefined =>
  configured === undefined || authenticated === configured ? undefined : 'Feishu authenticated user is not the bound reply owner';

export async function resolveIdentity(read: (args: string[]) => Promise<string>, owner?: string, access?: FeishuAccess): Promise<string> {
  let status: z.infer<typeof identity>;
  try { status = identity.parse(JSON.parse(await read(['auth', 'status', '--json']))); }
  catch { throw new Error('Feishu CLI did not report an authenticated user'); }
  const authenticated = status.identities.user.openId;
  const mismatch = verifyOwner(authenticated, owner);
  if (mismatch) throw new Error(mismatch);
  if (!access) return authenticated;

  const app = appIdentity.safeParse(status.appId);
  if (!app.success) throw new Error('Feishu CLI did not report an app ID');
  let bot: z.infer<typeof botIdentity>;
  try {
    // This endpoint returns `bot` at the top level; `--format json` unwraps only `data`.
    const stdout = await read(['api', 'GET', '/open-apis/bot/v3/info', '--as', 'bot', '--format', 'ndjson']);
    bot = botIdentity.parse(JSON.parse(stdout.split('\n', 1)[0] ?? ''));
  } catch { throw new Error('Feishu CLI did not report its bot identity'); }
  access.botId = bot.bot.open_id;
  access.appId = app.data;
  return authenticated;
}

// One live consumer run: resolves on runtime abort, rejects on an actual fault, reports first readiness.
async function consume({ signal, emit, log, failed, owner, access, ready }: {
  signal: AbortSignal; emit: (message: Message) => number | null; log: (event: string) => void;
  failed: () => void; owner: string; access?: FeishuAccess; ready: () => void;
}): Promise<void> {
  const child = spawn('lark-cli', ['event', 'consume', key, '--as', 'bot'], { env, stdio: 'pipe' });
  // Unbounded consume treats stdin EOF as shutdown; keep the pipe open until abort or fault.
  const stop = () => { child.stdin.end(); child.kill('SIGTERM'); };
  signal.addEventListener('abort', stop, { once: true });
  const exited = Promise.withResolvers<void>();
  const timeout = setTimeout(() => { stop(); exited.reject(new Error('Feishu readiness timeout')); }, 45_000);
  createInterface({ input: child.stderr }).on('line', line => {
    if (line.startsWith(`[event] ready event_key=${key}`)) {
      log('ready');
      clearTimeout(timeout);
      ready();
    } else if (/warn|drop|error/i.test(line)) log('consumer.warning');
  });
  createInterface({ input: child.stdout }).on('line', line => {
    let event: unknown;
    try { event = JSON.parse(line); }
    catch { log('invalid.json'); return; }
    const message = normalize(event, owner, access);
    if (!message) return;
    try { emit(message); }
    catch { log('inbox.write_failed'); failed(); }
  });
  child.once('error', exited.reject);
  child.once('close', () => signal.aborted ? exited.resolve()
    : exited.reject(new Error('Feishu consumer exited unexpectedly')));
  try { await exited.promise; }
  finally { clearTimeout(timeout); signal.removeEventListener('abort', stop); }
}

const feishu: Provider = async ({ signal, emit, log, failed, owner, feishu, syncMembers }) => {
  const access = owner === undefined ? undefined : feishu;
  const authenticated = await resolveIdentity(async args =>
    (await exec('lark-cli', args, { env, signal, timeout: 5000 })).stdout, owner, access);
  await syncMembers?.();
  signal.throwIfAborted();
  // Load commits once the first consumer is listening; a failure before that fails the
  // load cleanly. Afterwards re-connection stays in this supervised background loop.
  const started = Promise.withResolvers<void>();
  let listening = false;
  const run = async () => {
    let retry: number | undefined;
    while (!signal.aborted) {
      const began = Date.now();
      try {
        await consume({ signal, emit, log, failed, owner: authenticated, access, ready: () => {
          if (!listening) { listening = true; started.resolve(); }
        } });
        if (!listening) started.reject(new Error('Feishu consumer stopped before ready'));
        return;
      } catch (error) {
        if (signal.aborted) return;
        if (!listening) {
          started.reject(error instanceof Error ? error : new Error('Feishu consumer failed'));
          return;
        }
        console.error('SA_ERROR feishu consumer restart');
      }
      retry = consumerRetry(retry, Date.now() - began);
      await sleep(retry, undefined, { signal }).catch(() => {});
    }
  };
  void run().catch(() => {}); // Tracked background supervision; faults are noticed above.
  await started.promise;
};

export default feishu;
