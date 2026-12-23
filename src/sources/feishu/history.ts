import type { Database } from 'bun:sqlite';
import { execFile } from 'node:child_process';
import { setTimeout as delay } from 'node:timers/promises';
import { promisify } from 'node:util';
import { z } from 'zod';
import type { Thread, Ticket } from '../../../../dsh-superagent-prototype/src/core/index.ts';
import type { Message } from '../registry.ts';
import { feishuScope, type FeishuAccess } from './config.ts';
import { normalize } from './index.ts';

type Emit = (message: Message) => number | null;
type Read = (args: string[], signal: AbortSignal) => Promise<unknown>;
type Chat = { chatId: string; direct: 0 | 1 };
type Ref = Chat & { thread: string; messageId: string; nativeId: string | null; checkedAt: number };
type Cursor = { through: number; cutoff: number; until: number | null; token: string | null };
const minute = 60_000;
const overlap = 5_000;
const pageSize = 50;
const pagesPerRound = 5;
const topicHorizon = 14 * 24 * 3600_000;
const chatId = z.string().regex(/^oc_[\w-]+$/);
const messageId = z.string().regex(/^om_[\w-]+$/);
const threadId = z.string().regex(/^omt?_[\w-]+$/);
const refSchema = z.object({ chat_id: chatId, message_id: messageId, thread_id: threadId.optional(),
  chat_type: z.string().optional(), deleted: z.boolean().optional() });
const itemSchema = refSchema.extend({
  create_time: z.string(), root_id: messageId.nullish(), parent_id: messageId.nullish(),
  msg_type: z.string().optional(), sender: z.object({
    id: z.string(), sender_type: z.string(), open_bot_id: z.string().optional(), is_agent: z.boolean().optional(),
  }),
  body: z.object({ content: z.string() }).optional(), content: z.string().optional(), mentions: z.unknown().optional(),
  message_app_link: z.unknown().optional(),
});
const envelope = z.object({ ok: z.literal(true), data: z.object({
  items: z.array(z.unknown()).optional(), has_more: z.boolean().optional(), page_token: z.string().nullish(),
}) });
const env = { ...process.env, LARKSUITE_CLI_NO_UPDATE_NOTIFIER: '1', LARKSUITE_CLI_NO_SKILLS_NOTIFIER: '1' };
const exec = promisify(execFile);
const readFeishu: Read = async (args, signal) => {
  const { stdout } = await exec('lark-cli', args, { env, signal, timeout: 15_000, killSignal: 'SIGKILL', maxBuffer: 8 * 1024 * 1024 });
  return JSON.parse(stdout);
};

function historicalTime(value: string): number {
  if (/^\d{13}$/.test(value)) return Number(value);
  // The CLI's formatted timestamps denote a whole UTC+8 minute. Use its earliest possible instant for admission.
  if (!/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}$/.test(value)) return NaN;
  const at = Date.parse(`${value.replace(' ', 'T')}:00+08:00`);
  return Number.isFinite(at) && new Date(at + 8 * 3600_000).toISOString().slice(0, 16).replace('T', ' ') === value ? at : NaN;
}

function text(item: z.infer<typeof itemSchema>): string | undefined {
  if (!item.body) return item.content;
  try {
    const body: unknown = JSON.parse(item.body.content);
    if (body && typeof body === 'object' && 'text' in body && typeof body.text === 'string') return body.text;
  } catch { /* A malformed or non-text body cannot be admitted. */ }
}

export function createHistory(db: Database, access: FeishuAccess, emit: Emit, read: Read = readFeishu, now = Date.now) {
  const { owner, since } = access;
  db.run(`CREATE TABLE IF NOT EXISTS feishu_history_activation (owner TEXT PRIMARY KEY, at INTEGER NOT NULL)`);
  db.run(`CREATE TABLE IF NOT EXISTS feishu_history_cursors (
    owner TEXT NOT NULL, chat_id TEXT NOT NULL, kind TEXT NOT NULL, ref TEXT NOT NULL, through INTEGER NOT NULL,
    cutoff INTEGER NOT NULL, until INTEGER, token TEXT, PRIMARY KEY(owner,chat_id,kind,ref))`);
  db.run(`CREATE TABLE IF NOT EXISTS feishu_history_topics (
    owner TEXT NOT NULL, chat_id TEXT NOT NULL, thread TEXT NOT NULL, native_id TEXT, checked_at INTEGER NOT NULL,
    PRIMARY KEY(owner,chat_id,thread))`);
  db.run(`CREATE TABLE IF NOT EXISTS feishu_history_active_topics (
    owner TEXT NOT NULL, chat_id TEXT NOT NULL, direct INTEGER NOT NULL, native_id TEXT NOT NULL, seen_at INTEGER NOT NULL,
    PRIMARY KEY(owner,chat_id,direct,native_id))`);
  db.run(`CREATE TABLE IF NOT EXISTS feishu_subscriptions (
    thread TEXT NOT NULL, ticket_id TEXT NOT NULL, since INTEGER NOT NULL, PRIMARY KEY(thread,ticket_id))`);
  db.run(`INSERT OR IGNORE INTO feishu_history_activation VALUES (?,?)`, [owner, now()]);
  const cutoff = Math.max(since, db.query<{ at: number }, [string]>(
    `SELECT at FROM feishu_history_activation WHERE owner=?`,
  ).get(owner)!.at);
  const directChats = db.query<{ chatId: string }, [string, number]>(`SELECT DISTINCT chat_id AS chatId
    FROM feishu_admissions WHERE owner=? AND created_at>=? AND direct=1 ORDER BY chat_id`);
  const admitted = db.query<{ thread: string }, [string, string, string, number, number]>(`SELECT thread FROM feishu_admissions
    WHERE message_id=? AND owner=? AND chat_id=? AND created_at>=? AND direct=?`);
  const alias = db.query<{ thread: string }, [string, string, string]>(`SELECT thread FROM feishu_thread_aliases
    WHERE owner=? AND chat_id=? AND alias=?`);
  const cursor = db.query<Cursor, [string, string, string, string]>(`SELECT through,cutoff,until,token FROM feishu_history_cursors
    WHERE owner=? AND chat_id=? AND kind=? AND ref=?`);
  const saveCursor = db.query(`INSERT INTO feishu_history_cursors VALUES (?,?,?,?,?,?,?,?) ON CONFLICT(owner,chat_id,kind,ref)
    DO UPDATE SET through=excluded.through, cutoff=excluded.cutoff, until=excluded.until, token=excluded.token`);
  const refs = db.query<Ref, [string, number]>(`SELECT a.chat_id AS chatId, a.direct, a.thread,
    COALESCE(MAX(CASE WHEN a.thread=a.chat_id||':'||a.message_id THEN a.message_id END), MIN(a.message_id)) AS messageId,
    COALESCE(h.native_id, (SELECT l.alias FROM feishu_thread_aliases l WHERE l.owner=a.owner AND l.chat_id=a.chat_id
      AND l.thread=a.thread AND l.alias GLOB 'omt_*' LIMIT 1)) AS nativeId, COALESCE(h.checked_at,0) AS checkedAt
    FROM feishu_admissions a JOIN domain d ON d.kind='thread' AND d.id='feishu:'||a.thread
    LEFT JOIN feishu_history_topics h ON h.owner=a.owner AND h.chat_id=a.chat_id AND h.thread=a.thread
    WHERE a.owner=? AND a.created_at>=? AND json_array_length(d.body,'$.subscriptions')>0
    GROUP BY a.chat_id,a.direct,a.thread ORDER BY checkedAt,a.thread`);
  const remember = db.query(`INSERT INTO feishu_history_topics VALUES (?,?,?,?,?) ON CONFLICT(owner,chat_id,thread)
    DO UPDATE SET native_id=COALESCE(excluded.native_id,native_id), checked_at=excluded.checked_at`);
  const seeTopic = db.query(`INSERT INTO feishu_history_active_topics VALUES (?,?,?,?,?) ON CONFLICT(owner,chat_id,direct,native_id)
    DO UPDATE SET seen_at=MAX(seen_at,excluded.seen_at)`);
  const activeTopics = db.query<{ nativeId: string }, [string, string, number]>(`SELECT native_id AS nativeId
    FROM feishu_history_active_topics WHERE owner=? AND chat_id=? AND direct=? ORDER BY native_id`);
  const pruneTopics = db.query(`DELETE FROM feishu_history_active_topics WHERE owner=? AND seen_at<?`);
  const domain = db.query<{ body: string }, [string, string]>(`SELECT body FROM domain WHERE kind=? AND id=?`);
  const subscribed = db.query<{ since: number }, [string, string]>(`SELECT since FROM feishu_subscriptions
    WHERE thread=? AND ticket_id=?`);
  const saveLegacySubscription = db.query(`INSERT OR IGNORE INTO feishu_subscriptions VALUES (?,?,?)`);

  function listening({ chatId, direct }: Chat, configured: boolean): boolean {
    const config = access.config?.();
    if (!config) return direct === 1;
    return feishuScope(config, chatId, direct === 1).listened
      && (!configured || direct === 1 || config.chats.some(chat => chat.chatId === chatId));
  }

  function sameChat(item: z.infer<typeof refSchema>, chat: Chat): boolean {
    return item.chat_id === chat.chatId && !item.deleted
      && (item.chat_type === undefined || item.chat_type === (chat.direct ? 'p2p' : 'group'));
  }

  function topicCutoff({ thread }: Ref, observedAt: number): number | undefined {
    const row = domain.get('thread', `feishu:${thread}`);
    if (!row) return;
    const topic: Thread = JSON.parse(row.body);
    const recent = observedAt - topicHorizon;
    let floor: number | undefined;
    for (const id of topic.subscriptions) {
      const row = domain.get('ticket', id);
      if (!row) continue;
      const ticket: Ticket = JSON.parse(row.body);
      if (ticket.ended?.by === 'human') continue;
      if (ticket.ended && Math.max(Date.parse(ticket.ended.at), Date.parse(topic.lastAt ?? topic.createdAt)) < recent) continue;
      const known = subscribed.get(thread, id)?.since;
      const origin = ticket.channels.some(channel => channel.source === 'feishu' && channel.thread === thread);
      const at = known ?? (origin ? Date.parse(ticket.createdAt) : observedAt);
      if (!Number.isFinite(at)) continue;
      if (known === undefined) saveLegacySubscription.run(thread, id, at);
      // One catch-up trigger fans out to all eligible subscribers, including the most recent one.
      floor = Math.max(floor ?? cutoff, at);
    }
    return floor;
  }

  async function request(path: string, params: object, signal: AbortSignal) {
    let output: unknown;
    const args = ['api', 'GET', `/open-apis/im/v1/messages${path}`, '--as', 'bot', '--params', JSON.stringify(params)];
    try { output = await read(args, signal); }
    catch { return; }
    if (signal.aborted) return;
    const response = envelope.safeParse(output);
    if (response.success) return response.data.data;
  }

  /** Resolves native thread ids for roots without one; false when the lookup itself failed, leaving probe state untouched. */
  async function probe(topics: Ref[], at: number, signal: AbortSignal): Promise<boolean> {
    const missing = topics.filter(ref => !ref.nativeId && listening(ref, false)).slice(0, pageSize);
    if (!missing.length) return true;
    const data = await request('/mget', { message_ids: missing.map(ref => ref.messageId) }, signal);
    if (signal.aborted) return true;
    if (!data) return false;
    const pending = new Map(missing.map((ref): [string, Ref] => [ref.messageId, ref]));
    for (const value of data.items ?? []) {
      const parsed = refSchema.safeParse(value);
      if (!parsed.success) continue;
      const item = parsed.data;
      const ref = pending.get(item.message_id);
      if (!ref || !sameChat(item, ref)) continue;
      ref.nativeId = item.thread_id ?? null;
    }
    for (const ref of missing) {
      if (listening(ref, false) && topicCutoff(ref, now()) !== undefined) {
        remember.run(owner, ref.chatId, ref.thread, ref.nativeId, at);
      }
    }
    return true;
  }

  async function scan(chat: Chat, at: number, floor: number, signal: AbortSignal, nativeId?: string, topic?: Ref): Promise<boolean> {
    const id = nativeId ?? chat.chatId;
    const container = nativeId ? 'thread' : 'chat';
    const kind = nativeId ? (chat.direct ? 'thread' : 'group-thread') : (chat.direct ? 'chat' : 'group');
    const state = cursor.get(owner, chat.chatId, kind, id);
    const through = Math.max(floor, state?.through ?? floor);
    const resume = state?.cutoff === floor ? state : undefined;
    const until = resume?.until ?? Math.floor(at / 1000) * 1000;
    if (until <= through) return true;
    const from = Math.max(floor, through - overlap);
    let token = resume?.token ?? null;
    const seen = new Set<string>();
    const current = () => !signal.aborted && listening(chat, !topic) && (!topic || topicCutoff(topic, now()) === floor);
    for (let i = 0; i < pagesPerRound && current(); ++i) {
      if (token) seen.add(token);
      const data = await request('', { container_id_type: container, container_id: id, page_size: pageSize,
        sort_type: 'ByCreateTimeAsc', start_time: String(Math.floor(from / 1000)),
        end_time: String(Math.ceil(until / 1000)), ...(token ? { page_token: token } : {}) }, signal);
      if (!current()) return true;
      if (!data || data.has_more === undefined) return false;
      if (data.has_more && (data.items === undefined || !data.page_token || seen.has(data.page_token))) {
        // An invalid token chain cannot be resumed. Retry the same time range without advancing its watermark.
        saveCursor.run(owner, chat.chatId, kind, id, through, floor, until, null);
        return false;
      }
      for (const value of data.items ?? []) {
        const parsed = itemSchema.safeParse(value);
        if (!parsed.success) continue;
        const item = parsed.data;
        if (!sameChat(item, chat) || (nativeId && item.thread_id && item.thread_id !== nativeId)) continue;
        const received = historicalTime(item.create_time);
        // Exact timestamps use the short overlap; a minute-only row must not straddle the hard admission cutoff.
        if (!(received >= floor && received < until)) continue;
        const imprecise = item.create_time.includes(' ');
        const earliest = imprecise ? Math.floor(from / minute) * minute : from;
        if (received < earliest) continue;
        const link = item.root_id ?? item.parent_id;
        const seenTopic = item.thread_id ?? nativeId;
        if (seenTopic) seeTopic.run(owner, chat.chatId, chat.direct, seenTopic, received);
        if (!nativeId && item.thread_id) {
          const canonical = admitted.get(item.message_id, owner, chat.chatId, since, chat.direct)?.thread
            ?? (link && admitted.get(link, owner, chat.chatId, since, chat.direct)?.thread);
          if (canonical) remember.run(owner, chat.chatId, canonical, item.thread_id, at);
          if (link && link !== item.message_id) continue; // Native topic replies have their own recovery cursor.
        }
        if ((item.msg_type && item.msg_type !== 'text') || item.message_id === topic?.messageId) continue;
        // A conflicting known root or parent is not a reply on the requested subscription.
        if (topic && [item.root_id, item.parent_id].some(link => {
          const linked = link && alias.get(owner, chat.chatId, link);
          return linked && linked.thread !== topic.thread;
        })) continue;
        const canonicalRoot = topic?.thread.slice(chat.chatId.length + 1);
        const { id: sender, open_bot_id: botId, sender_type: senderType, is_agent: agent } = item.sender;
        if (sender === access.appId || sender === access.botId || (botId && botId === access.botId)) continue;
        const bot = senderType !== 'user' || agent === true;
        const message = normalize({ message_id: item.message_id, chat_id: chat.chatId, chat_type: chat.direct ? 'p2p' : 'group',
          message_type: item.msg_type, content: text(item), sender_id: bot ? botId ?? sender : sender,
          sender_type: bot ? 'bot' : 'user', mentions: item.mentions, create_time: String(received),
          root_id: item.root_id ?? (messageId.safeParse(canonicalRoot).success ? canonicalRoot : undefined)
            ?? (!nativeId && item.thread_id ? item.message_id : undefined),
          parent_id: item.parent_id ?? undefined, thread_id: item.thread_id ?? nativeId,
          message_app_link: item.message_app_link }, owner, access);
        if (!message) continue;
        try { emit(message); }
        catch { return false; }
        if (!current()) return true;
      }
      if (!current()) return true;
      if (!data.has_more) {
        saveCursor.run(owner, chat.chatId, kind, id, until, floor, null, null);
        return true;
      }
      // Persist the first unread page with its original bounds, even if the next request fails or scope changes.
      token = data.page_token!;
      saveCursor.run(owner, chat.chatId, kind, id, through, floor, until, token);
    }
    return true;
  }

  return async function round(signal: AbortSignal): Promise<boolean> {
    const at = now();
    const known = new Set(directChats.all(owner, since).map(row => row.chatId));
    const chats = new Map<string, Chat['direct']>();
    for (const { chatId } of access.config?.().chats ?? []) if (!known.has(chatId)) chats.set(chatId, 0);
    for (const chat of known) chats.set(chat, 1);
    const floors = new Map<string, number>();
    let ok = true;
    for (const [id, direct] of chats) {
      if (signal.aborted) return ok;
      const chat = { chatId: id, direct };
      if (!chatId.safeParse(id).success || !listening(chat, true)) continue;
      const group = direct ? undefined : cursor.get(owner, id, 'group', id);
      const floor = direct ? cutoff : Math.max(since, group?.cutoff ?? now());
      if (!direct && !group) saveCursor.run(owner, id, 'group', id, floor, floor, null, null);
      if (!await scan(chat, at, floor, signal)) ok = false;
      else if (!cursor.get(owner, id, direct ? 'chat' : 'group', id)?.until) floors.set(id, floor);
    }
    if (signal.aborted) return ok;
    const topics = refs.all(owner, since).filter(ref => chatId.safeParse(ref.chatId).success && messageId.safeParse(ref.messageId).success
      && listening(ref, false) && topicCutoff(ref, at) !== undefined);
    if (!await probe(topics, at, signal)) ok = false;
    const followed = new Set<string>();
    for (const ref of topics) {
      if (signal.aborted) return ok;
      const nativeId = ref.nativeId;
      if (!nativeId || !threadId.safeParse(nativeId).success) continue;
      followed.add(`${ref.direct}:${ref.chatId}:${nativeId}`);
      const floor = topicCutoff(ref, at);
      if (floor !== undefined && !await scan(ref, at, floor, signal, nativeId, ref)) ok = false;
    }
    if (signal.aborted) return ok;
    pruneTopics.run(owner, at - topicHorizon);
    for (const [id, floor] of floors) {
      const direct = chats.get(id)!;
      const chat = { chatId: id, direct };
      if (!listening(chat, true)) continue;
      for (const { nativeId } of activeTopics.all(owner, id, direct)) {
        if (signal.aborted) return ok;
        if (!followed.has(`${direct}:${id}:${nativeId}`) && !await scan(chat, at, floor, signal, nativeId)) ok = false;
      }
    }
    return ok;
  };
}

export async function startHistory(db: Database, policy: FeishuAccess, emit: Emit, signal: AbortSignal,
  read: Read = readFeishu, now = Date.now): Promise<void> {
  if (signal.aborted) return;
  const round = createHistory(db, policy, emit, read, now);
  let healthy = true;
  while (!signal.aborted) {
    const ok = await round(signal);
    if (!signal.aborted && healthy && !ok) console.error('SA_ERROR feishu history_failed');
    healthy = ok;
    if (!signal.aborted) await delay(minute, undefined, { signal }).catch(() => {});
  }
}
