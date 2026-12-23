import { Database } from 'bun:sqlite';
import { expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { Ticket, Thread } from '../../../../dsh-superagent-prototype/src/core/index.ts';
import { feishuConfig, type FeishuAccess } from '../../../src/sources/feishu/config.ts';
import { createHistory, startHistory } from '../../../src/sources/feishu/history.ts';
import { delivery } from '../../../src/sources/feishu/delivery.ts';
import type { Message } from '../../../src/sources/registry.ts';
import { storage } from '../../../src/infra/store.ts';

const OWNER = 'ou_owner';
const ALICE = 'ou_alice';
const BOB = 'ou_bob';
const BOT = 'ou_bot';
const APP = 'cli_bot';
const CHAT = 'oc_chat';
const GROUP = 'oc_team';
const T0 = 1_770_000_000_000; // Minute-aligned epoch instant; the first activation in every scenario.
const HOUR = 3_600_000;
const policy = { owner: OWNER, since: T0 - HOUR };
const iso = (at: number) => new Date(at).toISOString();
const minuteText = (at: number) => new Date(at + 8 * HOUR).toISOString().slice(0, 16).replace('T', ' ');
const seconds = (at: number) => String(Math.floor(at / 1000));
const aborted = () => new AbortController().signal;

function world(db: Database, access: FeishuAccess = policy) {
  const { repo } = storage(db);
  const d = delivery(db, access, async () => ({ messageId: 'om_never' }));
  const admit = (id: string, createdAt: number, chatId = CHAT, sender = OWNER) => {
    const message: Message = { id: `om_${id}`, sender, thread: `${chatId}:om_${id}`, text: 'hi',
      feishu: { chatId, createdAt, ...(chatId === GROUP ? { direct: false } : {}) } };
    d.admit(d.resolve(message));
  };
  const ticket = (id: string, thread: string, createdAt: number): Ticket => ({
    id, title: 'T', decisionId: 'd1',
    mandate: { strength: 'explicit', policyVersion: 'v', basis: { via: 'addressed', addressed: 'direct' },
      actor: { source: 'feishu', id: OWNER }, scope: 'dm' },
    channels: [{ source: 'feishu', thread, address: { messageId: 'om_x' } }],
    assignments: [], inputs: [], undelivered: [], createdAt: iso(createdAt), updatedAt: iso(createdAt),
    origin: { triggerId: 'tr1', triggerIds: ['tr1'] },
  });
  const saveTicket = (ticket: Ticket) =>
    db.run(`INSERT INTO domain VALUES ('ticket',?,?)`, [ticket.id, JSON.stringify(ticket)]);
  const subscribe = (thread: string, subscription: string) => {
    const row: Thread = { key: `feishu:${thread}`, ref: { source: 'feishu', id: thread }, createdAt: iso(T0),
      subscriptions: [subscription], correlated: [], pending: [], meta: {} };
    repo.threads.save(row);
    return row;
  };
  return { repo, admit, ticket, saveTicket, subscribe };
}

const item = (id: string, create: number | string, extra: Record<string, unknown> = {}) => ({
  message_id: `om_${id}`, chat_id: CHAT, chat_type: 'p2p', create_time: typeof create === 'string' ? create : String(create),
  msg_type: 'text', sender: { id: OWNER, sender_type: 'user' }, body: { content: JSON.stringify({ text: id }) }, ...extra,
});
const groupItem = (id: string, create: number, extra: Record<string, unknown> = {}) =>
  item(id, create, { chat_id: GROUP, chat_type: 'group', sender: { id: ALICE, sender_type: 'user' }, ...extra });
const page = (items: unknown[], more: Partial<{ has_more: boolean; page_token: string }> = {}) =>
  ({ ok: true, data: { items, has_more: false, ...more } });

function emitter() {
  const seen = new Set<string>();
  const messages: Message[] = [];
  return {
    messages,
    emit(message: Message): number | null {
      if (seen.has(message.id)) return null;
      seen.add(message.id);
      messages.push(message);
      return messages.length;
    },
  };
}

function reader(handle: (call: { path: string; params: Record<string, unknown> }, n: number) => unknown) {
  const calls: { path: string; params: Record<string, unknown> }[] = [];
  const read = async (args: string[]) => {
    const call = { path: args[2]!, params: JSON.parse(args[6]!) as Record<string, unknown> };
    calls.push(call);
    return handle(call, calls.length);
  };
  return { calls, read };
}

test('pages bounded rounds in order, resumes page tokens, and resumes after restart without re-reading settled ranges', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'history-'));
  try {
    using db = new Database(join(dir, 'history.sqlite'));
    const { admit } = world(db);
    admit('m1', T0 + 1_000);
    admit('m2', T0 + 2_000);
    let clock = T0;
    const now = () => clock;
    const { calls, read } = reader((call, n) => {
      if (n === 1) return page([item('m1', T0 + 1_000)], { has_more: true, page_token: 'p2' });
      if (n === 2) return page([item('m2', T0 + 2_000)]);
      if (n === 3) return page([item('m2', T0 + 116_000)]);
      if (n <= 8) return page([], { has_more: true, page_token: `p${n - 1}` });
      if (n === 9) return page([item('m4', T0 + 355_000)]);
      return page([]);
    });
    const out = emitter();
    const history = createHistory(db, policy, out.emit, read, now);
    clock = T0 + 120_000;
    expect(await history(aborted())).toBe(true);
    expect(out.messages.map(m => m.id)).toEqual(['om_m1', 'om_m2']);
    expect(calls[0]!.path).toBe('/open-apis/im/v1/messages');
    expect(calls[0]!.params).toMatchObject({ container_id_type: 'chat', container_id: CHAT, sort_type: 'ByCreateTimeAsc',
      start_time: seconds(T0), end_time: seconds(T0 + 120_000) });
    clock = T0 + 240_000;
    expect(await history(aborted())).toBe(true);
    expect(out.messages).toHaveLength(2); // Overlap re-fetch deduplicates through the inbox.
    expect(calls[2]!.params).toMatchObject({ start_time: seconds(T0 + 115_000), end_time: seconds(T0 + 240_000) });
    clock = T0 + 360_000;
    expect(await history(aborted())).toBe(true);
    expect(out.messages).toHaveLength(2); // Five-page bound stops mid-range with a saved token.
    clock = T0 + 480_000;
    expect(await history(aborted())).toBe(true);
    expect(calls[8]!.params).toMatchObject({ page_token: 'p7' }); // Saved token resumes exactly.
    expect(out.messages.map(m => m.id)).toEqual(['om_m1', 'om_m2', 'om_m4']);

    using restarted = new Database(join(dir, 'history.sqlite'));
    const { read: read2, calls: calls2 } = reader(() => page([]));
    expect(await createHistory(restarted, policy, () => null, read2, now)(aborted())).toBe(true);
    expect(calls2[0]!.params).toMatchObject({ start_time: seconds(T0 + 355_000), end_time: seconds(T0 + 480_000) });
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('a failed page does not advance the cursor and the next round repeats the same range', async () => {
  using db = new Database(':memory:');
  world(db).admit('m1', T0 + 1_000);
  let clock = T0;
  const now = () => clock;
  const { calls, read } = reader((call, n) => (n === 1 ? { ok: false, error: { code: 500 } } : page([item('m1', T0 + 1_000)])));
  const out = emitter();
  const history = createHistory(db, policy, out.emit, read, now);
  clock = T0 + 60_000;
  expect(await history(aborted())).toBe(false);
  clock = T0 + 120_000;
  expect(await history(aborted())).toBe(true);
  expect(out.messages.map(m => m.id)).toEqual(['om_m1']);
  expect(calls).toHaveLength(2);
  expect(calls[0]!.params.start_time).toBe(seconds(T0));
  expect(calls[1]!.params.start_time).toBe(seconds(T0)); // Unchanged: the failure never moved the watermark.
});

test('only the owner-admitted chat is scanned, and bots, strangers, non-text and foreign rows are dropped', async () => {
  using db = new Database(':memory:');
  world(db).admit('m1', T0 + 6_000);
  const { calls, read } = reader(() => page([
    item('bot', T0 + 1_000, { sender: { id: 'app_bot', sender_type: 'app', is_agent: true } }),
    item('stranger', T0 + 2_000, { sender: { id: 'ou_other', sender_type: 'user' } }),
    item('pic', T0 + 3_000, { msg_type: 'image' }),
    item('gone', T0 + 4_000, { deleted: true }),
    item('elsewhere', T0 + 5_000, { chat_id: 'oc_other' }),
    item('m1', T0 + 6_000),
  ]));
  const out = emitter();
  let clock = T0;
  const history = createHistory(db, policy, out.emit, read, () => clock);
  clock = T0 + 120_000;
  expect(await history(aborted())).toBe(true);
  expect(out.messages).toHaveLength(1);
  expect(out.messages[0]).toMatchObject({ id: 'om_m1', sender: OWNER, thread: `${CHAT}:om_m1`, text: 'm1',
    feishu: { chatId: CHAT, createdAt: T0 + 6_000 } });
  expect(calls).toHaveLength(1);
  expect(calls[0]!.params.container_id).toBe(CHAT);
});

test('first activation bounds catch-up conservatively for exact and whole-minute timestamps', async () => {
  using db = new Database(':memory:');
  world(db).admit('e2', T0 + 1_000);
  const { calls, read } = reader(() => page([
    item('e1', T0 - 1_000), // After `since`, but before first activation: never historical.
    item('i1', minuteText(T0 - 60_000)), // Whole minute entirely before activation.
    item('i2', minuteText(T0)), // Minute starting at activation: admitted at its earliest instant.
    item('e2', T0 + 1_000),
    item('g1', 'not a time'),
  ]));
  const out = emitter();
  let clock = T0;
  const history = createHistory(db, policy, out.emit, read, () => clock);
  clock = T0 + 60_000;
  expect(await history(aborted())).toBe(true);
  expect(out.messages.map(m => m.id)).toEqual(['om_i2', 'om_e2']);
  expect(out.messages[0]!.feishu!.createdAt).toBe(T0);
  expect(calls).toHaveLength(1);
});

test('subscribed topics catch up from the subscription floor through the resolved native thread id', async () => {
  using db = new Database(':memory:');
  const { admit, saveTicket, subscribe, ticket } = world(db);
  admit('r', T0 + 1_000);
  admit('q', T0 + 1_000);
  subscribe(`${CHAT}:om_r`, 't1');
  subscribe(`${CHAT}:om_q`, 't2');
  saveTicket(ticket('t1', `${CHAT}:om_r`, T0 + 30_000));
  saveTicket(ticket('t2', `${CHAT}:om_q`, T0 + 30_000));
  const { calls, read } = reader(call => {
    if (call.path.endsWith('/mget')) {
      return page([
        item('r', T0 + 1_000, { thread_id: 'omt_r' }),
        { message_id: 'om_q', chat_id: CHAT, chat_type: 'p2p', deleted: false }, // No thread yet.
      ]);
    }
    if (call.params.container_id_type === 'thread') {
      return page([
        item('r', T0 + 1_000, { thread_id: 'omt_r' }), // The root itself is never a reply.
        item('old', T0 + 20_000, { root_id: 'om_r', thread_id: 'omt_r' }), // Before the subscription floor.
        item('new', T0 + 40_000, { root_id: 'om_r', thread_id: 'omt_r' }),
      ]);
    }
    return page([]);
  });
  const out = emitter();
  let clock = T0;
  const history = createHistory(db, policy, out.emit, read, () => clock);
  clock = T0 + 120_000;
  expect(await history(aborted())).toBe(true);
  expect(out.messages.map(m => m.id)).toEqual(['om_new']);
  expect(out.messages[0]).toMatchObject({ thread: `${CHAT}:om_r`, feishu: { chatId: CHAT, threadId: 'omt_r' } });
  expect(calls.map(c => c.params.container_id_type ?? 'mget')).toEqual(['chat', 'mget', 'thread']);
  const topic = calls[2]!;
  expect(topic.params).toMatchObject({ container_id: 'omt_r', sort_type: 'ByCreateTimeAsc',
    start_time: seconds(T0 + 30_000), end_time: seconds(T0 + 120_000) });
  expect(db.query<{ native_id: string | null }, [string]>(`SELECT native_id FROM feishu_history_topics WHERE thread=?`)
    .get(`${CHAT}:om_r`)!.native_id).toBe('omt_r');
});

test('a subscribed root without a native thread id stays quiet instead of erroring', async () => {
  using db = new Database(':memory:');
  const { admit, saveTicket, subscribe, ticket } = world(db);
  admit('q', T0 + 1_000);
  subscribe(`${CHAT}:om_q`, 't1');
  saveTicket(ticket('t1', `${CHAT}:om_q`, T0 + 30_000));
  const { calls, read } = reader(call => call.path.endsWith('/mget')
    ? page([{ message_id: 'om_q', chat_id: CHAT, chat_type: 'p2p', deleted: false }])
    : page([]));
  const out = emitter();
  let clock = T0;
  const history = createHistory(db, policy, out.emit, read, () => clock);
  clock = T0 + 120_000;
  expect(await history(aborted())).toBe(true);
  expect(out.messages).toHaveLength(0);
  expect(calls.map(c => c.params.container_id_type ?? 'mget')).toEqual(['chat', 'mget']); // No thread read, no error spam.
});

test('a subscription added mid-scan stops the topic page and late replies wait for the next round', async () => {
  using db = new Database(':memory:');
  const { admit, repo, saveTicket, subscribe, ticket } = world(db);
  admit('r2', T0 + 1_000);
  const threadRow = subscribe(`${CHAT}:om_r2`, 't1');
  saveTicket(ticket('t1', `${CHAT}:om_r2`, T0 + 30_000));
  let clock = T0;
  const { calls, read } = reader((call, n) => {
    if (call.params.container_id_type === 'thread' && n === 3) {
      saveTicket(ticket('t2', `${CHAT}:om_other`, T0 + 150_000));
      repo.threads.save({ ...threadRow, subscriptions: ['t1', 't2'] });
      return page([], { has_more: true, page_token: 'tp2' });
    }
    if (call.params.container_id_type === 'thread') {
      return n === 5 ? page([item('late', T0 + 130_000, { root_id: 'om_r2', thread_id: 'omt_r2' })]) : page([]);
    }
    return call.path.endsWith('/mget') ? page([item('r2', T0 + 1_000, { thread_id: 'omt_r2' })]) : page([]);
  });
  const out = emitter();
  const history = createHistory(db, policy, out.emit, read, () => clock);
  clock = T0 + 120_000;
  expect(await history(aborted())).toBe(true);
  expect(out.messages).toHaveLength(0); // Page two never ran for the changed floor.
  expect(calls.filter(c => c.params.container_id_type === 'thread')).toHaveLength(1);
  clock = T0 + 240_000;
  expect(await history(aborted())).toBe(true);
  expect(out.messages.map(m => m.id)).toEqual(['om_late']); // The mid-scan subscriber only sees replies after its floor.
  expect(calls[4]!.params).toMatchObject({ container_id: 'omt_r2', start_time: seconds(T0 + 120_000) });
});

test('multi-page topic scans stay chronological across pages', async () => {
  using db = new Database(':memory:');
  const { admit, saveTicket, subscribe, ticket } = world(db);
  admit('r3', T0 + 1_000);
  subscribe(`${CHAT}:om_r3`, 't1');
  saveTicket(ticket('t1', `${CHAT}:om_r3`, T0 + 30_000));
  const reply = (n: number) => item(`r3_${n}`, T0 + 40_000 + n * 1_000, { root_id: 'om_r3', thread_id: 'omt_r3' });
  const { calls, read } = reader(call => {
    if (call.path.endsWith('/mget')) return page([item('r3', T0 + 1_000, { thread_id: 'omt_r3' })]);
    if (call.params.container_id_type === 'thread') {
      return call.params.page_token === 'r3b'
        ? page([reply(4), reply(5), reply(6)])
        : page([reply(1), reply(2), reply(3)], { has_more: true, page_token: 'r3b' });
    }
    return page([]);
  });
  const out = emitter();
  let clock = T0;
  const history = createHistory(db, policy, out.emit, read, () => clock);
  clock = T0 + 120_000;
  expect(await history(aborted())).toBe(true);
  expect(out.messages.map(m => m.id))
    .toEqual(['om_r3_1', 'om_r3_2', 'om_r3_3', 'om_r3_4', 'om_r3_5', 'om_r3_6']);
  const topicCalls = calls.filter(c => c.params.container_id_type === 'thread');
  expect(topicCalls).toHaveLength(2);
  for (const call of topicCalls) expect(call.params.sort_type).toBe('ByCreateTimeAsc');
  expect(topicCalls[1]!.params).toMatchObject({ container_id: 'omt_r3', page_token: 'r3b' });
});

test('a failed root probe marks the round unhealthy and retries without advancing probe state', async () => {
  using db = new Database(':memory:');
  const { admit, saveTicket, subscribe, ticket } = world(db);
  admit('q2', T0 + 1_000);
  subscribe(`${CHAT}:om_q2`, 't1');
  saveTicket(ticket('t1', `${CHAT}:om_q2`, T0 + 30_000));
  let clock = T0;
  const { calls, read } = reader((call, n) => {
    if (n === 2) return { ok: false, error: { code: 500 } }; // The first mget fails.
    if (call.path.endsWith('/mget')) return page([item('q2', T0 + 1_000, { thread_id: 'omt_q2' })]);
    return page([]);
  });
  const out = emitter();
  const history = createHistory(db, policy, out.emit, read, () => clock);
  clock = T0 + 60_000;
  expect(await history(aborted())).toBe(false);
  expect(db.query('SELECT 1 FROM feishu_history_topics WHERE thread=?').get(`${CHAT}:om_q2`)).toBeNull();
  clock = T0 + 120_000;
  expect(await history(aborted())).toBe(true);
  expect(out.messages).toHaveLength(0);
  expect(calls.map(c => c.params.container_id_type ?? 'mget')).toEqual(['chat', 'mget', 'chat', 'mget', 'thread']);
});

test('config switches seed a group without replay and resume its interrupted page with the original bounds', async () => {
  using db = new Database(':memory:');
  let config = feishuConfig.parse({ otherChats: 'mentions', allowed: [{ id: OWNER }, { id: ALICE }] });
  const access: FeishuAccess = { ...policy, botId: BOT, appId: APP, config: () => config };
  const { admit } = world(db, access);
  admit('dm', T0 + 1_000);
  admit('groupLive', T0 + 1_000, GROUP, ALICE);
  let clock = T0;
  const enabledAt = T0 + 120_500;
  const configured = [{ chatId: GROUP, listen: 'mentions' as const }];
  const { calls, read } = reader((call, n) => {
    if (call.params.container_id === CHAT) return page([item('dm', T0 + 1_000)]);
    if (!call.params.page_token) return page([
      groupItem('preEnable', enabledAt - 100, { mentions: [{ id: BOT }] }),
      groupItem('directImpostor', enabledAt + 500, { chat_type: 'p2p' }),
      groupItem('mention', enabledAt + 1_000, { mentions: [{ id: BOT, key: 'mention', name: 'Helper' }] }),
    ], { has_more: true, page_token: 'groupNext' });
    if (n === 3) config = feishuConfig.parse({ ...config, chats: [] });
    return page([groupItem('next', enabledAt + 2_000)]);
  });
  const out = emitter();
  const history = createHistory(db, access, out.emit, read, () => clock);
  clock = T0 + 60_000;
  await history(aborted());
  expect(calls.map(call => call.params.container_id)).toEqual([CHAT]); // Other groups do not get room scans.

  config = feishuConfig.parse({ ...config, directMessages: false, chats: configured });
  clock = enabledAt;
  await history(aborted());
  expect(calls).toHaveLength(1); // The new group starts at first observation; the disabled DM stays quiet.
  clock = T0 + 180_000;
  await history(aborted());
  expect(out.messages.map(message => message.id)).toEqual(['om_dm', 'om_mention']);
  expect(out.messages[1]).toMatchObject({ sender: ALICE, text: '@Helper', feishu: { direct: false, mentioned: true } });

  clock = T0 + 240_000;
  await history(aborted());
  expect(calls).toHaveLength(3); // Removed mid-page, and otherChats does not keep room history enabled.
  config = feishuConfig.parse({ ...config, chats: configured });
  await history(aborted());
  expect(calls[3]!.params).toMatchObject({
    container_id: GROUP, page_token: 'groupNext', start_time: seconds(enabledAt), end_time: seconds(T0 + 180_000),
  });
  expect(out.messages.map(message => message.id)).toEqual(['om_dm', 'om_mention', 'om_next']);
});

test('a configured room recovers a mention inside a native topic without requiring an existing ticket', async () => {
  using db = new Database(':memory:');
  const config = feishuConfig.parse({ chats: [{ chatId: GROUP, listen: 'mentions' }] });
  const access: FeishuAccess = { ...policy, config: () => config, botId: BOT, appId: APP };
  world(db, access);
  let clock = T0;
  const { calls, read } = reader(call => call.params.container_id_type === 'chat'
    ? page([groupItem('root', T0 + 5_000, { thread_id: 'omt_root' })])
    : page([
      groupItem('earlier', T0 - 1_000, { thread_id: 'omt_root', root_id: 'om_root', mentions: [{ id: APP }] }),
      groupItem('mentioned', T0 + 7_000, { thread_id: 'omt_root', root_id: 'om_root', mentions: [{ id: APP }] }),
      groupItem('spoof', T0 + 9_000, { thread_id: 'omt_root', root_id: 'om_root', content: '@Helper please', body: undefined }),
    ]));
  const out = emitter();
  const history = createHistory(db, access, out.emit, read, () => clock);
  await history(aborted());
  clock = T0 + 60_000;
  await history(aborted());
  expect(calls.map(call => call.params.container_id)).toEqual([GROUP, 'omt_root']);
  expect(out.messages.map(message => [message.id, message.thread, message.feishu?.mentioned])).toEqual([
    ['om_root', `${GROUP}:om_root`, false],
    ['om_mentioned', `${GROUP}:om_root`, true],
    ['om_spoof', `${GROUP}:om_root`, false],
  ]);
});

test('a subscribed group topic catches up human follow-ups without attributing them to its requester', async () => {
  using db = new Database(':memory:');
  let config = feishuConfig.parse({ otherChats: 'mentions', allowed: [{ id: ALICE }],
    bots: [{ id: BOT }, { id: APP }, { id: 'cli_otherbot' }] });
  const access: FeishuAccess = { ...policy, config: () => config, botId: BOT, appId: APP };
  const { admit, saveTicket, subscribe, ticket } = world(db, access);
  const thread = `${GROUP}:om_root`;
  admit('root', T0 + 1_000, GROUP, ALICE);
  admit('unrelated', T0 + 2_000, GROUP, ALICE);
  subscribe(thread, 't1');
  const requester = ticket('t1', thread, T0 + 30_000);
  saveTicket({ ...requester, mandate: { ...requester.mandate, actor: { source: 'feishu', id: ALICE } } });
  let clock = T0;
  const { calls, read } = reader(call => call.path.endsWith('/mget')
    ? page([groupItem('root', T0 + 1_000, { thread_id: 'omt_root' })])
    : page([
      groupItem('root', T0 + 32_000, { thread_id: 'omt_root' }),
      groupItem('old', T0 + 20_000, { thread_id: 'omt_root', root_id: 'om_root' }),
      groupItem('reply', T0 + 40_000, { sender: { id: BOB, sender_type: 'user' } }),
      groupItem('deleted', T0 + 41_000, { deleted: true }),
      groupItem('selfBot', T0 + 42_000, { sender: { id: BOT, sender_type: 'bot' } }),
      groupItem('selfApp', T0 + 43_000, { sender: { id: APP, sender_type: 'app' } }),
      groupItem('foreign', T0 + 44_000, { thread_id: 'omt_foreign', root_id: 'om_foreign' }),
      groupItem('crossed', T0 + 45_000, { thread_id: 'omt_root', root_id: 'om_unrelated' }),
      groupItem('alice', T0 + 46_000, { root_id: 'om_root', thread_id: 'omt_root' }),
      groupItem('otherBot', T0 + 47_000, { sender: { id: 'cli_otherbot', sender_type: 'app' } }),
    ]));
  const out = emitter();
  const history = createHistory(db, access, out.emit, read, () => clock);
  clock = T0 + 60_000;
  await history(aborted());
  expect(calls.map(call => call.params.container_id_type ?? 'mget')).toEqual(['mget', 'thread']);
  expect(calls[1]!.params).toMatchObject({ container_id: 'omt_root', start_time: seconds(T0 + 30_000) });
  expect(out.messages.map(message => [message.id, message.sender, message.thread, message.human, message.feishu?.mentioned])).toEqual([
    ['om_reply', BOB, thread, true, false],
    ['om_alice', ALICE, thread, true, false],
    ['om_otherBot', 'cli_otherbot', thread, false, false],
  ]);
  config = feishuConfig.parse({ ...config, otherChats: 'none' });
  clock = T0 + 120_000;
  await history(aborted());
  expect(calls).toHaveLength(2); // A saved group subscription cannot reopen a group the source no longer listens to.
});

test('history resolves on abort and never reads when already aborted', async () => {
  using db = new Database(':memory:');
  world(db);
  const stopped = new AbortController();
  stopped.abort();
  let unused = 0;
  await startHistory(db, policy, () => {
    ++unused;
    return null;
  }, stopped.signal, async () => {
    throw new Error('must not read');
  });
  expect(unused).toBe(0);

  using live = new Database(':memory:');
  world(live).admit('m1', T0 + 1_000);
  const controller = new AbortController();
  let rounds = 0;
  const read = async () => {
    if (++rounds === 1) controller.abort();
    return page([]);
  };
  // The activation instant itself never scans; the first live round must move one tick past it.
  let ticks = 0;
  await startHistory(live, policy, () => null, controller.signal, read, () => (ticks++ === 0 ? T0 : T0 + 60_000));
  expect(rounds).toBe(1);
});
