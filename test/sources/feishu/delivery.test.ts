import { Database } from 'bun:sqlite';
import { expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { OutboundMessage } from '../../../../dsh-superagent-prototype/src/core/index.ts';
import { feishuConfig, type FeishuAccess } from '../../../src/sources/feishu/config.ts';
import { delivery, type Delivery } from '../../../src/sources/feishu/delivery.ts';
import { FeishuReplyError } from '../../../src/sources/feishu/reply.ts';
import type { Message } from '../../../src/sources/registry.ts';

const owner = 'ou_owner';
const chat = 'oc_chat1';
const since = 1_000;
const policy = { owner, since };
const inbound = (id: string, meta: Message['feishu'], sender = owner): Message =>
  ({ id, sender, thread: `${chat}:${id}`, text: '概括这条消息', ...(meta ? { feishu: meta } : {}) });
const draft = (id: string, messageId: string, thread: string, source = 'feishu'): OutboundMessage =>
  ({ id, channel: { source, thread, address: { messageId } }, text: '已概括', kind: 'reply', ticketId: 'ticket1' });
const admittedWith = (d: Delivery, message: Message) => {
  const resolved = d.resolve(message);
  d.admit(resolved);
  return resolved;
};

test('ignores messages without verified Feishu metadata, before opt-in, or from another sender', () => {
  using db = new Database(':memory:');
  const d = delivery(db, policy, async () => ({ messageId: 'om_never' }));
  for (const message of [
    inbound('om_1', undefined),
    { id: 'om_2', sender: owner, thread: 'x', text: 'hi', feishu: { chatId: chat, createdAt: since - 1 } },
    inbound('om_3', { chatId: chat, createdAt: since }, 'ou_stranger'),
  ]) {
    expect(d.resolve(message)).toBe(message);
    d.admit(d.resolve(message));
  }
  d.enqueue(draft('f'.repeat(32), 'om_1', `${chat}:om_1`));
  expect(d.status('f'.repeat(32))).toBeUndefined();
});

test('delivers the exact queued text and id once, across restarts', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'delivery-'));
  const calls: string[][] = [];
  const sender = async (target: string, text: string, key: string) => {
    calls.push([target, text, key]);
    return { messageId: `om_bot_${calls.length}` };
  };
  try {
    const path = join(dir, 'delivery.sqlite');
    const id = 'd'.repeat(32);
    {
      using db = new Database(path);
      const d = delivery(db, policy, sender);
      admittedWith(d, inbound('om_1', { chatId: chat, createdAt: since, rootId: 'om_1' }));
      d.enqueue(draft(id, 'om_1', `${chat}:om_1`));
      expect(d.status(id)).toBe('pending');
      await d.flush(new AbortController().signal);
      expect(calls).toEqual([['om_1', '已概括', id]]);
      expect(d.status(id)).toBe('sent');
      d.enqueue(draft(id, 'om_1', `${chat}:om_1`));
      d.withdraw(id);
      await d.flush(new AbortController().signal);
      expect(calls).toHaveLength(1);
    }

    using restarted = new Database(path);
    const again = delivery(restarted, policy, sender);
    expect(again.status(id)).toBe('sent');
    await again.flush(new AbortController().signal);
    expect(calls).toHaveLength(1);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('maps quoted bot replies back to the canonical thread and keeps replying in it', async () => {
  using db = new Database(':memory:');
  const d = delivery(db, policy, async () => ({ messageId: 'om_receipt_1', threadId: 'om_thread_9' }));
  d.admit(d.resolve(inbound('om_1', { chatId: chat, createdAt: since })));
  d.enqueue(draft('a'.repeat(32), 'om_1', `${chat}:om_1`));
  await d.flush(new AbortController().signal);

  expect(d.resolve(inbound('om_2', { chatId: chat, createdAt: since, rootId: 'om_receipt_1', parentId: 'om_receipt_1' }))).toMatchObject({
    thread: `${chat}:om_1`,
  });
  const followUp = d.resolve(inbound('om_3', { chatId: chat, createdAt: since, threadId: 'om_thread_9' }));
  expect(followUp.thread).toBe(`${chat}:om_1`);
  d.admit(followUp);
  d.enqueue(draft('b'.repeat(32), 'om_3', `${chat}:om_1`));
  await d.flush(new AbortController().signal);
  expect(db.query<{ n: number }, []>('SELECT COUNT(*) AS n FROM feishu_deliveries WHERE state=\'sent\'').get()!.n).toBe(2);
  expect(d.resolve(inbound('om_4', { chatId: chat, createdAt: since, rootId: 'om_unknown' }))).toMatchObject({
    thread: `${chat}:om_unknown`,
  });
  expect(d.resolve(inbound('om_test_root', { chatId: chat, createdAt: since, parentId: 'om_unknown_parent' }))).toMatchObject({
    thread: `${chat}:om_unknown_parent`,
  });
});

test('retries with persisted errors and orders acknowledgements per ticket and conversation', async () => {
  using db = new Database(':memory:');
  let at = 10_000;
  const first = 'c'.repeat(32);
  const calls: string[] = [];
  let firstAttempts = 0;
  const d = delivery(db, policy, async (_target, _text, key) => {
    calls.push(key);
    if (key === first && ++firstAttempts <= 3) throw new FeishuReplyError('retry', 'provider_rejected', 'rate limited');
    return { messageId: `om_bot_${calls.length}` };
  }, () => at);
  admittedWith(d, inbound('om_1', { chatId: chat, createdAt: since, rootId: 'om_1' }));
  admittedWith(d, inbound('om_2', { chatId: chat, createdAt: since, rootId: 'om_1' }));
  admittedWith(d, inbound('om_3', { chatId: chat, createdAt: since, rootId: 'om_3' }));
  const later = 'd'.repeat(32);
  const otherTicket = 'e'.repeat(32);
  const otherThread = 'f'.repeat(32);
  d.enqueue({ ...draft(first, 'om_1', `${chat}:om_1`), kind: 'acknowledgement' });
  d.enqueue(draft(later, 'om_2', `${chat}:om_1`));
  d.enqueue({ ...draft(otherTicket, 'om_2', `${chat}:om_1`), ticketId: 'ticket2' });
  d.enqueue(draft(otherThread, 'om_3', `${chat}:om_3`));

  await d.flush(new AbortController().signal);
  expect(calls).toEqual([first, otherTicket, otherThread]);
  expect(d.nextDue()).toBe(15_000);
  expect(db.query<{ failures: number; next_attempt_at: number; last_error: string }, [string]>(
    'SELECT failures,next_attempt_at,last_error FROM feishu_deliveries WHERE id=?',
  ).get(first)).toMatchObject({ failures: 1, next_attempt_at: 15_000, last_error: 'provider_rejected' });

  at = 15_000;
  await d.flush(new AbortController().signal);
  expect(calls).toEqual([first, otherTicket, otherThread, first]);
  expect(d.nextDue()).toBe(25_000);

  at = 25_000;
  await d.flush(new AbortController().signal);
  expect(calls).toEqual([first, otherTicket, otherThread, first, first, later]);
  expect(d.status(later)).toBe('sent');
  expect(d.nextDue()).toBe(45_000);

  at = 45_000;
  await d.flush(new AbortController().signal);
  expect(calls.at(-1)).toBe(first);
  expect(d.status(first)).toBe('sent');
  expect(d.nextDue()).toBeUndefined();
});

test('does not repeat an ambiguous send after the one-hour deduplication window', async () => {
  using db = new Database(':memory:');
  let at = 10_000;
  let attempts = 0;
  const id = 'c'.repeat(32);
  const d = delivery(db, policy, async () => {
    attempts += 1;
    throw new FeishuReplyError('unknown', 'command_failed', 'timed out');
  }, () => at);
  admittedWith(d, inbound('om_1', { chatId: chat, createdAt: since }));
  d.enqueue(draft(id, 'om_1', `${chat}:om_1`));
  await d.flush(new AbortController().signal);
  expect(attempts).toBe(1);
  expect(db.query<{ uncertain_since: number }, [string]>(
    'SELECT uncertain_since FROM feishu_deliveries WHERE id=?',
  ).get(id)?.uncertain_since).toBe(10_000);

  at += 3_600_001;
  await d.flush(new AbortController().signal);
  expect(attempts).toBe(1);
  expect(db.query<{ state: string; last_error: string }, [string]>(
    'SELECT state,last_error FROM feishu_deliveries WHERE id=?',
  ).get(id)).toEqual({ state: 'uncertain', last_error: 'dedup_expired' });
  expect(d.nextDue()).toBeUndefined();
});

test('wakes to expire the original deduplication window after a later transient failure', async () => {
  using db = new Database(':memory:');
  let at = 10_000;
  const calls: string[][] = [];
  const id = 'c'.repeat(32);
  const d = delivery(db, policy, async (target, text, key) => {
    calls.push([target, text, key]);
    if (calls.length === 1) throw new FeishuReplyError('unknown', 'command_failed', 'timed out');
    throw new FeishuReplyError('retry', 'provider_rejected', 'rate limited');
  }, () => at);
  admittedWith(d, inbound('om_1', { chatId: chat, createdAt: since }));
  d.enqueue(draft(id, 'om_1', `${chat}:om_1`));
  await d.flush(new AbortController().signal);
  expect(d.nextDue()).toBe(15_000);

  // A send can still complete within the one-hour provider window just before the timeout margin.
  const cutoff = 10_000 + 3_600_000 - 15_000;
  at = cutoff - 1;
  await d.flush(new AbortController().signal);
  expect(calls).toEqual([['om_1', '已概括', id], ['om_1', '已概括', id]]);
  expect(d.nextDue()).toBe(cutoff);

  at = cutoff;
  await d.flush(new AbortController().signal);
  expect(calls).toHaveLength(2);
  expect(db.query<{ state: string; last_error: string }, [string]>(
    'SELECT state,last_error FROM feishu_deliveries WHERE id=?',
  ).get(id)).toEqual({ state: 'uncertain', last_error: 'dedup_expired' });
  expect(d.nextDue()).toBeUndefined();
});

test('nextDue keeps an ordered retry visible when it matures immediately after a flush', async () => {
  using db = new Database(':memory:');
  let at = 10_000;
  let sends = 0;
  const d = delivery(db, policy, async () => {
    if (++sends === 1) throw new FeishuReplyError('retry', 'provider_rejected', 'rate limited');
    return { messageId: `om_sent_${sends}` };
  }, () => at);
  admittedWith(d, inbound('om_1', { chatId: chat, createdAt: since, rootId: 'om_1' }));
  admittedWith(d, inbound('om_2', { chatId: chat, createdAt: since, rootId: 'om_1' }));
  d.enqueue(draft('7'.repeat(32), 'om_1', `${chat}:om_1`));
  d.enqueue(draft('8'.repeat(32), 'om_2', `${chat}:om_1`));
  expect(d.nextDue()).toBe(10_000);

  const { signal } = new AbortController();
  await d.flush(signal);
  at = 14_999;
  await d.flush(signal);
  expect(sends).toBe(1);
  at = 15_001;
  expect(d.nextDue()).toBe(15_000);
  await d.flush(signal);
  expect(sends).toBe(3);
  expect(d.nextDue()).toBeUndefined();
});

test('nextDue follows ordered transient retries and releases after quarantine', async () => {
  using db = new Database(':memory:');
  let at = 10_000;
  let headFails = 0;
  let tailFails = 0;
  const head = 'c'.repeat(32);
  const tail = 'd'.repeat(32);
  const d = delivery(db, policy, async (_target, _text, key) => {
    if (key === head) {
      headFails += 1;
      throw headFails < 3
        ? new FeishuReplyError('retry', 'provider_rejected', 'rate limited')
        : new FeishuReplyError('blocked', 'permission_denied', 'authorization required');
    }
    tailFails += 1;
    if (tailFails === 1) throw new FeishuReplyError('retry', 'provider_rejected', 'rate limited');
    return { messageId: 'om_tail_sent' };
  }, () => at);
  admittedWith(d, inbound('om_1', { chatId: chat, createdAt: since, rootId: 'om_1' }));
  admittedWith(d, inbound('om_2', { chatId: chat, createdAt: since, rootId: 'om_1' }));
  d.enqueue(draft(head, 'om_1', `${chat}:om_1`));
  d.enqueue(draft(tail, 'om_2', `${chat}:om_1`));

  expect(d.nextDue()).toBe(10_000);
  await d.flush(new AbortController().signal);
  expect(headFails).toBe(1);
  expect(tailFails).toBe(0);
  expect(d.nextDue()).toBe(15_000);

  at = 15_000;
  await d.flush(new AbortController().signal);
  expect(headFails).toBe(2);
  expect(tailFails).toBe(0);
  expect(d.nextDue()).toBe(25_000);

  at = 25_000;
  await d.flush(new AbortController().signal);
  expect(headFails).toBe(3);
  expect(tailFails).toBe(1);
  expect(d.nextDue()).toBe(30_000);

  at = 30_000;
  await d.flush(new AbortController().signal);
  expect(headFails).toBe(3);
  expect(tailFails).toBe(2);
  expect(d.status(tail)).toBe('sent');
  expect(d.nextDue()).toBeUndefined();
});

test('caps persisted exponential retry delay at five minutes', async () => {
  using db = new Database(':memory:');
  let at = 10_000;
  const id = '9'.repeat(32);
  const d = delivery(db, policy, async () => {
    throw new FeishuReplyError('retry', 'provider_rejected', 'rate limited');
  }, () => at);
  admittedWith(d, inbound('om_1', { chatId: chat, createdAt: since }));
  d.enqueue(draft(id, 'om_1', `${chat}:om_1`));
  const delays = [5_000, 10_000, 20_000, 40_000, 80_000, 160_000, 300_000, 300_000];
  for (const delay of delays) {
    await d.flush(new AbortController().signal);
    expect(d.nextDue()).toBe(at + delay);
    at += delay;
  }
});

test('drops only on a definitive gone and quarantines operator-blocked sends', async () => {
  using db = new Database(':memory:');
  const at = 10_000;
  const goneId = '6'.repeat(32);
  const blockedId = '7'.repeat(32);
  const d = delivery(db, policy, async (_target, _text, key) => {
    throw key === goneId
      ? new FeishuReplyError('gone', 'target_gone', 'recalled')
      : new FeishuReplyError('blocked', 'permission_denied', 'authorization required');
  }, () => at);
  admittedWith(d, inbound('om_1', { chatId: chat, createdAt: since }));
  d.enqueue(draft(goneId, 'om_1', `${chat}:om_1`));
  d.enqueue(draft(blockedId, 'om_1', `${chat}:om_1`));
  await d.flush(new AbortController().signal);
  expect(d.status(goneId)).toBe('dropped');
  expect(db.query<{ drop_reason: string }, [string]>(
    'SELECT drop_reason FROM feishu_deliveries WHERE id=?',
  ).get(goneId)).toEqual({ drop_reason: 'target_gone' });
  expect(d.status(blockedId)).toBe('pending');
  expect(db.query<{ state: string; last_error: string }, [string]>(
    'SELECT state,last_error FROM feishu_deliveries WHERE id=?',
  ).get(blockedId)).toEqual({ state: 'uncertain', last_error: 'permission_denied' });
});

test('recovers an interrupted claim after backoff with the same target and key', async () => {
  using db = new Database(':memory:');
  let at = 10_000;
  const calls: string[][] = [];
  const id = 'b'.repeat(32);
  const sender = async (target: string, text: string, key: string) => {
    calls.push([target, text, key]);
    return { messageId: 'om_recovered' };
  };
  const d = delivery(db, policy, sender, () => at);
  admittedWith(d, inbound('om_1', { chatId: chat, createdAt: since }));
  d.enqueue(draft(id, 'om_1', `${chat}:om_1`));
  db.query("UPDATE feishu_deliveries SET state='claimed',attempt_at=? WHERE id=?").run(at, id);

  const recovered = delivery(db, policy, sender, () => at);
  expect(db.query<{ failures: number; last_error: string }, [string]>(
    'SELECT failures,last_error FROM feishu_deliveries WHERE id=?',
  ).get(id)).toMatchObject({ failures: 1, last_error: 'interrupted' });
  expect(recovered.status(id)).toBe('pending');
  expect(recovered.nextDue()).toBe(15_000);
  await recovered.flush(new AbortController().signal);
  expect(calls).toEqual([]);
  at = 15_000;
  await recovered.flush(new AbortController().signal);
  expect(calls).toEqual([['om_1', '已概括', id]]);
  expect(recovered.status(id)).toBe('sent');
});

test('migrates legacy receipts in place and quarantines sends with unknown outcomes', async () => {
  using db = new Database(':memory:');
  const ids = ['a', 'b', 'c', 'd'].map(char => char.repeat(32));
  const targets = ['om_pending', 'om_claimed', 'om_uncertain', 'om_sent'];
  db.run(`CREATE TABLE feishu_admissions (
    message_id TEXT PRIMARY KEY NOT NULL, owner TEXT NOT NULL, chat_id TEXT NOT NULL,
    thread TEXT NOT NULL, created_at INTEGER NOT NULL)`);
  const admission = db.query('INSERT INTO feishu_admissions VALUES (?,?,?,?,?)');
  for (const target of targets) admission.run(target, owner, chat, `${chat}:${target}`, since);
  db.run(`CREATE TABLE feishu_deliveries (
    id TEXT PRIMARY KEY NOT NULL, target TEXT NOT NULL, text TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('pending','claimed','sent','dropped','uncertain')),
    reply_id TEXT, reply_thread_id TEXT)`);
  db.run('CREATE TABLE domain (kind TEXT, id TEXT, body TEXT NOT NULL, PRIMARY KEY(kind,id))');
  const receipt = db.query('INSERT INTO feishu_deliveries VALUES (?,?,?,?,?,?)');
  receipt.run(ids[0]!, targets[0]!, 'pending text', 'pending', null, null);
  receipt.run(ids[1]!, targets[1]!, 'claimed text', 'claimed', null, null);
  receipt.run(ids[2]!, targets[2]!, 'uncertain text', 'uncertain', null, null);
  receipt.run(ids[3]!, targets[3]!, 'sent text', 'sent', 'om_existing_reply', 'omt_existing');
  const draftRow = db.query('INSERT INTO domain VALUES (?,?,?)');
  for (const id of ids) draftRow.run('draft', id, JSON.stringify({ ticketId: `ticket-${id[0]}` }));

  const sent: string[] = [];
  const d = delivery(db, { ...policy, config: () => feishuConfig.parse({}) }, async (_target, _text, key) => {
    sent.push(key);
    return { messageId: 'om_new_reply' };
  }, () => 10_000);
  expect(d.status(ids[1]!)).toBe('pending');
  expect(d.status(ids[2]!)).toBe('pending');
  expect(db.query<{ count: number }, []>('SELECT COUNT(*) AS count FROM feishu_admissions').get()?.count).toBe(4);
  expect(db.query<{ ticket_id: string }, [string]>(
    'SELECT ticket_id FROM feishu_deliveries WHERE id=?',
  ).get(ids[3]!)).toEqual({ ticket_id: 'ticket-d' });
  expect(db.query<{ state: string; last_error: string }, [string]>(
    'SELECT state,last_error FROM feishu_deliveries WHERE id=?',
  ).get(ids[1]!)).toEqual({ state: 'uncertain', last_error: 'legacy_unknown' });
  expect(db.query<{ reply_id: string; reply_thread_id: string }, [string]>(
    'SELECT reply_id,reply_thread_id FROM feishu_deliveries WHERE id=?',
  ).get(ids[3]!)).toEqual({ reply_id: 'om_existing_reply', reply_thread_id: 'omt_existing' });

  await d.flush(new AbortController().signal);
  expect(sent).toEqual([ids[0]!]);
  expect(d.status(ids[0]!)).toBe('sent');
  expect(db.query<{ state: string }, [string]>(
    'SELECT state FROM feishu_deliveries WHERE id=?',
  ).get(ids[2]!)).toEqual({ state: 'uncertain' });
});

test('accepts one approved owner-private acknowledgement per stable id', () => {
  using db = new Database(':memory:');
  const d = delivery(db, policy, async () => ({ messageId: 'om_never' }));
  const root = admittedWith(d, inbound('om_1', { chatId: chat, createdAt: since, rootId: 'om_1' }));
  admittedWith(d, inbound('om_2', { chatId: chat, createdAt: since, rootId: 'om_1' }));
  d.enqueue({ ...draft('3'.repeat(32), 'om_1', root.thread), kind: 'acknowledgement' });
  d.enqueue({ ...draft('3'.repeat(32), 'om_2', root.thread), kind: 'acknowledgement', text: 'replacement' });
  d.enqueue({ ...draft('4'.repeat(32), 'om_1', root.thread), kind: 'acknowledgement', ticketId: undefined });
  expect(d.status('3'.repeat(32))).toBe('pending');
  expect(d.status('4'.repeat(32))).toBeUndefined();
  expect(db.query<{ target: string; text: string }, [string]>(
    'SELECT target,text FROM feishu_deliveries WHERE id=?',
  ).get('3'.repeat(32))).toEqual({ target: 'om_1', text: '已概括' });
  const withdrawn = '5'.repeat(32);
  d.enqueue(draft(withdrawn, 'om_1', root.thread));
  d.withdraw(withdrawn);
  d.enqueue(draft(withdrawn, 'om_2', root.thread));
  expect(d.status(withdrawn)).toBe('dropped');
  expect(db.query<{ drop_reason: string }, [string]>(
    'SELECT drop_reason FROM feishu_deliveries WHERE id=?',
  ).get(withdrawn)).toEqual({ drop_reason: 'withdrawn' });
});

test('rejects destinations outside admitted owner threads and non-reply sources', () => {
  using db = new Database(':memory:');
  const d = delivery(db, policy, async () => ({ messageId: 'om_never' }));
  admittedWith(d, inbound('om_1', { chatId: chat, createdAt: since }));
  d.enqueue(draft('1'.repeat(32), 'om_9', `${chat}:om_1`));
  d.enqueue(draft('2'.repeat(32), 'om_1', `${chat}:om_9`));
  d.enqueue(draft('3'.repeat(32), 'om_1', `${chat}:om_1`, 'local'));
  d.enqueue({ ...draft('4'.repeat(32), 'om_1', `${chat}:om_1`), text: '  ' });
  d.enqueue({ ...draft('5'.repeat(32), 'om_1', `${chat}:om_1`), ticketId: undefined });
  const wrongChat = draft('6'.repeat(32), 'om_1', `${chat}:om_1`);
  wrongChat.channel.address.chatId = 'oc_other';
  d.enqueue(wrongChat);
  d.enqueue({ ...draft('7'.repeat(32), 'om_1', `${chat}:om_1`), kind: 'notice' });
  for (const id of ['1', '2', '3', '4', '5', '6', '7']) expect(d.status(id.repeat(32))).toBeUndefined();
  const stranger = delivery(db, { owner: 'ou_stranger', since }, async () => ({ messageId: 'om_never' }));
  stranger.enqueue(draft('8'.repeat(32), 'om_1', `${chat}:om_1`));
  expect(stranger.status('8'.repeat(32))).toBeUndefined();
  expect(db.query<{ n: number }, []>('SELECT COUNT(*) AS n FROM feishu_deliveries').get()!.n).toBe(0);
});

const groupConfig = () => feishuConfig.parse({ chats: [{ chatId: chat, listen: 'all' }], allowed: [{ id: owner }] });
const groupDraft = (id: string, nativeMessage: Message): OutboundMessage => {
  const message = draft(id, nativeMessage.id, nativeMessage.thread);
  message.channel.address.chatId = nativeMessage.feishu!.chatId;
  return message;
};

test('drops recovered group receipts when settings change between sends, without revoking DMs or sent replies', async () => {
  using db = new Database(':memory:');
  let config = groupConfig();
  const group = inbound('om_group', { chatId: chat, createdAt: since, direct: false, mentioned: true });
  const dm = inbound('om_dm', { chatId: 'oc_dm', createdAt: since });
  const first = 'a'.repeat(32);
  const revoked = 'b'.repeat(32);
  const direct = 'c'.repeat(32);
  const late = 'd'.repeat(32);
  const calls: string[][] = [];
  const send = async (target: string, _text: string, key: string) => {
    calls.push([target, key]);
    if (key === first) config = { ...config, chats: [] };
    return { messageId: `om_reply_${key[0]}` };
  };
  const queued = delivery(db, { ...policy, config: () => config }, send);
  const admittedGroup = admittedWith(queued, group);
  queued.enqueue(groupDraft(first, admittedGroup));
  queued.enqueue(groupDraft(revoked, admittedGroup));
  const admittedDm = admittedWith(queued, dm);
  queued.enqueue(draft(direct, admittedDm.id, admittedDm.thread));

  const access: FeishuAccess = { ...policy };
  const recovered = delivery(db, access, send);
  access.config = () => config;
  await recovered.flush(new AbortController().signal);

  expect(calls).toEqual([[group.id, first], [dm.id, direct]]);
  expect(recovered.status(first)).toBe('sent');
  expect(recovered.status(revoked)).toBe('dropped');
  expect(recovered.status(direct)).toBe('sent');
  recovered.enqueue(groupDraft(late, admittedGroup));
  expect(recovered.status(late)).toBeUndefined();

  config = groupConfig();
  recovered.enqueue(groupDraft(revoked, admittedGroup));
  await recovered.flush(new AbortController().signal);
  expect(recovered.status(revoked)).toBe('dropped');
  expect(calls).toHaveLength(2);
});

test('settles retried group receipts when their chat stops listening before the retry is due', async () => {
  using db = new Database(':memory:');
  let config = groupConfig();
  let attempts = 0;
  const d = delivery(db, { ...policy, config: () => config }, async () => {
    attempts += 1;
    throw new FeishuReplyError('retry', 'provider_rejected', 'rate limited');
  }, () => 10_000);
  const root = admittedWith(d, inbound('om_group', { chatId: chat, createdAt: since, direct: false, mentioned: true }));
  const id = 'e'.repeat(32);
  d.enqueue(groupDraft(id, root));
  const { signal } = new AbortController();
  await d.flush(signal);
  expect(d.nextDue()).toBe(15_000);
  config = { ...config, chats: [] };
  await d.flush(signal);
  expect(attempts).toBe(1);
  expect(d.status(id)).toBe('dropped');
  expect(d.nextDue()).toBeUndefined();
});

test('binds group replies to the admitted native message, chat, and topic', async () => {
  using db = new Database(':memory:');
  const other = 'oc_other';
  const config = feishuConfig.parse({ directMessages: false, otherChats: 'mentions',
    chats: groupConfig().chats, allowed: [{ id: owner }] });
  const calls: string[] = [];
  const d = delivery(db, { ...policy, config: () => config }, async target => {
    calls.push(target);
    return { messageId: 'om_reply' };
  });
  const group = inbound('om_native', { chatId: chat, createdAt: since, direct: false, mentioned: true, rootId: 'om_topic' });
  const forged = { ...group, thread: `${chat}:om_forged` };
  d.admit(forged);
  const native = d.resolve(group);
  const wrongChat = groupDraft('1'.repeat(32), native);
  wrongChat.channel.address.chatId = other;
  const asDm = groupDraft('2'.repeat(32), native);
  asDm.channel.address.direct = 'true';
  const wrongTopic = groupDraft('3'.repeat(32), forged);
  const noChat = draft('4'.repeat(32), native.id, native.thread);
  const fakeTarget = groupDraft('5'.repeat(32), native);
  fakeTarget.channel.address.messageId = 'om_claimed';
  d.admit({ ...group, id: 'om_claimed', feishu: { ...group.feishu!, messageId: group.id } });
  for (const invalid of [wrongChat, asDm, wrongTopic, noChat, fakeTarget]) {
    d.enqueue(invalid);
    expect(d.status(invalid.id)).toBeUndefined();
  }
  d.enqueue(groupDraft('6'.repeat(32), native));
  await d.flush(new AbortController().signal);
  expect(calls).toEqual([native.id]);
});

test('shares group topic aliases across actors but not across chats', async () => {
  using db = new Database(':memory:');
  const alice = 'ou_alice';
  const bob = 'ou_bob';
  const config = feishuConfig.parse({ otherChats: 'mentions', chats: groupConfig().chats, allowed: [{ id: alice }, { id: bob }] });
  const calls: string[][] = [];
  const d = delivery(db, { ...policy, config: () => config }, async (target, _text, key) => {
    calls.push([target, key]);
    return { messageId: `om_bot_${calls.length}`, threadId: 'omt_topic' };
  });
  const id = '7'.repeat(32);
  const later = '8'.repeat(32);
  const root = admittedWith(d, inbound('om_alice', { chatId: chat, createdAt: since, direct: false, mentioned: true }, alice));
  d.enqueue(groupDraft(id, root));
  const { signal } = new AbortController();
  await d.flush(signal);

  const followUp = admittedWith(d, inbound('om_bob', {
    chatId: chat, createdAt: since, direct: false, rootId: 'om_bot_1', threadId: 'omt_topic',
  }, bob));
  expect(followUp.thread).toBe(root.thread);
  const anotherChat = 'oc_other';
  expect(d.resolve(inbound('om_other', {
    chatId: anotherChat, createdAt: since, direct: false, mentioned: true, rootId: 'om_bot_1',
  }, bob)).thread).toBe(`${anotherChat}:om_bot_1`);
  d.enqueue(groupDraft(id, followUp));
  d.enqueue(groupDraft(later, followUp));
  await d.flush(signal);
  expect(calls).toEqual([[root.id, id], [followUp.id, later]]);
});
