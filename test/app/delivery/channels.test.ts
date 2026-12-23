import { Database } from 'bun:sqlite';
import { expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { OutboundMessage } from '../../../../dsh-superagent-prototype/src/core/index.ts';
import { channels } from '../../../src/app/delivery/channels.ts';
import { createOutbox, type ReplyChannel } from '../../../src/app/delivery/outbox.ts';
import { messages } from '../../../src/app/orchestration.ts';
import { delivery } from '../../../src/sources/feishu/delivery.ts';
import { FeishuReplyError } from '../../../src/sources/feishu/reply.ts';
import type { ChannelSender, Message } from '../../../src/sources/registry.ts';

function draft(id: string, source = 'tracker', thread = 'thread', ticketId = 'ticket', messageId = id): OutboundMessage {
  return { id, ticketId, channel: { source, thread, address: { messageId } }, kind: 'reply', text: `Reply for ${id}` };
}

function host(db: Database, sender: (source: string) => ChannelSender | undefined,
  allowed: (message: OutboundMessage) => boolean = () => true, feishu?: ReplyChannel) {
  const channel = channels(db, feishu, sender, allowed);
  const bus = messages(db, undefined, async () => { throw new Error('Delivery must not need a model turn'); }, channel);
  let started = false;
  const outbox = createOutbox(db, bus.drafts, () => { if (started) void bus.wake(); }, channel);
  return { channel, outbox, bus,
    wake() { started = true; return bus.wake(); },
    send(...messages: OutboundMessage[]) { bus.repo.atomic(() => { for (const message of messages) outbox.send(message); }); },
    withdraw(id: string) { bus.repo.atomic(() => outbox.withdraw(id)); },
  };
}

test('committed custom replies preserve their original id and payload across pending and sent restarts', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'source-delivery-'));
  const path = join(dir, 'inbox.sqlite');
  const original = draft('original');
  const duplicate = { ...original, text: 'replacement text', channel: draft('another-target').channel };
  const calls: OutboundMessage[] = [];
  const sender: ChannelSender = async message => { calls.push(message); return 'sent'; };
  try {
    {
      using db = new Database(path);
      const h = host(db, () => undefined);
      try {
        expect(() => h.bus.repo.atomic(() => { h.outbox.send(draft('rolled-back')); throw new Error('rollback'); })).toThrow('rollback');
        h.send(original, duplicate);
        await h.wake();
        expect(h.outbox.status(original.id)).toBe('pending');
        expect(h.channel.nextDue?.()).toBeUndefined();
      } finally { await h.bus.close(); }
    }
    {
      using db = new Database(path);
      const h = host(db, () => sender);
      try {
        expect(h.outbox.status('rolled-back')).toBeUndefined();
        await h.wake();
        expect(calls).toEqual([original]);
        expect(h.outbox.status(original.id)).toBe('sent');
      } finally { await h.bus.close(); }
    }
    using db = new Database(path);
    const h = host(db, () => sender);
    try {
      h.send(duplicate);
      h.withdraw(original.id);
      await h.wake();
      expect(calls).toEqual([original]);
      expect(h.outbox.status(original.id)).toBe('sent');
      expect(h.bus.drafts.get(original.id)).toEqual(original);
    } finally { await h.bus.close(); }
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('missing senders park receipts; reactivation rechecks scope and settles gone and withdrawn messages', async () => {
  using db = new Database(':memory:');
  const calls: string[] = [];
  let enabled = false;
  let scope = true;
  const sender: ChannelSender = async ({ id }) => { calls.push(id); return id === 'gone' ? 'gone' : 'sent'; };
  const h = host(db, source => enabled && source === 'tracker' ? sender : undefined, message => scope || message.id !== 'revoked');
  try {
    const revoked = draft('revoked');
    const gone = draft('gone');
    const withdrawn = draft('withdrawn');
    const orphan = draft('orphan', 'removed-provider');
    h.send(revoked, gone, withdrawn, orphan, draft('allowed'));
    await h.wake();
    expect(calls).toEqual([]);
    expect(h.outbox.status(revoked.id)).toBe('pending');
    expect(h.channel.nextDue?.()).toBeUndefined();

    scope = false;
    h.withdraw(withdrawn.id);
    enabled = true;
    await h.wake();
    expect(calls).toEqual(['gone', 'allowed']);
    for (const message of [revoked, gone, withdrawn]) expect(h.outbox.status(message.id)).toBe('dropped');
    expect(h.bus.drafts.get(withdrawn.id)).toBeUndefined();
    expect(h.outbox.status(orphan.id)).toBe('pending');
    expect(h.channel.nextDue?.()).toBeUndefined();
    h.send(revoked, gone, withdrawn, orphan);
    await h.wake();
    expect(calls).toEqual(['gone', 'allowed']);
  } finally { await h.bus.close(); }
});

test('retry delays block only the same ticket and conversation until the earlier reply has failed three times', async () => {
  using db = new Database(':memory:');
  const calls: string[] = [];
  let recovered = false;
  const sender: ChannelSender = async ({ id }) => {
    calls.push(id);
    if (id === 'first' && !recovered) throw new Error('temporary failure');
    return 'sent';
  };
  const first = { ...draft('first'), kind: 'acknowledgement' } as const;
  let h = host(db, () => sender);
  try {
    h.send(first, draft('same-conversation'), draft('other-ticket', 'tracker', 'thread', 'other-ticket'),
      draft('other-thread', 'tracker', 'other-thread'), draft('other-source', 'mail'));
    await h.wake();
    expect(calls).toEqual(['first', 'other-ticket', 'other-thread', 'other-source']);
    expect(h.channel.nextDue?.()).toBeGreaterThan(Date.now());
    await h.bus.close();

    h = host(db, () => sender);
    await h.wake();
    expect(calls).toEqual(['first', 'other-ticket', 'other-thread', 'other-source']);
    // Mature the persisted backoff without timers or sleeping.
    const mature = db.query("UPDATE source_deliveries SET due=0 WHERE id='first'");
    mature.run();
    await h.wake();
    expect(calls.slice(4)).toEqual(['first']);
    expect(h.outbox.status('same-conversation')).toBe('pending');
    mature.run();
    await h.wake();
    expect(calls.slice(4)).toEqual(['first', 'first', 'same-conversation']);
    expect(h.outbox.status('same-conversation')).toBe('sent');
    expect(h.channel.nextDue?.()).toBeGreaterThan(Date.now());

    recovered = true;
    mature.run();
    await h.wake();
    expect(calls.slice(4)).toEqual(['first', 'first', 'same-conversation', 'first']);
    expect(h.outbox.status(first.id)).toBe('sent');
    expect(h.channel.nextDue?.()).toBeUndefined();
  } finally { await h.bus.close(); }
});

test('withdrawal cannot erase a successful in-flight receipt, and shutdown leaves interrupted messages pending', async () => {
  using db = new Database(':memory:');
  const first = draft('in-flight');
  const second = draft('interrupted');
  const begun = Promise.withResolvers<void>();
  const finish = Promise.withResolvers<void>();
  const interrupted = Promise.withResolvers<void>();
  const sender: ChannelSender = async (message, signal) => {
    if (message.id === first.id) {
      begun.resolve();
      await finish.promise;
      return 'sent';
    }
    const abort = Promise.withResolvers<never>();
    signal.addEventListener('abort', () => abort.reject(signal.reason), { once: true });
    interrupted.resolve();
    return abort.promise;
  };
  const h = host(db, () => sender);
  try {
    h.send(first, second);
    const draining = h.wake();
    await begun.promise;
    h.withdraw(first.id);
    expect(h.outbox.status(first.id)).toBe('dropped');
    finish.resolve();
    await interrupted.promise;
    await h.bus.close();
    await draining;
    expect(h.outbox.status(first.id)).toBe('sent');
    expect(h.outbox.status(second.id)).toBe('pending');
  } finally { finish.resolve(); await h.bus.close(); }
  const resent: string[] = [];
  const restarted = host(db, () => async ({ id }) => { resent.push(id); return 'sent'; });
  try {
    await restarted.wake();
    expect(resent).toEqual([second.id]);
    expect(restarted.outbox.status(second.id)).toBe('sent');
  } finally { await restarted.bus.close(); }
});

test('Feishu keeps its owner admissions and drop states; local and unadmitted Feishu replies stay drafts', async () => {
  using db = new Database(':memory:');
  const owner = 'ou_owner';
  const chat = 'oc_chat';
  const remote: [string, string][] = [];
  const feishu = delivery(db, { owner, since: 1_000 }, async (target, _text, id) => {
    remote.push([target, id]);
    if (target === 'om_gone') throw new FeishuReplyError('gone', 'target_gone', 'Message no longer exists');
    return { messageId: 'om_reply' };
  });
  const admit = (id: string, sender = owner) => {
    const message = feishu.resolve({ id, sender, text: 'request', thread: `${chat}:${id}`, feishu: { chatId: chat, createdAt: 1_000 } });
    feishu.admit(message);
    return message;
  };
  const message = (id: string, input: Message) => draft(id.repeat(32), 'feishu', input.thread, 'ticket', input.id);
  const admitted = message('a', admit('om_request'));
  const gone = message('b', admit('om_gone'));
  const stranger = message('c', admit('om_third_party', 'ou_stranger'));
  const local = draft('local', 'local');
  const forwarded: string[] = [];
  const h = host(db, () => async ({ id }) => { forwarded.push(id); return 'sent'; }, () => false, feishu);
  try {
    h.send(admitted, gone, stranger, local);
    await h.wake();
    expect(remote).toEqual([['om_request', admitted.id], ['om_gone', gone.id]]);
    expect(forwarded).toEqual([]);
    expect(h.outbox.status(admitted.id)).toBe('sent');
    expect(h.outbox.status(gone.id)).toBe('dropped');
    for (const { id } of [stranger, local]) {
      expect(h.channel.status(id)).toBeUndefined();
      expect(h.outbox.status(id)).toBe('pending');
    }
    expect(h.bus.drafts.list().map(({ id }) => id).sort()).toEqual([admitted.id, gone.id, stranger.id, local.id]);
  } finally { await h.bus.close(); }
});
