import { expect, test } from 'bun:test';
import { Database } from 'bun:sqlite';
import { mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { key, latestAssignment, threadKey, type OutboundMessage } from '../../dsh-superagent-prototype/src/core/index.ts';
import { consumerRetry, normalize, verifyOwner } from '../src/sources/feishu/index.ts';
import { delivery } from '../src/sources/feishu/delivery.ts';
import type { FeishuAccess } from '../src/sources/feishu/config.ts';
import { admitted, channelAllowed, inbox, sourceGated } from '../src/runtime.ts';
import { controlCommands, localInput } from '../src/app/control.ts';
import { channels } from '../src/app/delivery/channels.ts';
import { messages } from '../src/app/orchestration.ts';
import { Providers } from '../src/sources/registry.ts';

const dm = {
  chat_type: 'p2p', chat_id: 'oc_a', sender_type: 'user', sender_id: 'ou_owner',
  message_type: 'text', message_id: 'om_1', content: '你好，飞书',
};

test('without group configuration the bound human’s private text is the only input', () => {
  for (const change of [{ chat_type: 'group' }, { sender_id: 'ou_other' }, { sender_type: 'bot' },
    { message_type: 'interactive' }, { content: '  ' }, { message_id: null }]) {
    expect(normalize({ ...dm, ...change }, dm.sender_id)).toBeUndefined();
  }
  const db = new Database(':memory:');
  try {
    const save = inbox(db);
    const original = normalize(dm, dm.sender_id)!;
    const reply = normalize({ ...dm, message_id: 'om_2', root_id: 'om_1', content: 'follow up' }, dm.sender_id)!;
    save('feishu', original);
    expect(save('feishu', original)).toBeNull();
    save('feishu', reply);
    expect(db.query('SELECT thread, text FROM inbox ORDER BY seq').all()).toEqual([
      { thread: 'oc_a:om_1', text: '你好，飞书' }, { thread: 'oc_a:om_1', text: 'follow up' },
    ]);
  } finally { db.close(); }
});

test('Feishu topic continuation keeps the incoming message ID and link metadata', () => {
  const reply = { ...dm, message_id: 'om_2', parent_id: 'om_1', thread_id: 'omt_a', create_time: '1760000000123' };
  expect(normalize(reply, dm.sender_id)).toEqual({
    id: 'om_2', thread: 'oc_a:om_1', sender: dm.sender_id, text: dm.content,
    feishu: { chatId: 'oc_a', parentId: 'om_1', threadId: 'omt_a', createdAt: 1760000000123 },
  });
  expect(normalize({ ...reply, root_id: 'om_root' }, dm.sender_id)).toMatchObject({
    thread: 'oc_a:om_root', feishu: { rootId: 'om_root' },
  });
  expect(normalize({ ...reply, root_id: '', parent_id: null }, dm.sender_id)).toMatchObject({
    thread: 'oc_a:omt_a', feishu: { threadId: 'omt_a' },
  });
});

test('Feishu text with an untrusted creation time still reaches ingress', () => {
  const expected = { id: 'om_1', thread: 'oc_a:om_1', sender: dm.sender_id, text: dm.content,
    feishu: { chatId: 'oc_a', createdAt: 0 } };
  expect(normalize(dm, dm.sender_id)).toEqual(expected);
  for (const create_time of [null, 1760000000123, '', '-1', '1.76e12', '1760000000123junk', '9007199254740993']) {
    expect(normalize({ ...dm, create_time }, dm.sender_id)).toEqual(expected);
  }
});

test('local roots are separate; replies follow the referenced local sequence only', async () => {
  const root = mkdtempSync(join(tmpdir(), 'sa-'));
  const db = new Database(':memory:');
  const save = inbox(db);
  const providers = new Providers(root, save);
  try {
    mkdirSync(`${root}/src/sources/local`, { recursive: true });
    const provider = Bun.file(new URL('../src/sources/local/index.ts', import.meta.url));
    await Bun.write(`${root}/src/sources/local/index.ts`, provider);
    await providers.load('local');
    const external = save('feishu', { id: 'om_a', thread: 'oc_a:om_a', sender: 'ou_owner', text: 'external' });

    const first = await localInput(db, providers, 'send', 'local', 'first').json() as { seq: number; thread: string };
    const second = await localInput(db, providers, 'send', 'local', 'second').json() as typeof first;
    const reply = await localInput(db, providers, 'reply', String(first.seq), 'reply').json() as typeof first;
    const nested = await localInput(db, providers, 'reply', String(reply.seq), 'nested').json() as typeof first;
    expect(first.thread).not.toBe(second.thread);
    expect(db.query("SELECT seq, thread, text FROM inbox WHERE source='local' ORDER BY seq").all()).toEqual([
      { seq: first.seq, thread: first.thread, text: 'first' },
      { seq: second.seq, thread: second.thread, text: 'second' },
      { seq: reply.seq, thread: first.thread, text: 'reply' },
      { seq: nested.seq, thread: first.thread, text: 'nested' },
    ]);
    expect(reply.thread).toBe(first.thread);
    expect(nested.thread).toBe(first.thread);

    for (const [command, name, text, reason] of [
      ['send', 'local', ' \n', 'empty message'],
      ['send', 'feishu', 'no', 'only local input is supported'],
      ['reply', String(external), 'no', 'cannot reply to non-local input'],
      ['reply', String(nested.seq + 1), 'no', 'unknown sequence'],
      ['reply', `+${first.seq}`, 'no', 'invalid sequence'],
      ['reply', String(first.seq), '\t', 'empty message'],
    ] as const) {
      const response = localInput(db, providers, command, name, text);
      expect(response.status).toBe(400);
      expect(await response.text()).toBe(reason);
    }
    expect(db.query('SELECT count(*) AS count FROM inbox').get()).toEqual({ count: 5 });
  } finally {
    db.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test('new helpers take effect; a broken replacement leaves the old provider serving', async () => {
  const root = mkdtempSync(join(tmpdir(), 'sa-'));
  const results: string[] = [];
  const runtime = new Providers(root, (_, message) => results.push(message.text));
  try {
    mkdirSync(`${root}/src/sources/test`, { recursive: true });
    await Bun.write(`${root}/src/sources/test/index.ts`, `import {prefix} from './prefix.ts';
      export default ({emit}) => text => emit({text: prefix + text});`);
    const helper = `${root}/src/sources/test/prefix.ts`;
    await Bun.write(helper, `export const prefix = 'v1:'`);
    await runtime.load('test');
    runtime.send('test', 'A');
    await Bun.write(helper, `export const prefix = 'v2:'`);
    await runtime.load('test');
    runtime.send('test', 'B');
    await Bun.write(helper, 'export const prefix = ;');
    await expect(runtime.load('test')).rejects.toThrow('compile');
    runtime.send('test', 'C');
    runtime.unload('test');
    expect(runtime.send('test', 'D')).toBeUndefined();
    expect(results).toEqual(['v1:A', 'v2:B', 'v2:C']);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('operator pause holds new work, settings patches keep unrelated values, and resume wakes the queue', async () => {
  using db = new Database(':memory:');
  const delivered = Promise.withResolvers<void>();
  const bus = messages(db, undefined, async () => {
    delivered.resolve();
    return { kind: 'ignore', reason: 'No task in this message' };
  });
  const providers = new Providers('.', () => null);
  const control = controlCommands({ db, bus, providers, status: () => ({}) });
  try {
    expect(await (await control({ command: 'pause' })).json()).toMatchObject({ paused: true });
    expect((await control({ command: 'settings', text: '{"maxWorkers":' })).status).toBe(400);
    expect((await control({ command: 'settings', text: '{"paused":"false"}' })).status).toBe(400);
    expect(await (await control({ command: 'settings', text: '{"maxWorkers":2}' })).json())
      .toMatchObject({ paused: true, maxWorkers: 2 });
    expect(await (await control({ command: 'settings' })).json()).toMatchObject({ paused: true, maxWorkers: 2 });
    expect(bus.receive('local', { id: 'a', thread: 'root', sender: 'local', text: 'Hello' })).toBe('stored');
    await control({ command: 'idle' });
    expect(bus.decisions.list()).toEqual([]);

    expect(await (await control({ command: 'resume' })).json()).toMatchObject({ paused: false, maxWorkers: 2 });
    await delivered.promise;
    await control({ command: 'idle' });
    expect(bus.decisions.list()).toMatchObject([{ kind: 'ignore', triggerIds: [key('local', 'a')] }]);
    expect(bus.repo.tickets.list()).toEqual([]);
  } finally {
    await bus.close();
  }
});

test('operator commands apply the real ticket and Eval lifecycle without sending replies', async () => {
  using db = new Database(':memory:');
  const bus = messages(db, undefined, async () => { throw new Error('No model needed'); });
  const providers = new Providers('.', () => null);
  const control = controlCommands({ db, bus, providers, status: () => ({}) });
  const { engine, repo } = bus;
  const origin = { id: 'origin', thread: 'root', sender: 'local', text: 'Summarize this message' };
  const problem = { id: 'problem', thread: 'elsewhere', sender: 'local', text: 'Check tone' };
  const originId = key('local', origin.id), problemId = key('local', problem.id);
  try {
    bus.receive('local', origin);
    bus.receive('local', problem);
    engine.evaluateDue();
    const accepted = engine.decide(originId, { evalId: engine.candidate(originId)!.evalId,
      kind: 'accept', title: 'Summary', scope: origin.text, reason: 'Requested' });
    const unavailable = engine.decide(problemId, { evalId: engine.candidate(problemId)!.evalId,
      kind: 'unavailable', reason: 'Model unavailable' });
    const ticketId = accepted.ticketId!;
    const assignment = latestAssignment(repo.tickets.get(ticketId)!)!;
    engine.assignmentStarted(ticketId, assignment.id);
    engine.report(ticketId, { state: 'waiting', summary: 'Initial pass complete' });
    await control({ command: 'pause' });

    expect(await (await control({ command: 'ticket', name: ticketId })).json()).toMatchObject({
      stage: 'idle', retryable: false,
    });
    expect((await control({ command: 'retry-ticket', name: ticketId })).status).toBe(400);
    expect(await (await control({ command: 'request-status', name: ticketId })).json()).toEqual({ requested: true });
    expect(repo.tickets.get(ticketId)?.inputs[0]).toMatchObject({ kind: 'text' });
    expect(await (await control({ command: 'note', name: ticketId, text: 'Use the original terminology.' })).json())
      .toMatchObject({ inputs: [{ kind: 'text' }, { kind: 'note', text: 'Use the original terminology.' }] });

    engine.report(ticketId, { state: 'failed', summary: 'Could not complete the work' });
    expect(await (await control({ command: 'tickets' })).json()).toMatchObject([
      { id: ticketId, stage: 'person', action: 'failed', retryable: true },
    ]);
    expect(await (await control({ command: 'request-status', name: ticketId })).json()).toEqual({ requested: false });
    expect(await (await control({ command: 'retry-ticket', name: ticketId })).json()).toMatchObject({
      stage: 'working', action: 'queued', mandate: accepted.mandate,
      assignments: [{ id: assignment.id, state: 'ended' }, { state: 'pending' }],
    });

    const thread = threadKey({ source: 'local', id: origin.thread });
    expect(await (await control({ command: 'unsubscribe', name: thread })).json()).toEqual({ removed: true, thread });
    expect(await (await control({ command: 'thread', name: thread })).json()).toMatchObject({ subscriptions: [], owners: [] });
    expect(await (await control({ command: 'stop', name: ticketId, text: 'No longer needed' })).json()).toMatchObject({
      stage: 'ended', ended: { by: 'human', outcome: 'stopped', reason: 'No longer needed' },
    });
    expect((await control({ command: 'note', name: ticketId, text: 'No effect' })).status).toBe(400);

    expect(await (await control({ command: 'dismiss', name: unavailable.id })).json()).toEqual({ dismissed: true });
    expect(await (await control({ command: 'decision', name: unavailable.id })).json()).toMatchObject({ dismissed: true });
    expect(await (await control({ command: 'reevaluate', name: problemId })).json()).toEqual({ queued: true });
    expect(await (await control({ command: 'trigger', name: problemId })).json()).toMatchObject({
      disposition: { requeued: true },
    });
    expect((await control({ command: 'reevaluate', name: 'missing' })).status).toBe(404);
    expect(bus.drafts.list()).toEqual([]);
  } finally {
    await bus.close();
  }
});

test('a legacy owner binding still rejects other senders and stale messages', () => {
  const policy = { owner: 'ou_owner', since: 1_760_000_000_000 };
  const base = { id: 'om_ok', thread: 'oc_a:om_ok', sender: 'ou_owner', text: 'hi',
    feishu: { chatId: 'oc_a', createdAt: 1_760_000_000_123 } };
  expect(admitted(base, policy)).toBe(true);
  for (const change of [
    { sender: 'ou_other' }, { feishu: undefined }, { id: 'nope' },
    { feishu: { chatId: 'chat_x', createdAt: 1_760_000_000_123 } },
    { feishu: { chatId: 'oc_a', createdAt: 1_759_999_999_999 } },
    { feishu: { chatId: 'oc_a', createdAt: 0 } },
  ]) {
    expect(admitted({ ...base, ...change }, policy)).toBe(false);
  }
});

test('a live Feishu scope change applies to receipt, same-thread continuation and reply without restarting', async () => {
  using db = new Database(':memory:');
  const access: FeishuAccess = { owner: dm.sender_id, botId: 'ou_bot', appId: 'cli_bot', since: 100 };
  const sent: string[] = [];
  const out = delivery(db, access, async target => {
    sent.push(target);
    return { messageId: `om_reply${sent.length}` };
  });
  const sessions: string[] = [];
  const bus = messages(db, undefined, async (role, session, payload) => {
    if (role === 'worker') {
      sessions.push(session);
      return { kind: 'ready', text: 'Result', purpose: 'answer' };
    }
    switch ((payload as { type: string }).type) {
      case 'candidate': return { kind: 'accept', title: 'Sum', scope: 'Answer', reason: 'Requested' };
      case 'report': return { kind: 'reply', text: 'Result' };
      default: return { kind: 'ignore', reason: 'No stop' };
    }
  }, out, access.owner);
  access.config = () => bus.settings.get().feishu;
  const control = controlCommands({ db, bus, providers: new Providers('.', () => null), status: () => ({}) });
  const configure = async (enabled: boolean) => {
    const chats = enabled ? [{ chatId: 'oc_a', listen: 'mentions' }] : [];
    expect((await control({ command: 'settings', text: JSON.stringify({ feishu: { chats } }) })).ok).toBe(true);
  };
  const event = { ...dm, chat_type: 'group', create_time: '1700000000000', mentions: [{ id: access.botId, name: 'SA' }] };
  const send = async (raw: unknown) => {
    const msg = out.resolve(normalize(raw, access.owner, access)!);
    expect(admitted(msg, access)).toBe(true);
    out.admit(msg);
    bus.receive('feishu', msg);
    await bus.wake();
    return msg;
  };
  try {
    expect(normalize(event, access.owner, access)).toBeUndefined();
    await configure(true);
    const first = await send(event);
    await send({ ...event, message_id: 'om_2', reply_to: 'om_reply1', mentions: [], content: '请再确认一次' });
    expect(sessions).toHaveLength(2);
    expect(sessions[0]).toBe(sessions[1]);
    expect(sent).toEqual(['om_1', 'om_2']);
    await configure(false);
    expect(admitted(first, access)).toBe(false);
    expect(normalize(event, access.owner, access)).toBeUndefined();
  } finally { await bus.close(); }
});

test('a mismatched CLI user never runs the owner-bound consumer', () => {
  expect(verifyOwner('ou_owner', undefined)).toBeUndefined();
  expect(verifyOwner('ou_owner', 'ou_owner')).toBeUndefined();
  expect(verifyOwner('ou_botuser', 'ou_owner')).toMatch(/not the bound reply owner/);
});

test('consumer restarts back off exponentially and reset after a stable minute', () => {
  expect(consumerRetry(undefined, 500)).toBe(1000);
  expect(consumerRetry(1000, 1000)).toBe(2000);
  expect(consumerRetry(2000, 1000)).toBe(4000);
  expect(consumerRetry(32_000, 59_999)).toBe(60_000);
  expect(consumerRetry(60_000, 1000)).toBe(60_000);
  expect(consumerRetry(60_000, 60_000)).toBe(1000);
});

test('a disabled source exposes no due replies and never flushes', async () => {
  let due: number | undefined = 5_000;
  let flushes = 0;
  const base = {
    status: () => 'pending' as const,
    withdraw() {},
    enqueue() {},
    flush: async () => { flushes++; },
    nextDue: () => due,
  };
  const signal = new AbortController().signal;
  const gated = sourceGated(base, () => false);
  expect(gated.nextDue()).toBeUndefined();
  await gated.flush(signal);
  expect(flushes).toBe(0);
  const active = sourceGated(base, () => true);
  expect(active.nextDue()).toBe(5_000);
  due = 6_000;
  expect(active.nextDue()).toBe(6_000);
  await active.flush(signal);
  expect(flushes).toBe(1);
});

test('custom delivery requires the exact destination of an eligible trigger for the ticket', async () => {
  using db = new Database(':memory:');
  const bus = messages(db, undefined, async () => { throw new Error('No model needed'); });
  const sent: string[] = [];
  const channel = channels(db, undefined, () => async message => { sent.push(message.id); return 'sent'; },
    message => channelAllowed(bus, message));
  try {
    const source = 'events';
    bus.settings.update({ sources: { events: { scopes: { default: { observed: false }, other: { observed: false } },
      allowed: [{ id: 'owner' }] } } });
    const original = { id: 'native', thread: 'in', sender: 'owner', text: 'Send me a summary',
      human: true, addressed: 'direct' as const, channel: { thread: 'out', address: { room: 'here', event: 'anchor' } } };
    const origin = key(source, original.id);
    bus.receive(source, original);
    bus.engine.evaluateDue();
    const { ticketId } = bus.engine.decide(origin, { evalId: bus.engine.candidate(origin)!.evalId,
      kind: 'accept', title: 'Summary', scope: 'Just summarize', reason: 'Requested' });
    bus.receive(source, { ...original, id: 'followup', scope: 'other', channel: undefined });
    bus.receive(source, { ...original, id: 'unrelated', thread: 'elsewhere', channel: undefined });
    const reply: OutboundMessage = { id: 'original', ticketId, kind: 'reply', text: 'Here it is',
      channel: { source, ...original.channel } };
    channel.enqueue(reply);
    channel.enqueue({ ...reply, id: 'forged', channel: { ...reply.channel,
      address: { ...reply.channel.address, user: 'another person' } } });
    channel.enqueue({ ...reply, id: 'revoked', channel: { source, thread: original.thread, address: { messageId: 'followup' } } });
    channel.enqueue({ ...reply, id: 'unrelated', channel: { source, thread: 'elsewhere', address: { messageId: 'unrelated' } } });
    bus.settings.update({ sources: { events: { allowed: [{ id: 'owner' }] } } });
    await channel.flush(new AbortController().signal);

    expect(sent).toEqual(['original']);
    expect(channel.status('original')).toBe('sent');
    for (const id of ['forged', 'revoked', 'unrelated']) expect(channel.status(id)).toBe('dropped');
  } finally {
    await bus.close();
  }
});

test('lifecycle hooks commit only on a good load and stop on explicit unload', async () => {
  const root = mkdtempSync(join(tmpdir(), 'sa-'));
  const events: string[] = [];
  try {
    mkdirSync(`${root}/src/sources/ok`, { recursive: true });
    mkdirSync(`${root}/src/sources/broken`, { recursive: true });
    await Bun.write(`${root}/src/sources/ok/index.ts`, 'export default () => undefined;');
    await Bun.write(`${root}/src/sources/broken/index.ts`, 'export default ;');
    const providers = new Providers(root, () => null, {
      committed: name => events.push(`commit:${name}`),
      stopping: async name => { await Promise.resolve(); events.push(`stop:${name}`); },
    });
    await providers.load('ok');
    await providers.load('ok'); // hot reload: the replacement commits, the old one only aborts
    await expect(providers.load('broken')).rejects.toThrow('compile');
    await providers.unload('ok');
    expect(events).toEqual(['commit:ok', 'commit:ok', 'stop:ok']);
    expect(providers.names()).toEqual([]);
  } finally { rmSync(root, { recursive: true, force: true }); }
});
