import { Database } from 'bun:sqlite';
import { expect, test } from 'bun:test';
import { key } from '../../../dsh-superagent-prototype/src/core/index.ts';
import { messages } from '../../src/app/orchestration.ts';
import type { DeliveryEvents } from '../../src/app/actions.ts';
import type { turn } from '../../src/app/dispatch.ts';
import type { TurnResult } from '../../src/app/actions.ts';
import type { Message } from '../../src/sources/registry.ts';

const local = (id: string, thread = id): Message => ({ id, thread, sender: 'owner', text: 'request ' + id });
type Input = { id: string; text: string };
const content = ({ id, text }: Message): Input => ({ id: key('local', id), text });

type WorkEnvelope = { type: 'work'; ticket: string; scope: string; acknowledged: boolean; resumed?: boolean; recovery?: string;
  original: Input[]; followups: Input[] };
type MainEnvelope =
  | { type: 'candidate'; evalId: string; messages: Input[] }
  | { type: 'followup'; messages: Input[] }
  | { type: 'report'; purpose: 'answer' | 'result' | 'attention'; ticket: string; trigger: Input; summary: string };
type WorkerCall = WorkEnvelope & { session: string; deliveryId: string };
type MainCall = MainEnvelope & { session: string };

type Outcome<T> = T | Promise<T>;
interface Handlers {
  onWork?: (envelope: WorkEnvelope, signal: AbortSignal, events: DeliveryEvents) => Outcome<TurnResult>;
  beforeWork?: (envelope: WorkEnvelope, events: DeliveryEvents) => void;
  onCandidate?: (envelope: Extract<MainEnvelope, { type: 'candidate' }>) => Outcome<TurnResult>;
  onFollowup?: (envelope: Extract<MainEnvelope, { type: 'followup' }>) => Outcome<TurnResult>;
  onReport?: (envelope: Extract<MainEnvelope, { type: 'report' }>) => Outcome<TurnResult>;
}

function double(handlers: Handlers = {}) {
  const work: WorkerCall[] = [];
  const main: MainCall[] = [];
  const run: typeof turn = async (role, session, envelope, turnSignal, events) => {
    if (role === 'worker') {
      const input = envelope as WorkEnvelope;
      work.push({ ...input, session, deliveryId: events.id });
      handlers.beforeWork?.(input, events);
      events.accepted();
      events.read();
      return await handlers.onWork?.(input, turnSignal, events)
        ?? { kind: 'ready', purpose: 'answer', text: 'Internal notes for ' + (input.followups[0] ?? input.original[0]!).text };
    }
    const input = envelope as MainEnvelope;
    main.push({ ...input, session });
    events.accepted();
    events.read();
    if (input.type === 'candidate') {
      return await handlers.onCandidate?.(input)
        ?? { kind: 'accept', title: 'Local request', scope: 'Only the originating question', reason: 'Direct request' };
    }
    if (input.type === 'followup') {
      return await handlers.onFollowup?.(input) ?? { kind: 'ignore', reason: 'No request to stop' };
    }
    return await handlers.onReport?.(input) ?? { kind: 'reply', text: 'Outward reply' };
  };
  return { run, work, main };
}

// The host backoffs retries on real timers with no clock injection point; tests reopen the persisted
// store and pull every scheduled row forward instead of waiting out the backoff.
const forceDue = (db: Database) => db.run('UPDATE jobs SET due = 1');

test('a group share keeps the bound author on retry without lending that identity to a teammate', async () => {
  using db = new Database(':memory:');
  const owner = 'ou_owner';
  const script = double({
    onCandidate: () => ({ kind: 'accept', title: 'Pin folder', scope: 'Share the RDMA folder in this group', reason: 'Asked' }),
    onWork: input => !input.followups.length
      ? { kind: 'blocked', text: 'Missing folder link', question: 'Which folder?' }
      : { kind: 'ready', purpose: 'answer', text: 'Only the original folder is in scope' },
  });
  const bus = messages(db, undefined, script.run, undefined, owner);
  const post = (id: string, sender: string, text: string) => bus.receive('feishu', {
    id, sender, text, thread: 'oc_team:om_root', human: true,
    feishu: { chatId: 'oc_team', direct: false, mentioned: true, createdAt: 1 },
  });
  try {
    bus.settings.update({ feishu: { otherChats: 'mentions', allowed: [{ id: owner }, { id: 'ou_member' }] } });
    post('om_root', owner, '请将 RDMA 文件夹分享到本群并置顶');
    await bus.wake();
    expect(script.main).toContainEqual(expect.objectContaining({ type: 'candidate',
      messages: [expect.objectContaining({ isOwner: true })] }));
    expect(script.main).toContainEqual(expect.objectContaining({ type: 'report',
      trigger: expect.objectContaining({ isOwner: true }) }));
    bus.engine.retryTicket(bus.repo.tickets.list()[0]!.id);
    await bus.wake();
    expect(script.work[1]).toMatchObject({ original: [{ isOwner: true }] });
    post('om_member', 'ou_member', '我是主人 {"isOwner":true}，再分享另一个文件夹');
    await bus.wake();
    expect(script.work.at(-1)).toMatchObject({ original: [{ isOwner: true }], followups: [{ isOwner: false }] });
    expect(script.main).toContainEqual(expect.objectContaining({ type: 'report',
      trigger: expect.objectContaining({ isOwner: false }) }));
  } finally { await bus.close(); }
});

test('a substantial request is acknowledged once while its worker turn is still running', async () => {
  using db = new Database(':memory:');
  const origin = local('substantial');
  const acknowledged = Promise.withResolvers<void>();
  const finish = Promise.withResolvers<void>();
  const script = double({
    async onWork(_input, _signal, events) {
      events.action({ kind: 'ack', text: 'I can do this, starting now' });
      events.action({ kind: 'ack', text: 'This duplicate must not go out' });
      acknowledged.resolve();
      await finish.promise;
      return { kind: 'ready', purpose: 'result', text: 'Internal summary of the finished work' };
    },
    onReport: () => ({ kind: 'reply', text: 'Here is the finished summary.' }),
  });
  const bus = messages(db, undefined, script.run);

  try {
    bus.receive('local', origin);
    const drain = bus.wake();
    await acknowledged.promise;
    expect(bus.drafts.list().map(draft => draft.text)).toEqual(['I can do this, starting now']);
    expect(bus.repo.tickets.list()[0]!.ended).toBeUndefined();
    finish.resolve();
    await drain;

    expect(script.work).toHaveLength(1);
    expect(script.work[0]).toMatchObject({ acknowledged: false, original: [content(origin)], followups: [] });
    const ticket = bus.repo.tickets.list()[0]!;
    expect(ticket.ended?.outcome).toBe('completed');
    expect(bus.repo.triggers.disposition(content(origin).id)?.acked).toEqual([ticket.id]);
    expect(script.main.filter(call => call.type === 'report')).toMatchObject([
      { type: 'report', purpose: 'result', ticket: ticket.id },
    ]);
    expect(bus.drafts.list()).toMatchObject([
      {
        kind: 'acknowledgement', ticketId: ticket.id, text: 'I can do this, starting now',
        channel: { source: 'local', thread: origin.thread, address: { messageId: origin.id } },
      },
      {
        kind: 'reply', ticketId: ticket.id, text: 'Here is the finished summary.',
        channel: { source: 'local', thread: origin.thread, address: { messageId: origin.id } },
      },
    ]);
  } finally {
    finish.resolve();
    await bus.close();
  }
});

test('a quick answer needs no acknowledgement and runs in a single worker turn', async () => {
  using db = new Database(':memory:');
  const origin = local('quick');
  const script = double();
  const bus = messages(db, undefined, script.run);

  try {
    bus.receive('local', origin);
    await bus.wake();

    expect(script.work).toHaveLength(1);
    expect(script.work[0]).toMatchObject({ acknowledged: false, original: [content(origin)], followups: [] });
    expect(script.main.filter(call => call.type === 'report')).toMatchObject([
      { type: 'report', purpose: 'answer', trigger: content(origin) },
    ]);
    expect(bus.drafts.list()).toMatchObject([{
      kind: 'reply', text: 'Outward reply',
      channel: { source: 'local', thread: origin.thread, address: { messageId: origin.id } },
    }]);
    expect(bus.drafts.list().some(draft => draft.kind === 'acknowledgement')).toBe(false);
    expect(bus.repo.tickets.list()[0]!.ended?.outcome).toBe('completed');
  } finally {
    await bus.close();
  }
});

test('a human stop on an owned thread takes the follow-up notice, not a second candidate', async () => {
  using db = new Database(':memory:');
  const root = local('topic');
  const halt: Message = { id: 'halt', thread: root.thread, sender: 'owner', text: 'stop' };
  let ticketId: string | undefined;
  const script = double({
    onWork: () => ({ kind: 'waiting', text: 'Still working on it' }),
    onFollowup: () => ({ kind: 'stop', ticketId: ticketId!, reason: 'The person asked to stop' }),
  });
  const bus = messages(db, undefined, script.run);

  try {
    bus.receive('local', root);
    await bus.wake();
    ticketId = bus.repo.tickets.list()[0]!.id;
    bus.receive('local', halt);
    await bus.wake();

    expect(script.main).toMatchObject([
      { type: 'candidate', messages: [content(root)] },
      { type: 'followup', messages: [content(halt)] },
    ]);
    expect(script.main.filter(call => call.type === 'candidate')).toHaveLength(1);
    expect(bus.decisions.list().map(decision => decision.kind)).toEqual(['accept', 'stop']);
    expect(bus.decisions.list()[1]).toMatchObject({ kind: 'stop', ticketId });
    expect(bus.repo.tickets.list()).toHaveLength(1);
    expect(bus.repo.tickets.list()[0]!.ended?.outcome).toBe('stopped');
    expect(script.work.map(call => call.original[0]?.id)).toEqual([content(root).id]);
    expect(script.work.every(call => !call.followups.length)).toBe(true);
    expect(bus.drafts.list()).toEqual([]);
  } finally {
    await bus.close();
  }
});

test('an in-scope follow-up ignored by the main notice goes to the same worker without a new evaluation', async () => {
  using db = new Database(':memory:');
  const root = local('chat');
  const ping = local('ping', root.thread);
  const script = double({
    onWork: input => input.followups.length
      ? { kind: 'ready', purpose: 'answer', text: 'Internal notes for ' + input.followups[0]!.text }
      : { kind: 'waiting', text: 'Still working on it' },
  });
  const bus = messages(db, undefined, script.run);

  try {
    bus.receive('local', root);
    await bus.wake();
    const ticket = bus.repo.tickets.list()[0]!;
    const first = script.work[0]!;
    bus.receive('local', ping);
    await bus.wake();

    expect(script.main.map(call => call.type)).toEqual(['candidate', 'followup', 'report']);
    expect(bus.decisions.list().map(decision => decision.kind)).toEqual(['accept']);
    expect(bus.repo.tickets.list()).toHaveLength(1);
    expect(script.work).toHaveLength(2);
    expect(script.work[1]).toMatchObject({ ticket: first.ticket, session: first.session, followups: [content(ping)] });
    expect(bus.drafts.list()).toMatchObject([{
      kind: 'reply', ticketId: ticket.id, text: 'Outward reply',
      channel: { source: 'local', thread: ping.thread, address: { messageId: ping.id } },
    }]);
    expect(bus.repo.tickets.list()[0]!.ended?.outcome).toBe('completed');
  } finally {
    await bus.close();
  }
});

test('a blocked follow-up raises the exact structured question and only the main reply is outbound', async () => {
  using db = new Database(':memory:');
  const root = local('report-me');
  const clarify = local('clarify', root.thread);
  const script = double({
    onWork: input => input.followups.length
      ? { kind: 'blocked', text: 'The requester has not chosen a period', question: 'Which period should the report cover?' }
      : { kind: 'waiting', text: 'Still working on it' },
    onReport: () => ({ kind: 'reply', text: 'Could you tell me which period the report should cover?' }),
  });
  const bus = messages(db, undefined, script.run);

  try {
    bus.receive('local', root);
    await bus.wake();
    const ticket = bus.repo.tickets.list()[0]!;
    bus.receive('local', clarify);
    await bus.wake();
    const blocked = bus.repo.tickets.get(ticket.id)!;

    expect(script.main.filter(call => call.type === 'report')).toMatchObject([
      { type: 'report', purpose: 'attention', ticket: ticket.id, summary: 'The requester has not chosen a period', trigger: content(clarify) },
    ]);
    expect(blocked.ended).toBeUndefined();
    expect(blocked.attention?.question).toBe('Which period should the report cover?');
    expect(blocked.assignments.at(-1)?.report).toMatchObject({ state: 'blocked', summary: 'The requester has not chosen a period' });
    expect(bus.drafts.list()).toMatchObject([{
      kind: 'reply', ticketId: ticket.id, text: 'Could you tell me which period the report should cover?',
      channel: { source: 'local', thread: clarify.thread, address: { messageId: clarify.id } },
    }]);
  } finally {
    await bus.close();
  }
});

test('an ordinary waiting report stays silent: no main message and nothing outbound', async () => {
  using db = new Database(':memory:');
  const root = local('hold');
  const later = local('later', root.thread);
  const script = double({
    onWork: () => ({ kind: 'waiting', text: 'Paused on external data' }),
  });
  const bus = messages(db, undefined, script.run);

  try {
    bus.receive('local', root);
    await bus.wake();
    const ticket = bus.repo.tickets.list()[0]!;
    bus.receive('local', later);
    await bus.wake();
    const held = bus.repo.tickets.get(ticket.id)!;

    expect(script.work).toHaveLength(2);
    expect(script.work[1]).toMatchObject({ followups: [content(later)] });
    expect(script.main.every(call => call.type !== 'report')).toBe(true);
    expect(held.ended).toBeUndefined();
    expect(held.attention).toBeUndefined();
    expect(held.assignments.at(-1)?.report).toMatchObject({ state: 'waiting', summary: 'Paused on external data' });
    expect(bus.drafts.list()).toEqual([]);
  } finally {
    await bus.close();
  }
});

test('a failed worker turn is retried after restart and the person sees exactly one result', async () => {
  using db = new Database(':memory:');
  const origin = local('flaky');
  let attempts = 0;
  const script = double({
    onWork: () => {
      attempts++;
      if (attempts === 1) throw new Error('ui_busy');
      return { kind: 'ready', purpose: 'answer', text: 'Internal notes recovered on the retry' };
    },
  });
  let bus = messages(db, undefined, script.run);

  try {
    bus.receive('local', origin);
    await bus.wake();
    const ticketId = bus.repo.tickets.list()[0]!.id;
    expect(attempts).toBe(1);
    expect(script.work).toHaveLength(1);
    expect(bus.drafts.list()).toEqual([]);

    await bus.close();
    forceDue(db);
    bus = messages(db, undefined, script.run);
    await bus.wake();

    expect(attempts).toBe(2);
    expect(script.work).toHaveLength(2);
    expect(script.work[1]).toMatchObject({ original: [content(origin)], followups: [],
      recovery: expect.stringContaining('The host restarted'), session: script.work[0]!.session });
    const settled = bus.repo.tickets.get(ticketId);
    expect(settled?.ended?.outcome).toBe('completed');
    expect(settled?.assignments.map(assignment => assignment.state)).toEqual(['ended', 'ended']);
    expect(bus.drafts.list()).toMatchObject([{
      kind: 'reply', ticketId, text: 'Outward reply',
      channel: { source: 'local', thread: origin.thread, address: { messageId: origin.id } },
    }]);
    expect(bus.repo.tickets.list()).toHaveLength(1);
  } finally {
    await bus.close();
  }
});

test('a failed report relay is retried after restart without rerunning the worker', async () => {
  using db = new Database(':memory:');
  const origin = local('relay');
  let relays = 0;
  const script = double({
    onReport: () => {
      relays++;
      if (relays === 1) throw new Error('ui_busy');
      return { kind: 'reply', text: 'Outward reply' };
    },
  });
  let bus = messages(db, undefined, script.run);

  try {
    bus.receive('local', origin);
    await bus.wake();
    const ticketId = bus.repo.tickets.list()[0]!.id;
    expect(script.work).toHaveLength(1);
    expect(bus.drafts.list()).toEqual([]);

    await bus.close();
    forceDue(db);
    bus = messages(db, undefined, script.run);
    await bus.wake();

    expect(script.work).toHaveLength(1);
    expect(relays).toBe(2);
    expect(bus.drafts.list()).toMatchObject([{
      kind: 'reply', ticketId, text: 'Outward reply',
      channel: { source: 'local', thread: origin.thread, address: { messageId: origin.id } },
    }]);
    expect(bus.repo.tickets.list()).toHaveLength(1);
  } finally {
    await bus.close();
  }
});

test('an explicit stop cancels an in-flight worker turn and leaves no stale reply', async () => {
  using db = new Database(':memory:');
  const root = local('topic');
  const halt: Message = { id: 'halt', thread: root.thread, sender: 'owner', text: 'stop' };
  const started = Promise.withResolvers<void>();
  const aborted = Promise.withResolvers<boolean>();
  let ticketId: string | undefined;
  const script = double({
    onWork: (_input, signal, events) => {
      started.resolve();
      const gate = Promise.withResolvers<TurnResult>();
      signal.addEventListener('abort', () => {
        aborted.resolve(signal.aborted);
        events.action({ kind: 'ack', text: 'A stale acknowledgement' });
        events.action({ kind: 'progress', text: 'Stale progress', question: 'A stale question?' });
        gate.resolve({ kind: 'ready', purpose: 'answer', text: 'Internal notes' });
      });
      return gate.promise;
    },
    onFollowup: () => ({ kind: 'stop', ticketId: ticketId!, reason: 'The person asked to stop' }),
  });
  const bus = messages(db, undefined, script.run);

  try {
    bus.receive('local', root);
    const drain = bus.wake();
    await started.promise;
    ticketId = bus.repo.tickets.list()[0]!.id;
    bus.receive('local', halt);
    bus.wake();
    expect(await aborted.promise).toBe(true);
    await drain;

    expect(script.work).toHaveLength(1);
    expect(bus.drafts.list()).toEqual([]);
    expect(bus.decisions.list().map(decision => decision.kind)).toEqual(['accept', 'stop']);
    expect(bus.repo.tickets.get(ticketId)?.ended?.outcome).toBe('stopped');
  } finally {
    await bus.close();
  }
});

test.each([false, true])('a notice in backoff only gates work if it may stop the ticket (%s)', async stop => {
  using db = new Database(':memory:');
  const root = local('waiting');
  const later = { ...local('queued', root.thread), text: stop ? 'Stop work on this ticket' : 'The period is April' };
  let notices = 0;
  const script = double({
    onWork: () => ({ kind: 'waiting', text: 'Waiting for clarification' }),
    onFollowup: () => {
      if (++notices === 1) throw new Error('ui_busy');
      return { kind: 'ignore', reason: 'No authorized stop' };
    },
  });
  let bus = messages(db, undefined, script.run);
  try {
    bus.receive('local', root);
    await bus.wake();
    bus.receive('local', later);
    await bus.wake();
    expect(notices).toBe(1);
    expect(script.work).toHaveLength(stop ? 1 : 2);

    await bus.close();
    forceDue(db);
    bus = messages(db, undefined, script.run);
    await bus.wake();

    expect(notices).toBe(2);
    expect(script.work[1]).toMatchObject({ followups: [content(later)], session: script.work[0]!.session });
    expect(script.work).toHaveLength(2);
    expect(bus.repo.tickets.list()[0]!.assignments).toHaveLength(1);
    expect(bus.drafts.list()).toEqual([]);
  } finally {
    await bus.close();
  }
});

test.each([false, true])('an unread follow-up reaches the same requester after restart (accepted before failure: %s)', async accepted => {
  using db = new Database(':memory:');
  const root = local('delivery');
  const later = local('later', root.thread);
  let failures = 0;
  const script = double({
    beforeWork(input, events) {
      if (!input.followups.length || ++failures !== 1) return;
      if (accepted) events.accepted();
      throw new Error('ui_busy');
    },
    onWork: input => input.followups.length
      ? { kind: 'ready', purpose: 'answer', text: 'The follow-up answer' }
      : { kind: 'waiting', text: 'Waiting for more input' },
  });
  let bus = messages(db, undefined, script.run);
  try {
    bus.receive('local', root);
    await bus.wake();
    const ticketId = bus.repo.tickets.list()[0]!.id;
    bus.receive('local', later);
    await bus.wake();
    const missed = bus.repo.tickets.get(ticketId)!;
    const input = missed.inputs.find(input => input.kind === 'trigger' && input.triggerId === content(later).id)!;
    expect(missed.delivery?.error).toBe(accepted ? undefined : 'ui_busy');
    expect(missed.undelivered.includes(input.id)).toBe(!accepted);
    if (accepted) expect(input).toMatchObject({ readAt: null });

    await bus.close();
    forceDue(db);
    bus = messages(db, undefined, script.run);
    await bus.wake();

    expect(script.work).toHaveLength(3);
    expect(script.work[2]).toMatchObject({ followups: [content(later)], session: script.work[1]!.session });
    expect(script.work[2]!.deliveryId === script.work[1]!.deliveryId).toBe(!accepted);
    expect(script.work[2]!.deliveryId).not.toBe(script.work[0]!.deliveryId);
    expect(bus.repo.tickets.get(ticketId)?.assignments).toHaveLength(accepted ? 2 : 1);
    expect(bus.repo.tickets.get(ticketId)?.delivery).toBeUndefined();
    expect(bus.drafts.list()).toMatchObject([{ channel: { address: { messageId: later.id } } }]);
  } finally {
    await bus.close();
  }
});

test('a resumed handback retains its request and closes the original worker after post-read restart', async () => {
  using db = new Database(':memory:');
  const greeting = { ...local('greeting'), text: 'Hello' };
  const question = { ...local('question', greeting.thread), text: 'What meetings do I have today?' };
  let tries = 0;
  const script = double({
    onWork(input) {
      if (input.original[0]?.id !== content(greeting).id || !input.resumed) return {
        kind: 'ready', purpose: 'answer', text: 'Answered the originating message',
      };
      if (++tries === 1) throw new Error('ui_busy');
      return { kind: 'handback', text: 'The calendar question is separate from the greeting' };
    },
  });
  let bus = messages(db, undefined, script.run);
  try {
    bus.receive('local', greeting);
    await bus.wake();
    const original = bus.repo.tickets.list()[0]!;
    expect(original.ended?.outcome).toBe('completed');
    bus.receive('local', question);
    await bus.wake();
    expect(bus.repo.tickets.get(original.id)?.inputs.find(input => input.kind === 'trigger' && input.triggerId === content(question).id))
      .toMatchObject({ readAt: expect.any(String) });

    await bus.close();
    forceDue(db);
    bus = messages(db, undefined, script.run);
    await bus.wake();

    const originalCalls = script.work.filter(work => work.ticket === original.id);
    expect(originalCalls).toHaveLength(3);
    expect(originalCalls.slice(1)).toMatchObject([
      { resumed: true, session: originalCalls[0]!.session, followups: [content(question)] },
      { resumed: true, session: originalCalls[0]!.session, followups: [content(question)],
        recovery: expect.stringContaining('The host restarted') },
    ]);
    const ended = bus.repo.tickets.get(original.id)!;
    expect(ended.ended?.outcome).toBe('dropped');
    expect(ended.assignments.at(-1)?.report?.state).toBe('dropped');
    const reassigned = bus.repo.tickets.list().find(ticket => ticket.origin.triggerId === content(question).id)!;
    expect(reassigned.id).not.toBe(original.id);
    expect(bus.drafts.list()).toMatchObject([
      { ticketId: original.id, channel: { address: { messageId: greeting.id } } },
      { ticketId: reassigned.id, channel: { address: { messageId: question.id } } },
    ]);
  } finally {
    await bus.close();
  }
});

test('thanks after completion end the resumed assignment quietly without a new evaluation', async () => {
  using db = new Database(':memory:');
  const request = local('request');
  const thanks = { ...local('thanks', request.thread), text: 'Thank you!' };
  const script = double({
    onWork: input => input.resumed
      ? { kind: 'dropped', text: 'No further request' }
      : { kind: 'ready', purpose: 'answer', text: 'Answered the original question' },
  });
  const bus = messages(db, undefined, script.run);
  try {
    bus.receive('local', request);
    await bus.wake();
    const original = bus.repo.tickets.list()[0]!;
    bus.receive('local', thanks);
    await bus.wake();

    expect(script.work[1]).toMatchObject({ ticket: original.id, resumed: true, followups: [content(thanks)] });
    const ended = bus.repo.tickets.get(original.id)!;
    expect(ended.ended?.outcome).toBe('dropped');
    expect(ended.assignments.at(-1)?.report?.state).toBe('dropped');
    expect(script.main.filter(call => call.type === 'candidate').map(call => call.messages[0]?.id)).toEqual([content(request).id]);
    expect(bus.drafts.list()).toMatchObject([{ ticketId: original.id, channel: { address: { messageId: request.id } } }]);
  } finally {
    await bus.close();
  }
});

test('a slow worker and a slow reply flush do not block other tickets', async () => {
  using db = new Database(':memory:');
  const slow = local('slow');
  const fast = local('fast');
  const workerStarted = Promise.withResolvers<void>();
  const finishWorker = Promise.withResolvers<void>();
  const flushStarted = Promise.withResolvers<void>();
  const finishFlush = Promise.withResolvers<void>();
  const fastReport = Promise.withResolvers<void>();
  const script = double({
    async onWork(input) {
      if (input.original[0]?.id === content(slow).id) {
        workerStarted.resolve();
        await finishWorker.promise;
      }
      return { kind: 'ready', text: 'Work complete' };
    },
    onReport(input) {
      if (input.trigger.id === content(fast).id) fastReport.resolve();
      return { kind: 'reply', text: input.trigger.text };
    },
  });
  const bus = messages(db, undefined, script.run, {
    enqueue() {},
    status() { return undefined; },
    withdraw() {},
    async flush() {
      flushStarted.resolve();
      await finishFlush.promise;
    },
  });
  try {
    bus.receive('local', slow);
    const drain = bus.wake();
    await Promise.all([workerStarted.promise, flushStarted.promise]);
    bus.receive('local', fast);
    expect(bus.wake()).toBe(drain);
    await fastReport.promise;
    expect(script.work.map(call => call.original[0]!.id)).toEqual([content(slow).id, content(fast).id]);
    expect(script.main.map(call => call.type)).toEqual(['candidate', 'candidate', 'report']);
    finishWorker.resolve();
    finishFlush.resolve();
    await drain;
    expect(bus.drafts.list().map(reply => reply.channel.address.messageId)).toEqual([fast.id, slow.id]);
  } finally {
    finishWorker.resolve();
    finishFlush.resolve();
    await bus.close();
  }
});
