import { Database } from 'bun:sqlite';
import { expect, test } from 'bun:test';
import { key, type OutboundMessage } from '../../../../dsh-superagent-prototype/src/core/index.ts';
import { unsubmitted } from '../../../src/app/actions.ts';
import { messages } from '../../../src/app/orchestration.ts';
import type { turn } from '../../../src/app/dispatch.ts';
import type { Message } from '../../../src/sources/registry.ts';

const local = (id: string, thread = id): Message => ({ id, thread, sender: 'owner', text: 'request ' + id });
type Input = { id: string; text: string };
const content = ({ id, text }: Message): Input => ({ id: key('local', id), text });
type Work = { type: 'work'; ticket: string; original: Input[]; followups: Input[]; resumed?: boolean };
type MainEnvelope =
  | { type: 'candidate' | 'followup'; messages: Input[] }
  | { type: 'report'; purpose: 'answer' | 'result' | 'attention'; ticket: string; trigger: Input; summary: string };
const facts = (input: Input) => 'Internal notes for ' + input.text;
const answer = (input: Input) => 'Answer to ' + input.text;

function scriptedTurn(options: { beforeAnswer?: (target: Input) => Promise<void> | undefined; handback?: string;
  beforeNotice?: () => Promise<void>; silent?: boolean } = {}) {
  const workers: (Work & { session: string })[] = [];
  const main: { session: string; envelope: MainEnvelope }[] = [];
  const run: typeof turn = async (role, session, envelope) => {
    if (role === 'main') {
      const input = envelope as MainEnvelope;
      main.push({ session, envelope: input });
      if (input.type === 'candidate') {
        return { kind: 'accept', title: 'Local request', scope: 'Only the originating question', reason: 'Direct request' };
      }
      if (input.type === 'followup') {
        if (!options.beforeNotice) return { kind: 'ignore', reason: 'No request to stop' };
        await options.beforeNotice();
        return { kind: 'accept', title: 'Unexpected route', scope: 'New work', reason: 'A notice cannot authorize this' };
      }
      if (input.type === 'report') {
        if (input.summary !== facts(input.trigger) || input.purpose !== 'answer') throw new Error('Unexpected report');
        return options.silent ? unsubmitted('report', `Unsubmitted ${input.summary}`) : { kind: 'reply', text: answer(input.trigger) };
      }
      throw new Error('Unexpected main turn');
    }
    const { type, ticket, original, followups, resumed } = envelope as Work;
    workers.push({ type, ticket, original, followups, ...(resumed ? { resumed: true } : {}), session });
    const target = followups[0] ?? original[0]!;
    if (followups[0]?.id === options.handback && options.handback) {
      return { kind: 'handback', text: 'Requires a different task' };
    }
    await options.beforeAnswer?.(target);
    return { kind: 'ready', purpose: 'answer', text: facts(target) };
  };
  return { run, workers, main };
}

function expectAnswers(drafts: OutboundMessage[], expected: [Message, string][]) {
  const replies = drafts.filter(draft => draft.kind === 'reply');
  expect(replies).toHaveLength(expected.length);
  for (const [message, ticketId] of expected) {
    expect(replies.find(reply => reply.channel.address.messageId === message.id)).toMatchObject({
      ticketId, text: answer(content(message)),
      channel: { source: 'local', thread: message.thread, address: { messageId: message.id } },
    });
  }
}

test('one main rewrites answers across threads whose independent workers persist after restart', async () => {
  using db = new Database(':memory:');
  const script = scriptedTurn();
  let bus = messages(db, undefined, script.run);
  const first = local('first');
  const second = local('second');
  const third = local('third');
  const firstReply = local('first-reply', first.thread);
  const secondReply = local('second-reply', second.thread);
  const callsFor = (root: Message) => script.workers.filter(call => call.original[0]?.id === key('local', root.id));

  try {
    bus.receive('local', first);
    bus.receive('local', second);
    await bus.wake();

    expect(script.workers).toHaveLength(2);
    const firstWorker = callsFor(first)[0]!;
    const secondWorker = callsFor(second)[0]!;
    expect(firstWorker).toMatchObject({ type: 'work', original: [content(first)], followups: [] });
    expect(secondWorker).toMatchObject({ type: 'work', original: [content(second)], followups: [] });
    expect(firstWorker.ticket).not.toBe(secondWorker.ticket);
    expect(firstWorker.session).not.toBe(secondWorker.session);
    expect(bus.repo.tickets.get(firstWorker.ticket)?.ended?.outcome).toBe('completed');
    expect(bus.repo.tickets.get(secondWorker.ticket)?.ended?.outcome).toBe('completed');
    const decisions = bus.decisions.list().map(decision => decision.id);
    expect(decisions).toHaveLength(2);

    await bus.close();
    bus = messages(db, undefined, script.run);
    bus.receive('local', firstReply);
    bus.receive('local', secondReply);
    bus.receive('local', third);
    await bus.wake();

    const thirdWorker = callsFor(third)[0]!;
    expect(thirdWorker).toMatchObject({ type: 'work', original: [content(third)], followups: [] });
    // One main session across every Eval, including the one evaluated after the host came back.
    expect(new Set(script.main.map(call => call.session)).size).toBe(1);
    expect(script.main.filter(call => call.envelope.type === 'candidate')).toHaveLength(3);
    expect(bus.decisions.list()).toHaveLength(3);
    expect(bus.repo.tickets.list()).toHaveLength(3);
    expect(script.workers).toHaveLength(5);
    expect(callsFor(first)).toHaveLength(2);
    expect(callsFor(second)).toHaveLength(2);
    expect(callsFor(first)![1]).toMatchObject({
      ticket: firstWorker.ticket, session: firstWorker.session,
      original: [content(first)], followups: [content(firstReply)], resumed: true,
    });
    expect(callsFor(second)![1]).toMatchObject({
      ticket: secondWorker.ticket, session: secondWorker.session,
      original: [content(second)], followups: [content(secondReply)], resumed: true,
    });
    expectAnswers(bus.drafts.list(), [
      [first, firstWorker.ticket], [second, secondWorker.ticket], [third, thirdWorker.ticket],
      [firstReply, firstWorker.ticket], [secondReply, secondWorker.ticket],
    ]);
  } finally {
    await bus.close();
  }
});

test('every local follow-up queued during a worker turn gets its own answer on the same ticket', async () => {
  using db = new Database(':memory:');
  const root = local('root');
  const first = local('reply-one', root.thread);
  const second = local('reply-two', root.thread);
  const original = content(root);
  const started = Promise.withResolvers<'worker started'>();
  const release = Promise.withResolvers<void>();
  const script = scriptedTurn({
    beforeAnswer(target) {
      if (target.id !== original.id) return;
      started.resolve('worker started');
      return release.promise;
    },
  });
  const bus = messages(db, undefined, script.run);

  try {
    bus.receive('local', root);
    const drain = bus.wake();
    expect(await Promise.race([started.promise, drain])).toBe('worker started');
    bus.receive('local', first);
    bus.receive('local', second);
    const settled = bus.wake();
    release.resolve();
    await settled;

    const initial = script.workers[0]!;
    expect(initial.original).toMatchObject([original]);
    expect(initial.followups).toEqual([]);
    expect(script.workers).toHaveLength(3);
    for (const turn of script.workers.slice(1)) {
      expect(turn).toMatchObject({ ticket: initial.ticket, session: initial.session, original: [original] });
    }
    expect(script.workers.slice(1).map(turn => turn.followups.map(input => input.id)))
      .toEqual([[content(first).id], [content(second).id]]);
    expect(script.main.filter(call => call.envelope.type === 'candidate')).toHaveLength(1);
    expect(bus.decisions.list()).toHaveLength(1);
    expect(bus.repo.tickets.list().map(ticket => ticket.id)).toEqual([initial.ticket]);
    expectAnswers(bus.drafts.list(), [[root, initial.ticket], [first, initial.ticket], [second, initial.ticket]]);
  } finally {
    release.resolve();
    await bus.close();
  }
});

test('an unrelated question on a completed ticket gets a new worker and closes the resumed round', async () => {
  using db = new Database(':memory:');
  const root = { ...local('original'), text: 'Hello' };
  const next = { ...local('separate-task', root.thread), text: 'What is the status of the release?' };
  const script = scriptedTurn({ handback: content(next).id });
  const bus = messages(db, undefined, script.run);

  try {
    bus.receive('local', root);
    await bus.wake();
    const original = bus.repo.tickets.list()[0]!;
    bus.receive('local', next);
    await bus.wake();

    const returned = bus.repo.triggers.disposition(content(next).id);
    expect(returned?.handbacks).toMatchObject([{ ticketId: original.id, reason: 'Requires a different task' }]);
    const candidates = script.main.flatMap(({ envelope }) => envelope.type === 'candidate' ? [envelope.messages] : []);
    expect(candidates).toEqual([[content(root)], [content(next)]]);
    expect(bus.repo.tickets.list()).toHaveLength(2);
    const reassigned = bus.repo.tickets.list().find(ticket => ticket.origin.triggerId === content(next).id)!;
    expect(reassigned.id).not.toBe(original.id);
    expect(script.workers.filter(work => work.ticket === original.id)).toMatchObject([
      { followups: [] },
      { resumed: true, followups: [content(next)] },
    ]);
    const ended = bus.repo.tickets.get(original.id)!;
    expect(ended.ended?.outcome).toBe('dropped');
    expect(ended.assignments.at(-1)?.report).toMatchObject({ state: 'dropped', summary: 'Requires a different task' });
    expect(script.workers.filter(work => work.ticket === reassigned.id)).toMatchObject([
      { original: [content(next)], followups: [] },
    ]);
    expectAnswers(bus.drafts.list(), [[root, original.id], [next, reassigned.id]]);
  } finally {
    await bus.close();
  }
});

test('follow-ups waiting on a paused ticket each get a notice without blocking ordinary execution', async () => {
  using db = new Database(':memory:');
  const root = local('resume-root');
  const first = local('resume-first', root.thread);
  const second = local('resume-second', root.thread);
  const suspended = Promise.withResolvers<void>();
  const workerContinued = Promise.withResolvers<string>();
  const script = scriptedTurn({
    beforeNotice: () => suspended.promise,
    beforeAnswer(target) { if (target.id !== content(root).id) workerContinued.resolve(target.id); return undefined; },
  });
  const bus = messages(db, undefined, script.run);
  try {
    bus.receive('local', root);
    await bus.wake();
    const ticket = bus.repo.tickets.list()[0]!;
    expect(ticket.ended?.outcome).toBe('completed');
    bus.settings.update({ paused: true });
    bus.receive('local', first);
    bus.receive('local', second);
    await bus.wake();
    expect(bus.repo.tickets.get(ticket.id)?.ended?.outcome).toBe('completed');

    bus.settings.update({ paused: false });
    const drain = bus.wake();
    expect(await Promise.race([workerContinued.promise, drain])).toBe(content(first).id);
    suspended.resolve();
    await drain;
    expect(bus.receive('local', first)).toBe('duplicate');
    await bus.wake();

    const notices = script.main.flatMap(({ envelope }) => envelope.type === 'followup' ? envelope.messages : []);
    expect(notices.map(item => item.id).sort()).toEqual([content(first).id, content(second).id].sort());
    expect(bus.decisions.list().map(decision => decision.kind)).toEqual(['accept']);
    expectAnswers(bus.drafts.list(), [[root, ticket.id], [first, ticket.id], [second, ticket.id]]);
  } finally {
    suspended.resolve();
    await bus.close();
  }
});

test('a silent main relay does not publish a worker summary or an unsubmitted answer', async () => {
  using db = new Database(':memory:');
  const root = local('silent-answer');
  const script = scriptedTurn({ silent: true });
  const bus = messages(db, undefined, script.run);
  try {
    bus.receive('local', root);
    await bus.wake();
    expect(bus.repo.tickets.list()[0]?.ended?.outcome).toBe('completed');
    expect(script.main.some(({ envelope }) => envelope.type === 'report')).toBe(true);
    expect(bus.drafts.list()).toEqual([]);
  } finally {
    await bus.close();
  }
});
