import { Database } from 'bun:sqlite';
import { expect, test } from 'bun:test';
import { Engine, MemoryRepositories, key, latestAssignment, threadKey, type Repositories, type Strength, type Trigger }
  from '../../../../dsh-superagent-prototype/src/core/index.ts';
import { IM_WORDS, NOTE_WORDS } from '../../../../dsh-superagent-prototype/src/infra/text.ts';
import { applyRoute, candidateEnvelope, followupEnvelope, mayStop } from '../../../src/app/routing/assessment.ts';
import { messages } from '../../../src/app/orchestration.ts';
import type { TurnResult } from '../../../src/app/actions.ts';

const actor = { source: 'feishu', id: 'ou_owner' };
const other = { source: 'feishu', id: 'ou_other' };
const home = { source: 'feishu', id: 'oc_home:om_root' };
const elsewhere = { source: 'feishu', id: 'oc_other:om_other_root' };
const shared = { source: 'feishu', id: 'oc_shared:om_shared_root' };
const validAccept = { kind: 'accept', title: 'Summarize', scope: 'Summarize this message in this thread', reason: 'Direct request' } satisfies TurnResult;

function evaluate(engine: Engine, triggerId: string) {
  engine.evaluateDue();
  const candidate = engine.candidate(triggerId);
  if (!candidate) throw new Error(`No candidate for ${triggerId}`);
  return candidate;
}

function decisionFor(repo: Repositories, triggerId: string) {
  const id = repo.triggers.disposition(triggerId)?.decisionId;
  return id ? repo.decisions.get(id) : undefined;
}

function domain(strength: Strength | ((trigger: Trigger) => Strength) = 'explicit') {
  const repo = new MemoryRepositories();
  let at = Date.UTC(2026, 0, 1), seq = 0;
  const now = () => new Date(at++).toISOString();
  const idle = () => {};
  const version = 'dispatch-test';
  const engine = new Engine({
    repo, now, scope: { scope: () => ({ listened: true, observed: false }) },
    policy: () => ({ version, paused: false, evalTimeoutMs: 120_000,
      gate: trigger => trigger.human && trigger.addressed === 'direct'
        ? { admissible: true, strength: typeof strength === 'function' ? strength(trigger) : strength,
          basis: { via: 'addressed', addressed: 'direct', sender: trigger.actor.id, source: trigger.source } }
        : { admissible: false, reason: 'not_direct' },
      admitsInferred: () => false,
      revalidate: mandate => mandate.policyVersion === version && mandate.strength === 'explicit',
    }),
    assessor: { request: idle }, executor: { start: idle, deliver: idle, stop: idle },
    outbox: { send: idle, status: () => undefined, withdraw: idle },
  });
  function receive(text: string, thread = home, sender = actor, human = true) {
    const messageId = `om_${++seq}`;
    const trigger: Trigger = { id: key(thread.source, messageId), source: thread.source, threads: [thread], actor: sender,
      human, addressed: 'direct', at: now(), text, channel: { source: thread.source, thread: thread.id, address: { messageId } }, meta: {} };
    if (engine.receive(trigger) !== 'stored') throw new Error(`Trigger ${trigger.id} was not stored`);
    return trigger;
  }
  function open(thread = home, sender = actor) {
    const origin = receive('Please summarize the message', thread, sender);
    const { evalId } = evaluate(engine, origin.id);
    const decision = engine.decide(origin.id, { ...validAccept, evalId });
    const ticket = decision.ticketId && repo.tickets.get(decision.ticketId);
    if (!ticket) throw new Error(`No ticket from ${origin.id}`);
    return ticket;
  }
  return { repo, engine, receive, open };
}

test('candidateEnvelope exposes only same principal tickets and their handbacks', () => {
  const { repo, engine, open, receive } = domain();
  const same = open();
  const foreign = open(elsewhere, other);
  engine.bindThread(same.id, shared, false);
  engine.bindThread(foreign.id, shared, false);
  const trigger = receive('Please summarize this message', shared);
  engine.handback(foreign.id, trigger.id, 'Different principal');
  engine.handback(same.id, trigger.id, 'Beyond scope');
  const candidate = evaluate(engine, trigger.id);
  expect(candidateEnvelope(repo, candidate)).toEqual({
    type: 'candidate', evalId: candidate.evalId, triggerId: trigger.id, thread: threadKey(shared), strength: 'explicit',
    messages: [{ id: trigger.id, text: trigger.text }],
    tickets: [{ id: same.id, title: same.title, ended: false, stopped: false, handedBack: true }],
    handbacks: [{ ticketId: same.id, reason: 'Beyond scope' }],
  });
});

test('followupEnvelope presents owning tickets; candidates and foreign owners are not presented', () => {
  const { repo, engine, open, receive } = domain();
  const own = open();
  const context = open(elsewhere);
  engine.followForContext(context.id, home);
  const followup = receive('Follow-up: also check tone');
  engine.evaluateDue();
  expect(engine.candidate(followup.id)).toBeUndefined();
  expect(followupEnvelope(repo, followup)).toEqual({ type: 'followup', messages: [{ id: followup.id, text: followup.text }],
    tickets: [{ id: own.id, title: own.title, ended: false, stopped: false }] });
  expect(followupEnvelope(repo, receive('Unrelated', home, actor, false))).toBeUndefined();
  expect(followupEnvelope(repo, receive('Same thread but a different author', home, other))).toBeUndefined();
  expect(followupEnvelope(repo, receive('Not in a subscribed thread', shared))).toBeUndefined();
});

test('applyRoute accepts an explicit request and persists the routing note and acknowledgement', async () => {
  using db = new Database(':memory:');
  const bus = messages(db);
  try {
    const message = { id: 'om_1', thread: home.id, sender: actor.id, text: 'Please summarize this message' };
    bus.receive('feishu', message);
    const triggerId = key('feishu', message.id);
    const { evalId } = evaluate(bus.engine, triggerId);
    const acknowledgement = '好的，我会完成摘要', note = '沿用原线程的口径';
    applyRoute(bus.engine, bus.repo, triggerId, evalId, { ...validAccept, acknowledgement, note });
    const decision = decisionFor(bus.repo, triggerId);
    expect(decision).toMatchObject({ kind: 'accept', evalId, mandate: { scope: validAccept.scope } });
    expect(bus.repo.tickets.list()).toMatchObject([{ id: decision?.ticketId, title: validAccept.title, undelivered: [],
      inputs: [{ kind: 'note', text: note }] }]);
    expect(bus.drafts.list()).toMatchObject([{ kind: 'acknowledgement', ticketId: decision?.ticketId, text: acknowledgement,
      channel: { source: 'feishu', thread: message.thread, address: { messageId: message.id } } }]);
  } finally {
    await bus.close();
  }
});

test.each([
  { acknowledgement: 'word '.repeat(IM_WORDS + 1) },
  { acknowledgement: '   ' },
  { note: 'word '.repeat(NOTE_WORDS + 1) },
  { scope: '   ' },
])('applyRoute refuses accept with an invalid acknowledgement, note or scope (%j)', fields => {
  const { repo, engine, receive } = domain();
  const trigger = receive('Please summarize this message');
  const { evalId } = evaluate(engine, trigger.id);
  applyRoute(engine, repo, trigger.id, evalId, { ...validAccept, ...fields });
  expect(decisionFor(repo, trigger.id)).toMatchObject({ kind: 'unavailable', evalId });
  expect(repo.tickets.list()).toEqual([]);
});

test('applyRoute stops a handed-back ticket from reattaching', () => {
  const { repo, engine, open, receive } = domain();
  const ticket = open();
  const trigger = receive(`继续处理 ${ticket.id}`);
  engine.handback(ticket.id, trigger.id, 'Beyond scope');
  const { evalId } = evaluate(engine, trigger.id);
  const before = repo.tickets.get(ticket.id)?.inputs;
  applyRoute(engine, repo, trigger.id, evalId, { kind: 'attach', ticketId: ticket.id, reason: 'Names the ticket' });
  expect(decisionFor(repo, trigger.id)).toMatchObject({ kind: 'unavailable', evalId });
  expect(repo.tickets.get(ticket.id)?.inputs).toEqual(before);
  expect(followupEnvelope(repo, trigger)).toBeUndefined();
});

test('applyRoute attaches a uniquely referenced ticket across threads and preserves the note', () => {
  const { repo, engine, open, receive } = domain();
  const ticket = open();
  const trigger = receive(`请看 ${ticket.id}，继续补充摘要`, elsewhere);
  const candidate = evaluate(engine, trigger.id);
  expect(candidateEnvelope(repo, candidate)).toMatchObject({ tickets: [{ id: ticket.id, reference: 'id' }] });
  const note = 'Keep the same style';
  applyRoute(engine, repo, trigger.id, candidate.evalId, { kind: 'attach', ticketId: ticket.id, reason: 'Names the ticket', note });
  expect(engine.candidate(trigger.id)).toBeUndefined();
  expect(repo.threads.get(threadKey(elsewhere))?.subscriptions).toEqual([ticket.id]);
  expect(repo.triggers.disposition(trigger.id)?.fanout).toEqual([ticket.id]);
  expect(repo.tickets.get(ticket.id)?.inputs).toMatchObject([{ kind: 'trigger', triggerId: trigger.id, note }]);
});

test('applyRoute resumes completed work on an explicit cross-thread follow-up to the change just made', () => {
  const { repo, engine, open, receive } = domain();
  const ticket = open();
  engine.assignmentStarted(ticket.id, latestAssignment(ticket)!.id);
  const completed = engine.report(ticket.id, { state: 'ready', summary: 'Summary complete' });
  expect(completed.ended).toMatchObject({ by: 'executor', outcome: 'completed' });
  const trigger = receive('Extend the change you just made with one more bullet', elsewhere);
  const candidate = evaluate(engine, trigger.id);
  expect(candidateEnvelope(repo, candidate)).toMatchObject({ tickets: [{ id: ticket.id, ended: true, stopped: false, reference: 'change' }] });
  applyRoute(engine, repo, trigger.id, candidate.evalId, { kind: 'attach', ticketId: ticket.id, reason: 'Refers to the completed work' });
  const resumed = repo.tickets.get(ticket.id);
  expect(resumed?.ended).toBeUndefined();
  expect(resumed?.mandate).toEqual(ticket.mandate);
  expect(resumed?.assignments.map(assignment => assignment.state)).toEqual(['ended', 'pending']);
  expect(resumed?.inputs).toMatchObject([{ kind: 'trigger', triggerId: trigger.id }, { kind: 'resumed', triggerId: trigger.id }]);
  expect(repo.triggers.disposition(trigger.id)?.fanout).toEqual([ticket.id]);
});

test.each(['vague', 'foreign', 'stopped', 'ambiguous', 'long note'])(
  'applyRoute refuses an ineligible attachment (%s)', reason => {
    const { repo, engine, open, receive } = domain();
    const ticket = open(home, reason === 'foreign' ? other : actor);
    if (reason === 'stopped') engine.stopTicket(ticket.id);
    const text = reason === 'vague' ? '继续补充摘要'
      : reason === 'ambiguous' ? `继续处理 ${ticket.id} 或 ${open(shared).id}` : `继续处理 ${ticket.id}`;
    const trigger = receive(text, elsewhere);
    const { evalId } = evaluate(engine, trigger.id);
    applyRoute(engine, repo, trigger.id, evalId, { kind: 'attach', ticketId: ticket.id, reason,
      ...(reason === 'long note' ? { note: 'word '.repeat(NOTE_WORDS + 1) } : {}) });
    expect(decisionFor(repo, trigger.id)).toMatchObject({ kind: 'unavailable', evalId });
    expect(repo.triggers.disposition(trigger.id)?.fanout).toEqual([]);
    expect(repo.tickets.get(ticket.id)?.inputs).toEqual([]);
  });

test('applyRoute stops one open ticket on a bare explicit candidate stop', () => {
  const { repo, engine, open, receive } = domain();
  const ticket = open();
  engine.followForContext(ticket.id, elsewhere);
  const trigger = receive('stop', elsewhere);
  const { evalId } = evaluate(engine, trigger.id);
  applyRoute(engine, repo, trigger.id, evalId, { kind: 'stop', ticketId: ticket.id, reason: 'User asked to stop' });
  expect(decisionFor(repo, trigger.id)).toMatchObject({ kind: 'stop', evalId, ticketId: ticket.id });
  expect(repo.tickets.get(ticket.id)?.ended).toMatchObject({ by: 'human', outcome: 'stopped' });
});

test('applyRoute stops a uniquely named cross-thread ticket even without a local subscription', () => {
  const { repo, engine, open, receive } = domain();
  const ticket = open();
  const trigger = receive(`Please stop ticket \`${ticket.id}\`.`, elsewhere);
  const { evalId } = evaluate(engine, trigger.id);
  applyRoute(engine, repo, trigger.id, evalId, { kind: 'stop', ticketId: ticket.id, reason: 'User named the ticket' });
  expect(decisionFor(repo, trigger.id)).toMatchObject({ kind: 'stop', evalId, ticketId: ticket.id });
  expect(repo.tickets.get(ticket.id)?.ended).toMatchObject({ by: 'human', outcome: 'stopped' });
});

test.each([
  'How is it going?', 'Do not stop', 'stop is a command', 'If the draft is complete, stop', '不要停止这个任务',
  'The example shows: continue, stop.', 'Tell them to say, “stop”.', 'Stop?', 'stop @ticket',
  'Stop after the draft is complete', '> Stop',
])(
  'applyRoute does not mistake "%s" for a stop on a sole owned ticket', text => {
    const { repo, engine, open, receive } = domain();
    const ticket = open();
    const trigger = receive(text);
    expect(mayStop(text)).toBe(false);
    expect(engine.candidate(trigger.id)).toBeUndefined();
    applyRoute(engine, repo, trigger.id, undefined, { kind: 'stop', ticketId: ticket.id, reason: 'Proposed stop' });
    expect(decisionFor(repo, trigger.id)).toBeUndefined();
    expect(repo.tickets.get(ticket.id)?.ended).toBeUndefined();

    engine.followForContext(ticket.id, elsewhere);
    const candidateTrigger = receive(text, elsewhere);
    const { evalId } = evaluate(engine, candidateTrigger.id);
    applyRoute(engine, repo, candidateTrigger.id, evalId, { kind: 'stop', ticketId: ticket.id, reason: 'Proposed stop' });
    expect(decisionFor(repo, candidateTrigger.id)).toMatchObject({ kind: 'unavailable', evalId });
    expect(repo.tickets.get(ticket.id)?.ended).toBeUndefined();
  });

test.each([
  'Please stop ticket `$TICKET`.',
  'Stop $TICKET',
  'Could you stop "Summarize", please?',
  '请停止工单「Summarize」。',
  "Cancel 'Summarize'",
  'Please stop ticket:\n> Summarize',
  'Thanks, stop it.',
])('a directly addressed stop ends its ticket: %s', template => {
  const { repo, engine, open, receive } = domain();
  const ticket = open();
  const text = template.replace('$TICKET', ticket.id);
  const trigger = receive(text);
  expect(mayStop(text)).toBe(true);
  applyRoute(engine, repo, trigger.id, undefined, { kind: 'stop', ticketId: ticket.id, reason: 'User requested stop' });
  expect(decisionFor(repo, trigger.id)).toMatchObject({ kind: 'stop', ticketId: ticket.id });
  expect(repo.tickets.get(ticket.id)?.ended).toMatchObject({ by: 'human', outcome: 'stopped' });
});

test('a potential stop with an unknown quoted reference cannot stop the sole owned ticket', () => {
  const { repo, engine, open, receive } = domain();
  const ticket = open();
  const trigger = receive('Please stop "Unrelated work".');
  expect(mayStop(trigger.text)).toBe(true);
  applyRoute(engine, repo, trigger.id, undefined, { kind: 'stop', ticketId: ticket.id, reason: 'Guessed ticket' });
  expect(repo.tickets.get(ticket.id)?.ended).toBeUndefined();
  expect(decisionFor(repo, trigger.id)).toBeUndefined();
});

test('applyRoute refuses a bare stop when several open tickets could be meant', () => {
  const { repo, engine, open, receive } = domain();
  const one = open(), two = open(elsewhere);
  for (const ticket of [one, two]) engine.followForContext(ticket.id, shared);
  const trigger = receive('stop it', shared);
  const { evalId } = evaluate(engine, trigger.id);
  applyRoute(engine, repo, trigger.id, evalId, { kind: 'stop', ticketId: two.id, reason: 'Ambiguous target' });
  expect(decisionFor(repo, trigger.id)).toMatchObject({ kind: 'unavailable', evalId });
  expect(repo.tickets.open()).toHaveLength(2);
});

test('applyRoute refuses a follow-up stop aimed at an unowned ticket', () => {
  const { repo, engine, open, receive } = domain();
  const owned = open(), unowned = open(elsewhere);
  const trigger = receive('stop');
  engine.evaluateDue();
  expect(engine.candidate(trigger.id)).toBeUndefined();
  applyRoute(engine, repo, trigger.id, undefined, { kind: 'stop', ticketId: unowned.id, reason: 'Wrong ticket' });
  expect(decisionFor(repo, trigger.id)).toBeUndefined();
  expect(repo.tickets.open()).toHaveLength(2);
  applyRoute(engine, repo, trigger.id, undefined, { kind: 'stop', ticketId: owned.id, reason: 'Stop this work' });
  expect(decisionFor(repo, trigger.id)).toMatchObject({ kind: 'stop', ticketId: owned.id });
  expect(repo.tickets.get(owned.id)?.ended).toMatchObject({ by: 'human', outcome: 'stopped' });
  expect(repo.tickets.get(unowned.id)?.ended).toBeUndefined();
});

test('inferred candidates see the same-source batch as context but cannot route a direct accept', () => {
  const { repo, engine, receive } = domain('inferred');
  const context = receive('Build failed after the change', home, other, false);
  const trigger = receive('Please summarize this message');
  const candidate = evaluate(engine, trigger.id);
  expect(candidateEnvelope(repo, candidate)).toMatchObject({
    triggerId: trigger.id, strength: 'inferred', messages: [
      { id: context.id, text: context.text, actor: other, human: false },
      { id: trigger.id, text: trigger.text, actor, human: true },
    ],
  });
  applyRoute(engine, repo, trigger.id, candidate.evalId, validAccept);
  expect(decisionFor(repo, trigger.id)).toMatchObject({ kind: 'unavailable', evalId: candidate.evalId });
  expect(repo.tickets.list()).toEqual([]);
});

test('an inferred candidate cannot stop an explicitly named ticket', () => {
  const { repo, engine, open, receive } = domain(t => t.text.startsWith('Stop ') ? 'inferred' : 'explicit');
  const ticket = open();
  const trigger = receive(`Stop ${ticket.id}`, elsewhere);
  const { evalId } = evaluate(engine, trigger.id);
  applyRoute(engine, repo, trigger.id, evalId, { kind: 'stop', ticketId: ticket.id, reason: 'Named the ticket' });
  expect(decisionFor(repo, trigger.id)).toMatchObject({ kind: 'unavailable', evalId });
  expect(repo.tickets.get(ticket.id)?.ended).toBeUndefined();
});

test('a non-primary batch member cannot borrow the primary request’s stop authority', () => {
  const { repo, engine, open, receive } = domain();
  const ticket = open();
  const stop = receive(`Stop ${ticket.id}`, elsewhere);
  const primary = receive('Please summarize this message', elsewhere);
  const candidate = evaluate(engine, primary.id);
  applyRoute(engine, repo, stop.id, candidate.evalId, { kind: 'stop', ticketId: ticket.id, reason: 'Not the primary' });
  expect(repo.tickets.get(ticket.id)?.ended).toBeUndefined();
  expect(engine.candidate(primary.id)?.evalId).toBe(candidate.evalId);
});

test('applyRoute ignores a stale eval and refuses an accept from a mixed-author batch', () => {
  const { repo, engine, receive } = domain();
  receive('Foreign message', home, other);
  const trigger = receive('Please summarize this message');
  const candidate = evaluate(engine, trigger.id);
  expect(candidateEnvelope(repo, candidate)).toMatchObject({ messages: [{ id: trigger.id, text: trigger.text }] });
  applyRoute(engine, repo, trigger.id, key('stale eval'), validAccept);
  expect(decisionFor(repo, trigger.id)).toBeUndefined();
  expect(engine.candidate(trigger.id)?.evalId).toBe(candidate.evalId);
  applyRoute(engine, repo, trigger.id, candidate.evalId, validAccept);
  expect(decisionFor(repo, trigger.id)).toMatchObject({ kind: 'unavailable', evalId: candidate.evalId });
  expect(repo.tickets.list()).toEqual([]);
});
