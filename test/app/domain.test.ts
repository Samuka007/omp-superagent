import { Database } from 'bun:sqlite';
import { expect, test } from 'bun:test';
import { key } from '../../../dsh-superagent-prototype/src/core/index.ts';
import { messages } from '../../src/app/orchestration.ts';
import type { DeliveryEvents, TurnResult } from '../../src/app/actions.ts';

const dm = { id: 'om_1', thread: 'oc_test:om_1', sender: 'ou_owner', text: '概括这条消息' };
const accepted = { kind: 'accept', title: '摘要', scope: '只做摘要', reason: '用户要求' } as const;
const first = key('feishu', dm.id);

test('one decision per batch; completed work resumes on its own thread without another Eval', () => {
  using db = new Database(':memory:');
  const bus = messages(db);
  bus.receive('feishu', dm);
  expect(bus.receive('feishu', dm)).toBe('duplicate');
  bus.receive('feishu', { ...dm, id: 'om_2', text: '一句话' });
  bus.engine.evaluateDue();
  const candidate = bus.engine.candidate(first)!;
  expect(candidate.triggers.map(t => t.text)).toEqual(['概括这条消息', '一句话']);
  const decision = bus.engine.decide(first, { ...accepted, evalId: candidate.evalId });
  const id = decision.ticketId!;
  const ticket = bus.repo.tickets.get(id)!;
  bus.engine.assignmentStarted(id, ticket.assignments[0]!.id);
  bus.engine.report(id, { state: 'ready', answers: first, summary: '已概括' });
  const reply = bus.engine.reply({ purpose: 'answer', triggerId: first, ticketId: id, text: '已概括' });
  expect(bus.drafts.get(reply.id)?.channel.address.messageId).toBe('om_1');
  expect(bus.repo.tickets.get(id)?.ended?.outcome).toBe('completed');

  const resumed = messages(db);
  resumed.receive('feishu', { ...dm, id: 'om_3', text: '另一件事：今天有哪些会议？' });
  resumed.engine.evaluateDue();
  expect(resumed.repo.tickets.get(id)?.ended).toBeUndefined();
  expect(resumed.repo.tickets.get(id)?.assignments.map(a => a.state)).toEqual(['ended', 'pending']);
  const followup = key('feishu', 'om_3');
  expect(resumed.repo.triggers.disposition(followup)?.fanout).toEqual([id]);
  expect(resumed.engine.candidate(followup)).toBeUndefined();
  expect(resumed.decisions.list().map(d => d.evalId)).toEqual([candidate.evalId]);
  const assignment = resumed.repo.tickets.get(id)!.assignments.at(-1)!;
  resumed.engine.assignmentStarted(id, assignment.id);
  const inputIds = resumed.repo.tickets.get(id)!.undelivered;
  resumed.engine.inputsDelivered(id, assignment.id, inputIds);
  resumed.engine.inputsRead(id, inputIds);
  resumed.engine.handback(id, followup, '超出范围');
  // Releasing a message alone does not end the ticket; the resumed worker ends its round.
  expect(resumed.repo.tickets.get(id)?.ended).toBeUndefined();
  resumed.engine.report(id, { state: 'dropped', summary: '已交还另一件事' });
  resumed.engine.evaluateDue();
  expect(resumed.repo.tickets.get(id)?.ended?.outcome).toBe('dropped');
  expect(resumed.engine.candidate(followup)?.triggers.map(t => t.id)).toEqual([followup]);
});

test('a human stop withdraws the subscription; late decisions cannot create work', () => {
  using db = new Database(':memory:');
  const { receive, engine, repo } = messages(db);
  receive('feishu', dm);
  engine.evaluateDue();
  const evalId = engine.candidate(first)!.evalId;
  const id = engine.decide(first, { ...accepted, evalId }).ticketId!;
  engine.stopTicket(id);
  receive('feishu', { ...dm, id: 'om_new' });
  engine.evaluateDue();
  const next = key('feishu', 'om_new');
  expect(engine.candidate(next)?.triggers.map(t => t.id)).toEqual([next]);
  expect(() => engine.decide(next, { ...accepted, evalId })).toThrow();
  expect(repo.tickets.open()).toEqual([]);
});

test('the Eval deadline starts on delivery and cannot be extended by a repeated acceptance event', async () => {
  using db = new Database(':memory:');
  const dispatched = Promise.withResolvers<DeliveryEvents>();
  const complete = Promise.withResolvers<TurnResult>();
  const bus = messages(db, undefined, async (_, __, ___, ____, events) => {
    dispatched.resolve(events);
    return complete.promise;
  });

  try {
    bus.receive('feishu', dm);
    const drain = bus.wake();
    const delivery = await Promise.race([dispatched.promise, drain]);
    if (!delivery) throw new Error('No candidate was dispatched');
    const evaluation = () => bus.engine.candidate(first)!.thread.evaluating!;
    expect(evaluation().delivered).toBeUndefined();
    delivery.accepted();
    const { delivered, deadline } = evaluation();
    expect(Date.parse(deadline) - Date.parse(delivered!)).toBe(bus.settings.policy().evalTimeoutMs);
    delivery.accepted();
    expect(evaluation()).toMatchObject({ delivered, deadline });
    complete.resolve({ kind: 'ignore', reason: 'Nothing requested' });
    await drain;
  } finally {
    complete.resolve({ kind: 'ignore', reason: 'Nothing requested' });
    await bus.close();
  }
});

test('routing elsewhere releases an active candidate and its late accept cannot launch a ticket', async () => {
  using db = new Database(':memory:');
  const dispatched = Promise.withResolvers<AbortSignal>();
  const canceled = Promise.withResolvers<void>();
  const complete = Promise.withResolvers<TurnResult>();
  const bus = messages(db, undefined, async (role, _, __, signal, events) => {
    if (role === 'worker') return { kind: 'waiting', text: 'Waiting on more input' };
    events.accepted();
    signal.addEventListener('abort', () => canceled.resolve(), { once: true });
    dispatched.resolve(signal);
    return complete.promise;
  });
  const next = { ...dm, id: 'om_independent', thread: 'oc_test:independent' };
  const trigger = key('feishu', next.id);

  try {
    bus.receive('feishu', dm);
    bus.engine.evaluateDue();
    const ticket = bus.engine.decide(first, { ...accepted, evalId: bus.engine.candidate(first)!.evalId }).ticketId!;
    bus.receive('feishu', next);
    const drain = bus.wake();
    const assessment = await Promise.race([dispatched.promise, drain]);
    if (!assessment) throw new Error('No candidate was dispatched');
    bus.engine.attach(ticket, trigger);
    await Promise.race([canceled.promise, drain]);
    expect(assessment.aborted).toBe(true);
    complete.resolve(accepted);
    await drain;

    expect(bus.repo.tickets.list().map(item => item.id)).toEqual([ticket]);
    expect(bus.decisions.list().filter(decision => decision.kind === 'accept')).toHaveLength(1);
    expect(bus.repo.triggers.disposition(trigger)?.fanout).toEqual([ticket]);
  } finally {
    complete.resolve(accepted);
    await bus.close();
  }
});

test('a follow-up handed back by two workers takes one Eval only after both release it', () => {
  using db = new Database(':memory:');
  const bus = messages(db);
  function accept(id: string) {
    bus.receive('feishu', { ...dm, id, thread: id });
    bus.engine.evaluateDue();
    const trigger = key('feishu', id);
    return bus.engine.decide(trigger, { ...accepted, evalId: bus.engine.candidate(trigger)!.evalId }).ticketId!;
  }
  const firstTicket = accept('om_first');
  const secondTicket = accept('om_second');
  for (const ticket of [firstTicket, secondTicket]) bus.engine.bindThread(ticket, { source: 'feishu', id: 'shared' }, false);
  const triggerId = 'om_shared';
  const followup = key('feishu', triggerId);
  bus.receive('feishu', { ...dm, id: triggerId, thread: 'shared' });
  expect(bus.engine.handback(firstTicket, followup, 'Not the first scope')).toBe(false);
  bus.engine.evaluateDue();
  expect(bus.engine.candidate(followup)).toBeUndefined();
  expect(bus.engine.handback(secondTicket, followup, 'Not the second scope')).toBe(true);
  bus.engine.evaluateDue();
  expect(bus.engine.candidate(followup)?.triggers.map(trigger => trigger.id)).toEqual([followup]);
  expect(bus.repo.triggers.disposition(followup)?.handbacks?.map(item => item.ticketId)).toEqual([firstTicket, secondTicket]);
});

test('withdrawing a queued attention rolls back with the replacement report', () => {
  using db = new Database(':memory:');
  const bus = messages(db);
  bus.receive('feishu', dm);
  bus.engine.evaluateDue();
  const ticket = bus.engine.decide(first, { ...accepted, evalId: bus.engine.candidate(first)!.evalId }).ticketId!;
  bus.engine.assignmentStarted(ticket, bus.repo.tickets.get(ticket)!.assignments[0]!.id);
  bus.engine.report(ticket, { state: 'blocked', summary: 'Waiting', askedBy: first, question: 'Which scope?' });
  const reply = bus.engine.reply({ purpose: 'attention', ticketId: ticket, question: 'Which scope?', text: 'Choose a scope' });
  const clear = () => bus.engine.report(ticket, { state: 'waiting', summary: 'Continuing', question: null });
  expect(() => bus.repo.atomic(() => {
    clear();
    throw new Error('rollback');
  })).toThrow('rollback');
  expect(bus.repo.tickets.get(ticket)?.attention?.question).toBe('Which scope?');
  expect(bus.drafts.get(reply.id)?.text).toBe('Choose a scope');
  clear();
  expect(bus.repo.tickets.get(ticket)?.attention).toBeUndefined();
  expect(bus.drafts.get(reply.id)).toBeUndefined();
});

test('a relay cannot answer a replacement attention that happens to have the same text', async () => {
  using db = new Database(':memory:');
  const question = 'Which scope?';
  const started = Promise.withResolvers<string>();
  const completion = Promise.withResolvers<TurnResult>();
  const bus = messages(db, undefined, async (role, _, envelope) => {
    if (role === 'worker') return { kind: 'blocked', text: 'Missing the scope', question };
    if (!envelope || typeof envelope !== 'object' || !('type' in envelope)) throw new Error('Missing main envelope');
    if (envelope.type === 'candidate') return accepted;
    if (!('ticket' in envelope) || typeof envelope.ticket !== 'string') throw new Error('Missing reported ticket');
    started.resolve(envelope.ticket);
    return completion.promise;
  });

  try {
    bus.receive('feishu', dm);
    const drain = bus.wake();
    const ticket = await Promise.race([started.promise, drain]);
    if (!ticket) throw new Error('No attention relay was dispatched');
    const previous = bus.repo.tickets.get(ticket)!.attention!;
    bus.engine.report(ticket, { state: 'waiting', summary: 'First question withdrawn', question: null });
    bus.engine.report(ticket, { state: 'blocked', summary: 'New review', askedBy: first, question });
    expect(bus.repo.tickets.get(ticket)?.attention?.id).not.toBe(previous.id);
    completion.resolve({ kind: 'reply', text: 'Reply to the original question' });
    await drain;
    expect(bus.drafts.list()).toEqual([]);
  } finally {
    completion.resolve({ kind: 'silent' });
    await bus.close();
  }
});

test('an inferred candidate can only accept through the current rules assessment', async () => {
  using db = new Database(':memory:');
  const rule = { id: 'copy', name: 'Copy fixes', instruction: 'Fix only the reported typo', enabled: true };
  const assessment = { mode: 'auto', rules: [rule] };
  const proposed = { kind: 'assessment', decision: 'accept', title: 'Fix typo', scope: 'One label',
    reason: 'Matches the copy rule', intent_evidence: 'The correct label is specified',
    direction: { implementation_requested: true, target_basis: 'specified', requires_design_decision: false, evidence: 'Use the provided spelling' },
    rule_assessments: [{ rule_id: rule.id, matched: true, reason: 'Only a label is affected' }] } as const;
  const seen: unknown[] = [];
  const bus = messages(db, undefined, async (role, _, envelope) => {
    if (role === 'worker') return { kind: 'waiting', text: 'Waiting' };
    const input = envelope as { triggerId: string; assessment: unknown };
    seen.push(input.assessment);
    return input.triggerId === key('local', 'plain') ? accepted : { ...proposed, rule_assessments: [...proposed.rule_assessments] };
  });

  try {
    bus.settings.update(assessment);
    for (const id of ['plain', 'assessed']) {
      bus.receive('local', { id, thread: id, sender: 'owner', addressed: null, text: 'Fix the label spelling' });
    }
    await bus.wake();
    expect(seen).toEqual([assessment, assessment]);
    expect(bus.decisions.list().map(decision => decision.kind)).toEqual(['unavailable', 'accept']);
    const [ticket] = bus.repo.tickets.list();
    expect(ticket?.origin.triggerId).toBe(key('local', 'assessed'));
    expect(ticket?.mandate.basis.rules).toEqual([rule.id]);
  } finally {
    await bus.close();
  }
});
