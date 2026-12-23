import { Database } from 'bun:sqlite';
import { expect, test } from 'bun:test';
import { Engine, followupOwners, key, latestAssignment, type Trigger } from '../../../../dsh-superagent-prototype/src/core/index.ts';
import type { DeliveryEvents, TurnResult } from '../../../src/app/actions.ts';
import { createExecutor, type ReportRun } from '../../../src/app/execution/executor.ts';
import { DeliveryFailure, TurnFailure } from '../../../src/app/execution/effects.ts';
import { storage, type Job } from '../../../src/infra/store.ts';
import { sourceMessages } from '../../../src/sources/trigger.ts';

function message(id: string, thread = id, actor = 'owner'): Trigger {
  return { id, source: 'local', threads: [{ source: 'local', id: thread }], actor: { source: 'local', id: actor },
    human: true, addressed: 'direct', at: '2026-01-01T00:00:00.000Z', text: id,
    channel: { source: 'local', thread, address: { messageId: id } }, meta: {} };
}

const waiting: TurnResult = { kind: 'waiting', text: 'Waiting for input' };

type Input = { id: string; text: string; context?: boolean };
interface Work {
  ticket: string;
  originTriggerId: string;
  original: Input[];
  followups: Input[];
  resumed?: boolean;
  canAcknowledge: boolean;
  canHandback: boolean;
}

function fixture(db: Database, run: (work: Work, events: DeliveryEvents) => TurnResult | Promise<TurnResult>) {
  const { repo, jobs, drafts, session } = storage(db);
  const signal = new AbortController().signal;
  let clock = Date.parse('2026-01-01T00:00:00.000Z');
  const enqueue = (role: Job['role'], id: string, ref: string, payload?: unknown) => jobs.put(id, role, ref, payload);
  const engine = new Engine({
    repo, now: () => new Date(++clock).toISOString(), scope: { scope: () => ({ listened: true, observed: false }) },
    policy: () => ({ version: 'test', paused: false, evalTimeoutMs: 60_000,
      gate: () => ({ admissible: true, strength: 'explicit', basis: { via: 'addressed', addressed: 'direct' } }),
      revalidate: () => true, admitsInferred: () => false }),
    assessor: { request() {} },
    executor: {
      start: (ticket, assignment) => enqueue('worker', assignment.id, ticket.id),
      deliver: (ticket, assignment) => enqueue('worker', assignment.id, ticket.id),
      stop(_, assignment) { executor.stop(assignment.id); jobs.remove(assignment.id); },
    },
    outbox: {
      send: draft => drafts.save(draft), status: id => drafts.get(id) ? 'pending' : undefined,
      withdraw(id) { db.run("DELETE FROM domain WHERE kind='draft' AND id=?", [id]); },
    },
  });
  const executor = createExecutor({ repo, jobs, engine, session, view: sourceMessages(), drafts, signal, enqueue, instructions: () => [],
    run: async (_, _session, envelope, _signal, events) => run(envelope as Work, events) });
  function receive(trigger: Trigger) { engine.receive({ ...trigger, at: new Date(++clock).toISOString() }); }
  function accept(trigger: Trigger) {
    receive(trigger);
    engine.evaluateDue();
    return engine.decide(trigger.id, {
      kind: 'accept', title: trigger.id, scope: 'The originating request', reason: 'Explicit request',
    }).ticketId!;
  }
  function work(ticketId: string) {
    const assignment = latestAssignment(repo.tickets.get(ticketId)!)!;
    const job = jobs.get(assignment.id)!;
    jobs.claim(job.id);
    return executor.execute(job);
  }
  return { repo, jobs, drafts, engine, receive, accept, work };
}

test('acceptance and context reads are distinct; overlapping follow-ups preserve their order and answer targets', async () => {
  using db = new Database(':memory:');
  const entered = Promise.withResolvers<DeliveryEvents>();
  const finish = Promise.withResolvers<TurnResult>();
  const calls: { ids: string[]; delivery: string }[] = [];
  const host = fixture(db, ({ followups }, events) => {
    calls.push({ ids: followups.map(input => input.id), delivery: events.id });
    if (followups[0]?.id === 'first') {
      events.accepted();
      entered.resolve(events);
      return finish.promise;
    }
    return followups.length ? { kind: 'ready', text: 'Handled ' + followups[0]!.id } : waiting;
  });
  const ticketId = host.accept(message('root'));
  await host.work(ticketId);
  host.receive(message('first', 'root'));
  const processing = host.work(ticketId);
  const events = await entered.promise;
  const inputId = key('input', ticketId, 'trigger', 'first');
  expect(host.repo.tickets.get(ticketId)?.inputs).toContainEqual(expect.objectContaining({ id: inputId, readAt: null }));
  expect(host.repo.tickets.get(ticketId)?.undelivered).not.toContain(inputId);
  host.receive(message('second', 'root'));
  host.receive(message('third', 'root'));
  events.read();
  expect(host.repo.tickets.get(ticketId)?.inputs).toContainEqual(expect.objectContaining({ id: inputId, readAt: expect.any(String) }));
  finish.resolve({ kind: 'ready', purpose: 'result', text: 'Handled first' });
  await processing;

  expect(host.repo.tickets.get(ticketId)?.ended).toBeUndefined();
  await host.work(ticketId);
  await host.work(ticketId);
  expect(calls.map(call => call.ids)).toEqual([[], ['first'], ['second'], ['third']]);
  expect(new Set(calls.map(call => call.delivery)).size).toBe(4);
  expect(host.jobs.list().filter(job => job.role === 'report').map(job => JSON.parse(job.payload!) as ReportRun)).toMatchObject([
    { purpose: 'answer', triggerId: 'first' }, { purpose: 'answer', triggerId: 'second' }, { purpose: 'answer', triggerId: 'third' },
  ]);
  expect(host.repo.tickets.get(ticketId)?.ended?.outcome).toBe('completed');
});

test('progress questions stay open until explicitly cleared, then any pending reply is withdrawn', async () => {
  using db = new Database(':memory:');
  const questioned = Promise.withResolvers<DeliveryEvents>();
  const finish = Promise.withResolvers<TurnResult>();
  const host = fixture(db, (_, events) => {
    events.accepted();
    events.read();
    events.action({ kind: 'progress', text: 'Checking the available data' });
    questioned.resolve(events);
    return finish.promise;
  });
  const ticketId = host.accept(message('root'));
  const processing = host.work(ticketId);
  const events = await questioned.promise;
  expect(host.jobs.list().filter(job => job.role === 'report')).toEqual([]);
  events.action({ kind: 'progress', text: 'Scope is not clear yet', question: 'Which month?' });
  const attention = host.repo.tickets.get(ticketId)!.attention!;
  expect(attention).toMatchObject({ question: 'Which month?', triggerId: 'root' });
  host.engine.reply({ purpose: 'attention', ticketId, question: attention.question, text: 'Which month should we use?' });
  events.action({ kind: 'progress', text: 'Checking the files' });
  expect(host.repo.tickets.get(ticketId)?.attention).toEqual(attention);
  expect(host.drafts.list()).toMatchObject([{ text: 'Which month should we use?' }]);
  events.action({ kind: 'progress', text: 'The files answer it', question: null });
  expect(host.repo.tickets.get(ticketId)?.attention).toBeUndefined();
  expect(host.drafts.list()).toEqual([]);
  finish.resolve(waiting);
  await processing;
});

test('context can be followed within a principal but cannot authorize a reply or handback', async () => {
  using db = new Database(':memory:');
  const host = fixture(db, (work, events) => {
    events.accepted();
    events.read();
    if (!work.followups.length) {
      events.action({ kind: 'follow', thread: 'local:related' });
      events.action({ kind: 'follow', thread: 'local:other-owner' });
      events.action({ kind: 'follow', thread: 'local:nonexistent' });
      events.action({ kind: 'unrelated', thread: 'local:root', text: 'The origin may not be removed' });
      return waiting;
    }
    expect(work).toMatchObject({ followups: [{ id: 'copy', context: true }], canAcknowledge: false, canHandback: false });
    events.action({ kind: 'ack', text: 'Do not acknowledge a context-only message' });
    events.action({ kind: 'progress', text: 'Read the context', question: 'Do not ask the origin by accident?' });
    events.action({ kind: 'unrelated', thread: 'local:related', text: 'The reference study is unrelated' });
    return { kind: 'handback', text: 'Context does not belong to this ticket' };
  });
  for (const trigger of [message('related'), message('other-owner', 'other-owner', 'another')]) {
    host.receive(trigger);
    host.engine.decide(trigger.id, { kind: 'ignore', reason: 'Reference only' });
  }
  const ticketId = host.accept(message('root'));
  await host.work(ticketId);
  expect(host.repo.threads.get('local:related')?.context).toEqual([ticketId]);
  expect(host.repo.threads.get('local:other-owner')?.subscriptions).toEqual([]);
  expect(host.repo.threads.get('local:nonexistent')).toBeUndefined();
  expect(host.repo.threads.get('local:root')?.subscriptions).toEqual([ticketId]);

  const copied = message('copy', 'related');
  host.receive(copied);
  await host.work(ticketId);
  expect(followupOwners(copied, host.repo)).toEqual([]);
  expect(host.repo.triggers.disposition(copied.id)).toMatchObject({ fanout: [ticketId], context: [ticketId] });
  expect(host.repo.triggers.disposition(copied.id)?.handbacks).toBeUndefined();
  expect(host.repo.threads.get('local:related')?.subscriptions).toEqual([]);
  expect(host.repo.tickets.get(ticketId)?.attention).toBeUndefined();
  expect(host.drafts.list()).toEqual([]);
  expect(host.jobs.list().filter(job => job.role === 'report')).toEqual([]);
});

test('handing back one follow-up preserves ownership by other workers and later messages on the same thread', async () => {
  using db = new Database(':memory:');
  const host = fixture(db, ({ followups }) => followups[0]?.id === 'shared'
    ? { kind: 'handback', text: 'Needs a separate ticket' } : waiting);
  const first = host.accept(message('first-ticket'));
  const second = host.accept(message('second-ticket'));
  host.engine.bindThread(second, { source: 'local', id: 'first-ticket' }, false);
  await host.work(first);
  await host.work(second);
  const shared = message('shared', 'first-ticket');
  host.receive(shared);
  await host.work(first);
  host.engine.evaluateDue();
  expect(followupOwners(shared, host.repo)).toEqual([second]);
  expect(host.engine.candidate(shared.id)).toBeUndefined();
  expect(host.repo.tickets.get(first)?.ended).toBeUndefined();
  const later = message('later', 'first-ticket');
  host.receive(later);
  await host.work(second);
  host.engine.evaluateDue();
  expect(host.engine.candidate(shared.id)?.triggers.map(trigger => trigger.id)).toEqual(['shared']);
  expect(followupOwners(later, host.repo)).toEqual([first, second]);
  expect(host.repo.threads.get('local:first-ticket')?.subscriptions).toEqual([first, second]);
  expect(host.repo.tickets.get(second)?.ended).toBeUndefined();
});

test.each(['ready', 'handback'] as const)('a resumed handback preserves the next human request (%s)', async kind => {
  using db = new Database(':memory:');
  const entered = Promise.withResolvers<void>();
  const finish = Promise.withResolvers<TurnResult>();
  const calls: Work[] = [];
  const host = fixture(db, (work, events) => {
    calls.push(work);
    if (work.followups[0]?.id === 'unrelated') {
      events.read();
      entered.resolve();
      return finish.promise;
    }
    if (work.followups[0]?.id === 'queued') return { kind, text: 'The next human request was decided' };
    return { kind: 'ready', text: 'Finished the original assignment' };
  });
  const ticketId = host.accept(message('root'));
  await host.work(ticketId);
  const unrelated = message('unrelated', 'root');
  const queued = message('queued', 'root');
  host.receive(unrelated);
  const processing = host.work(ticketId);
  await entered.promise;
  host.receive(queued);
  finish.resolve({ kind: 'handback', text: 'This asks for a different task' });
  await processing;

  expect(host.repo.tickets.get(ticketId)?.ended).toBeUndefined();
  expect(host.repo.tickets.get(ticketId)?.undelivered).toEqual([key('input', ticketId, 'trigger', queued.id)]);
  expect(followupOwners(queued, host.repo)).toEqual([ticketId]);
  expect(host.repo.triggers.disposition(unrelated.id)?.handbacks).toMatchObject([{ ticketId, reason: 'This asks for a different task' }]);

  await host.work(ticketId);
  expect(calls.slice(1)).toMatchObject([
    { resumed: true, followups: [{ id: unrelated.id }] },
    { resumed: true, followups: [{ id: queued.id }] },
  ]);
  const ticket = host.repo.tickets.get(ticketId)!;
  expect(ticket.ended?.outcome).toBe(kind === 'ready' ? 'completed' : 'dropped');
  expect(latestAssignment(ticket)?.report?.state).toBe(kind === 'ready' ? 'ready' : 'dropped');
  const targets = host.jobs.list().filter(job => job.role === 'report')
    .map(job => (JSON.parse(job.payload!) as ReportRun).triggerId);
  expect(targets).toEqual(kind === 'ready' ? ['root', queued.id] : ['root']);
  if (kind === 'handback') expect(host.repo.triggers.disposition(queued.id)?.handbacks).toMatchObject([{ ticketId }]);
});

test('group inputs distinguish the mandate author, other speakers, and a reply’s parent', async () => {
  using db = new Database(':memory:');
  const calls: Work[] = [];
  const host = fixture(db, work => {
    calls.push(work);
    return work.followups.length ? { kind: 'handback', text: 'This asks for a separate ticket' } : waiting;
  });
  const group = (nativeId: string, sender: string, text: string, parentId?: string): Trigger => {
    const id = key('feishu', nativeId);
    const thread = 'oc_team:om_root';
    return { id, source: 'feishu', threads: [{ source: 'feishu', id: thread }],
      actor: { source: 'feishu', id: sender }, text, at: '', human: true,
      channel: { source: 'feishu', thread, address: { messageId: nativeId } },
      meta: { chatId: 'oc_team', direct: false, ...(parentId ? { parentId } : {}) } };
  };
  const background = group('om_context', 'ou_peer', 'Some  background\nfor this group request');
  const root = { ...group('om_root', 'ou_requester', 'Summarize ![Image](img_report)'), addressed: 'mention' as const };
  const later = group('om_later', 'ou_another', 'Can you review ![Image](img_other)?', 'om_context');
  host.receive(background);
  const ticketId = host.accept(root);
  await host.work(ticketId);
  host.receive(later);
  await host.work(ticketId);

  const thread = 'feishu:oc_team:om_root';
  expect(calls).toMatchObject([
    {
      originTriggerId: root.id,
      original: [
        { id: background.id, actor: background.actor, at: host.repo.triggers.get(background.id)?.at, thread, context: true },
        { id: root.id, actor: root.actor, at: host.repo.triggers.get(root.id)?.at, thread,
          attachments: { messageId: 'om_root', images: ['img_report'] } },
      ],
    },
    {
      canHandback: true,
      followups: [{ id: later.id, actor: later.actor, at: host.repo.triggers.get(later.id)?.at, thread, human: true,
        attachments: { messageId: 'om_later', images: ['img_other'] },
        repliesTo: { id: background.id, actor: background.actor, preview: 'Some background for this group request' } }],
    },
  ]);
  expect(host.repo.triggers.disposition(later.id)?.handbacks).toMatchObject([{ ticketId }]);
  expect(host.drafts.list()).toEqual([]);
  expect(host.jobs.list().filter(job => job.role === 'report')).toEqual([]);
});

test('a failed assignment holds machine inputs while a human can continue and drop it silently', async () => {
  using db = new Database(':memory:');
  const host = fixture(db, ({ followups }) => followups.length
    ? { kind: 'dropped', text: 'The requester no longer needs this' }
    : { kind: 'failed', text: 'Could not get the initial data' });
  const ticketId = host.accept(message('root'));
  await host.work(ticketId);
  expect(latestAssignment(host.repo.tickets.get(ticketId)!)?.report?.state).toBe('failed');
  host.receive({ ...message('machine', 'root'), human: false });
  const failed = host.repo.tickets.get(ticketId)!;
  expect(failed.undelivered).toEqual([]);
  expect(host.jobs.get(latestAssignment(failed)!.id)).toBeNull();

  host.receive(message('person', 'root'));
  await host.work(ticketId);
  expect(host.repo.tickets.get(ticketId)?.ended?.outcome).toBe('dropped');
  expect(host.drafts.list()).toEqual([]);
  expect(host.jobs.list().filter(job => job.role === 'report')).toEqual([]);
});

test('retrying a delivery or a post-read model failure keeps the same request ahead of later input', async () => {
  using db = new Database(':memory:');
  const deliveryIds: string[] = [];
  const host = fixture(db, ({ followups }, events) => {
    if (!followups.length) return waiting;
    expect(followups.map(input => input.id)).toEqual(['request']);
    deliveryIds.push(events.id);
    if (deliveryIds.length === 1) throw new Error('ui_busy');
    events.accepted();
    events.read();
    if (deliveryIds.length === 2) throw new Error('model unavailable');
    return { kind: 'ready', text: 'Answer to the same request' };
  });
  const ticketId = host.accept(message('root'));
  await host.work(ticketId);
  host.receive(message('request', 'root'));
  await expect(host.work(ticketId)).rejects.toBeInstanceOf(DeliveryFailure);
  host.receive(message('queued', 'root'));
  await expect(host.work(ticketId)).rejects.toBeInstanceOf(TurnFailure);
  await host.work(ticketId);
  expect(new Set(deliveryIds).size).toBe(1);
  expect(host.repo.tickets.get(ticketId)?.undelivered).toEqual([key('input', ticketId, 'trigger', 'queued')]);
  expect(host.jobs.list().filter(job => job.role === 'report').map(job => JSON.parse(job.payload!))).toMatchObject([
    { purpose: 'answer', triggerId: 'request' },
  ]);
});
