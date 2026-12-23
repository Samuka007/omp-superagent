import { Database } from 'bun:sqlite';
import { expect, test } from 'bun:test';
import { key } from '../../../../dsh-superagent-prototype/src/core/index.ts';
import { retryInput } from '../../../src/app/control.ts';
import { messages } from '../../../src/app/orchestration.ts';
import type { turn } from '../../../src/app/dispatch.ts';
import type { Message } from '../../../src/sources/registry.ts';
import { inbox } from '../../../src/runtime.ts';

const dm = { id: 'om_1', thread: 'oc_test:om_1', sender: 'ou_owner', text: '概括这条消息' } satisfies Message;
const accepted = { kind: 'accept', title: '摘要', scope: '只做摘要', reason: '用户要求' } as const;

test('restart settles an old resumed handback without ending a genuine wait or dispatching twice', async () => {
  using db = new Database(':memory:');
  const reason = 'Different request';
  const run: typeof turn = async (role, _session, input, _signal, events) => {
    const envelope = input as { type: string; ticket: string; resumed?: boolean; followups: { id: string; text: string }[] };
    if (role === 'main') return envelope.type === 'report' ? { kind: 'silent' } : { kind: 'ignore', reason: 'No action' };
    events.read();
    if (!envelope.resumed) return { kind: 'ready', text: 'Summary' };
    const followup = envelope.followups[0]!;
    if (followup.text === 'New work') bus.engine.handback(envelope.ticket, followup.id, reason);
    return { kind: 'waiting', text: reason };
  };
  const bus = messages(db, undefined, run, undefined, dm.sender);
  const ids = [];
  for (const [id, text] of [['one', 'New work'], ['two', 'Waiting on information']] as const) {
    const thread = `oc_test:om_${id}`;
    bus.receive('feishu', { ...dm, id, thread });
    bus.engine.evaluateDue();
    const trigger = key('feishu', id);
    ids.push(bus.engine.decide(trigger, { ...accepted, evalId: bus.engine.candidate(trigger)!.evalId }).ticketId!);
    await bus.wake();
    bus.receive('feishu', { ...dm, id: `${id}_next`, thread, text });
    await bus.wake();
  }
  await bus.close();
  const resumed = messages(db, undefined, run, undefined, dm.sender);
  try {
    expect(resumed.repo.tickets.get(ids[0]!)?.ended?.outcome).toBe('dropped');
    expect(resumed.repo.tickets.get(ids[1]!)?.ended).toBeUndefined();
    expect(resumed.repo.tickets.get(ids[1]!)?.assignments.at(-1)?.report?.state).toBe('waiting');
    expect(resumed.repo.triggers.disposition(key('feishu', 'one_next'))?.handbacks).toHaveLength(1);
    expect(db.query('SELECT * FROM jobs').all()).toEqual([]);
  } finally { await resumed.close(); }
});

test('retry requeues the stored trigger once; duplicates and decided work are rejected', async () => {
  using db = new Database(':memory:');
  const triggerId = key('feishu', dm.id);
  type Candidate = { type: 'candidate'; evalId: string; messages: { id: string; text: string }[] };
  const candidates: Candidate[] = [];
  const run: typeof turn = async (role, _session, envelope) => {
    if (role === 'worker') return { kind: 'ready', purpose: 'answer', text: 'Summary notes' };
    const input = envelope as Candidate | { type: 'report' };
    if (input.type === 'report') return { kind: 'reply', text: 'Here is the summary.' };
    candidates.push(input);
    return candidates.length === 1 ? { kind: 'unavailable', reason: 'Assessor offline' } : accepted;
  };
  const bus = messages(db, undefined, run, undefined, dm.sender);
  const save = inbox(db);
  try {
    const seq = save('feishu', dm)!;
    expect(bus.receive('feishu', dm)).toBe('stored');
    await bus.wake();
    expect(bus.decisions.list().map(d => d.kind)).toEqual(['unavailable']);
    expect(bus.repo.tickets.list()).toHaveLength(0);

    const retry = retryInput(db, bus, String(seq));
    const duplicate = retryInput(db, bus, String(seq));
    expect(retry.status).toBe(200);
    expect(await retry.json()).toEqual({ seq });
    expect(duplicate.status).toBe(400);
    expect(await duplicate.text()).toBe('trigger already queued or evaluating');
    expect(save('feishu', dm)).toBeNull();
    expect(bus.receive('feishu', dm)).toBe('duplicate');

    await bus.wake();
    const original = { id: triggerId, text: dm.text, isOwner: true };
    expect(candidates.map(candidate => candidate.messages)).toEqual([[original], [original]]);
    expect(new Set(candidates.map(candidate => candidate.evalId)).size).toBe(2);
    expect(bus.repo.tickets.list()).toHaveLength(1);
    expect(bus.decisions.list().map(d => d.kind)).toEqual(['unavailable', 'accept']);
    expect(db.query<{ n: number }, []>('SELECT COUNT(*) AS n FROM inbox').get()!.n).toBe(1);
    expect(bus.repo.tickets.list()[0]!.origin.triggerIds).toEqual([triggerId]);
    expect(bus.repo.triggers.get(triggerId)).toMatchObject({
      channel: { source: 'feishu', thread: dm.thread, address: { messageId: dm.id } },
    });
    expect(bus.drafts.list()).toMatchObject([{
      kind: 'reply', ticketId: bus.repo.tickets.list()[0]!.id, text: 'Here is the summary.',
      channel: { source: 'feishu', thread: dm.thread, address: { messageId: dm.id } },
    }]);

    const repeated = retryInput(db, bus, String(seq));
    expect(repeated.status).toBe(400);
    expect(await repeated.text()).toBe('latest decision is not unavailable');
  } finally {
    await bus.close();
  }
});

test('retry needs a decided-unavailable stored trigger and rejects unknown sequences', async () => {
  using db = new Database(':memory:');
  const run: typeof turn = async () => { throw new Error('No turn should run before evaluation'); };
  const bus = messages(db, undefined, run, undefined, dm.sender);
  const save = inbox(db);
  try {
    const seq = save('feishu', { ...dm, id: 'om_9' })!;
    bus.receive('feishu', { ...dm, id: 'om_9' });
    expect((await retryInput(db, bus, '999').text())).toBe('unknown sequence');
    expect(retryInput(db, bus, 'notaseq').status).toBe(400);
    expect((await retryInput(db, bus, String(seq)).text())).toBe('latest decision is not unavailable');
  } finally {
    await bus.close();
  }
});
