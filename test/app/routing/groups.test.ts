import { Database } from 'bun:sqlite';
import { expect, test } from 'bun:test';
import { key } from '../../../../dsh-superagent-prototype/src/core/index.ts';
import { messages } from '../../../src/app/orchestration.ts';
import { sourceMessages } from '../../../src/sources/trigger.ts';
import { applyRoute, candidateEnvelope, followupEnvelope } from '../../../src/app/routing/assessment.ts';

const owner = 'ou_owner', teammate = 'ou_colleague', guest = 'ou_guest';
const group = (id: string, sender: string, text: string, root = id, chatId = 'oc_team') => ({
  id, sender, thread: `${chatId}:${root}`, text, human: true, addressed: 'mention' as const,
  feishu: { chatId, createdAt: Date.now(), direct: false, mentioned: true, botMention: '@Test Bot', rootId: root },
});
const accept = { kind: 'accept', title: 'Summary', scope: 'Summarize this discussion', reason: 'Asked directly' } as const;

test('a group batch uses its primary actor, only an explicit follow-up can stop a teammate’s ticket', async () => {
  using db = new Database(':memory:');
  const bus = messages(db, undefined, undefined, undefined, owner);
  const { engine, repo } = bus;
  try {
    bus.settings.update({ feishu: { chats: [{ chatId: 'oc_team', listen: 'mentions' }],
      allowed: [{ id: owner }, { id: teammate }] } });
    const receive = (input: ReturnType<typeof group>) => {
      bus.receive('feishu', input);
      return repo.triggers.get(key('feishu', input.id))!;
    };
    const context = receive(group('om_context', guest, 'Extra context'));
    const primary = receive(group('om_primary', owner, 'Summarize this discussion', 'om_context'));
    engine.evaluateDue();
    const candidate = engine.candidate(primary.id)!;
    const view = sourceMessages(owner);
    expect(candidateEnvelope(repo, candidate, view)).toMatchObject({ triggerId: primary.id, messages: [
      { id: context.id, context: true, actor: { id: guest }, isOwner: false },
      { id: primary.id, context: false, actor: { id: owner }, isOwner: true },
    ] });
    applyRoute(engine, repo, primary.id, candidate.evalId, accept);
    const ticket = repo.tickets.list()[0]!;
    expect(ticket.mandate.actor.id).toBe(owner);
    for (const sender of [guest, teammate]) {
      const followup = receive(group(`om_${sender}`, sender, '@Test Bot 请停止', 'om_context'));
      expect(followupEnvelope(repo, followup, view)).toMatchObject({
        messages: [{ isOwner: false, actor: { id: sender } }], tickets: [{ id: ticket.id }],
      });
      applyRoute(engine, repo, followup.id, undefined, { kind: 'stop', ticketId: ticket.id, reason: 'Please stop' });
      expect(repo.tickets.get(ticket.id)?.ended?.by).toBe(sender === guest ? undefined : 'human');
    }
  } finally { await bus.close(); }
});

test('mentioning a private ticket in a group does not expose or subscribe it', async () => {
  using db = new Database(':memory:');
  const bus = messages(db, undefined, undefined, undefined, owner);
  const { engine, repo } = bus;
  try {
    bus.settings.update({ feishu: { otherChats: 'mentions' } });
    bus.receive('feishu', { id: 'om_dm', sender: owner, thread: 'oc_dm:om_dm', text: 'Private topic',
      feishu: { chatId: 'oc_dm', createdAt: Date.now(), direct: true } });
    engine.evaluateDue();
    const origin = key('feishu', 'om_dm');
    applyRoute(engine, repo, origin, engine.candidate(origin)!.evalId, accept);
    const ticket = repo.tickets.list()[0]!;
    bus.receive('feishu', group('om_public', owner, `Continue ${ticket.id}`));
    engine.evaluateDue();
    const id = key('feishu', 'om_public'), candidate = engine.candidate(id)!;
    expect(candidateEnvelope(repo, candidate)).toMatchObject({ tickets: [] });
    applyRoute(engine, repo, id, candidate.evalId, { kind: 'attach', ticketId: ticket.id, reason: 'Mentions its ID' });
    expect(repo.triggers.disposition(id)?.fanout).toEqual([]);
    expect(bus.decisions.list().at(-1)?.kind).toBe('unavailable');
  } finally { await bus.close(); }
});
