import { Database } from 'bun:sqlite';
import { expect, test } from 'bun:test';
import { key } from '../../../../dsh-superagent-prototype/src/core/index.ts';
import type { TurnResult } from '../../../src/app/actions.ts';
import { messages } from '../../../src/app/orchestration.ts';
import type { Message } from '../../../src/sources/registry.ts';

const copy = { id: 'copy', name: 'Copy corrections', instruction: 'Correct spelling without changing meaning.', enabled: true };
const source = { allowed: [{ id: 'alice', name: 'Alice' }], bots: [{ id: 'review[bot]' }], self: 'self[bot]',
  scopes: { default: { observed: true }, mentions: { observed: false }, support: { observed: true } },
  admission: { default: { unlistedUnaddressed: 'inferred' }, support: { unlistedAddressed: 'explicit' } } };
const accept = { kind: 'accept', title: 'A narrow task', scope: 'Only the stated spelling correction', reason: 'Requested' } as const;
const positive = { kind: 'assessment', decision: 'accept', title: accept.title, scope: accept.scope, reason: accept.reason,
  intent_evidence: 'Please spell the label correctly.', direction: { implementation_requested: true, target_basis: 'specified',
    requires_design_decision: false, evidence: 'The message specifies the correct spelling.' },
  rule_assessments: [{ rule_id: 'copy', matched: true, reason: 'Spelling only' }],
} satisfies Extract<TurnResult, { kind: 'assessment' }>;

const event = (id: string, overrides: Partial<Message> = {}): Message => ({ id, thread: id, text: 'Please correct the spelling.',
  sender: 'alice', human: true, addressed: null, ...overrides });

function feishuEvent(id: string, { chatId = 'oc_all', rootId = id, sender = 'ou_member', human = true, direct = false, mentioned = false } = {}): Message {
  return event(id, { sender, human, thread: `${chatId}:${rootId}`,
    feishu: { chatId, rootId, messageId: id, direct, mentioned, createdAt: 1_760_000_000_000 } });
}

test('a validated settings command persists without changing policy on pause or concurrency alone', async () => {
  using db = new Database(':memory:');
  const bus = messages(db, undefined, undefined, undefined, 'ou_owner');
  const settings = bus.settings;
  try {
    expect(settings.get()).toMatchObject({ paused: false, maxWorkers: 3, mode: 'observe' });
    const policy = settings.policy().version;
    settings.update(JSON.parse('{"paused":true,"maxWorkers":2}'));
    expect(settings.policy().version).toBe(policy);
    for (const bad of [null, [], 'auto', { paused: 'true' }, { maxWorkers: 0 }, { maxWorkers: 1.5 }, { mode: 'yes' },
      { rule: [] }, { rules: [copy, copy] }, { sources: { feishu: { allowed: [{ id: 'ou_someone_else' }] } } },
      { sources: { events: { admission: { default: { unlistedUnaddressed: 'explicit' } } } } }]) {
      expect(() => settings.update(bad)).toThrow();
    }
    settings.update({ mode: 'auto', rules: [copy], sources: { events: source } });
  } finally { await bus.close(); }
  const restored = messages(db, undefined, undefined, undefined, 'ou_owner');
  try {
    expect(restored.settings.get()).toMatchObject({ paused: true, maxWorkers: 2, mode: 'auto', rules: [copy] });
    expect(restored.settings.policy().version).toBe(settings.policy().version);
    restored.receive('events', event('paused'));
    restored.engine.evaluateDue();
    expect(restored.engine.candidate(key('events', 'paused'))).toBeUndefined();
    restored.settings.update({ paused: false });
    restored.engine.evaluateDue();
    expect(restored.engine.candidate(key('events', 'paused'))?.strength).toBe('inferred');
  } finally { await restored.close(); }
});

test('gate distinguishes source-native membership, admission rows, bots and senderless events', async () => {
  using db = new Database(':memory:');
  const bus = messages(db);
  const { settings, engine, repo } = bus;
  try {
    settings.update({ rules: [copy], sources: { events: source, elsewhere: {} } });
    const events = [
      event('listed-direct', { addressed: 'direct' }),
      event('unlisted-support', { sender: 'bob', scope: 'support', addressed: 'mention' }),
      event('listed-observed'),
      event('listed-in-mentions', { scope: 'mentions' }),
      event('listed-bot', { sender: 'review[bot]', human: false, addressed: 'mention' }),
      event('unlisted-bot', { sender: 'alice', human: false, addressed: 'direct' }),
      event('ci', { sender: '', human: false }),
      event('self', { sender: source.self, human: false, addressed: 'mention' }),
    ];
    for (const message of events) bus.receive('events', message);
    bus.receive('elsewhere', event('other-source', { addressed: 'mention' }));
    engine.evaluateDue();
    const candidate = (id: string) => engine.candidate(key('events', id));
    expect(candidate('listed-direct')?.strength).toBe('explicit');
    expect(candidate('unlisted-support')?.strength).toBe('explicit');
    for (const id of ['listed-observed', 'listed-bot', 'ci']) expect(candidate(id)?.strength).toBe('inferred');
    for (const id of ['listed-in-mentions', 'unlisted-bot', 'self']) expect(candidate(id)).toBeUndefined();
    expect(repo.triggers.disposition(key('events', 'self'))?.filtered?.code).toBe('own_message');
    expect(engine.candidate(key('elsewhere', 'other-source'))).toBeUndefined();

    const root = engine.decide(key('events', 'listed-direct'), accept).ticketId!;
    expect(() => engine.decide(key('events', 'listed-observed'), { ...accept, rules: ['copy'] })).toThrow();
    const stop = engine.decide(key('events', 'listed-bot'), { kind: 'stop', ticketId: root, reason: 'Stop' });
    expect(stop.reason.map(reason => reason.code)).toContain('stopNotExplicit');
    expect(repo.tickets.get(root)?.ended).toBeUndefined();

    settings.update({ mode: 'off', sources: { events: source, elsewhere: { allowed: [{ id: 'alice' }] } } });
    engine.reevaluate(key('elsewhere', 'other-source'));
    engine.evaluateDue();
    expect(candidate('unlisted-support')?.strength).toBe('explicit');
    expect(candidate('listed-observed')).toBeUndefined();
    expect(candidate('ci')).toBeUndefined();
    expect(engine.candidate(key('elsewhere', 'other-source'))?.strength).toBe('explicit');
  } finally { await bus.close(); }
});

test('Feishu scopes select matrix rows without giving unmentioned people or bots explicit authority', async () => {
  using db = new Database(':memory:');
  const { settings, engine, repo, receive, close } = messages(db, undefined, undefined, undefined, 'ou_owner');
  try {
    settings.update({ feishu: {
      chats: [{ chatId: 'oc_all', listen: 'all' }, { chatId: 'oc_mentions', listen: 'mentions' }],
      allowed: [{ id: 'ou_member', name: 'Member' }], bots: [{ id: 'cli_helper', name: 'Helper' }],
      admission: { oc_all: { unlistedUnaddressed: 'inferred' }, oc_mentions: { unlistedAddressed: 'explicit' },
        other: { unlistedAddressed: 'inferred' } },
    } });
    const cases = [
      ['om_listed', { mentioned: true }, 'stored', 'explicit'],
      ['om_listedQuiet', {}, 'stored', 'inferred'],
      ['om_unlistedQuiet', { sender: 'ou_guest' }, 'stored', 'inferred'],
      ['om_mentionsQuiet', { chatId: 'oc_mentions' }, 'stored', undefined],
      ['om_admission', { chatId: 'oc_mentions', sender: 'ou_guest', mentioned: true }, 'stored', 'explicit'],
      ['om_bot', { human: false, sender: 'cli_helper' }, 'stored', 'inferred'],
      ['om_botQuiet', { chatId: 'oc_mentions', human: false, sender: 'cli_helper' }, 'stored', undefined],
      ['om_unknownBot', { human: false, sender: 'ou_member', mentioned: true }, 'filtered', undefined],
      ['om_unlistened', { chatId: 'oc_other', mentioned: true }, 'filtered', undefined],
    ] as const;
    for (const [id, options, received] of cases) expect(receive('feishu', feishuEvent(id, options))).toBe(received);
    engine.evaluateDue();
    for (const [id, , , strength] of cases) expect(engine.candidate(key('feishu', id))?.strength).toBe(strength);
    expect(repo.triggers.disposition(key('feishu', 'om_unlistened'))?.filtered?.code).toBe('chat_not_allowed');

    const version = settings.policy().version;
    settings.update({ feishu: { otherChats: 'mentions' } });
    expect(settings.policy().version).toBe(version);
    receive('feishu', feishuEvent('om_otherAddressed', { chatId: 'oc_other', sender: 'ou_guest', mentioned: true }));
    receive('feishu', feishuEvent('om_otherQuiet', { chatId: 'oc_other' }));
    engine.evaluateDue();
    expect(engine.candidate(key('feishu', 'om_otherAddressed'))?.strength).toBe('inferred');
    expect(engine.candidate(key('feishu', 'om_otherQuiet'))).toBeUndefined();

    settings.update({ mode: 'off' });
    receive('feishu', feishuEvent('om_botOff', { human: false, sender: 'cli_helper', mentioned: true }));
    receive('feishu', feishuEvent('om_explicitOff', { chatId: 'oc_mentions', sender: 'ou_guest', mentioned: true }));
    engine.evaluateDue();
    expect(engine.candidate(key('feishu', 'om_botOff'))).toBeUndefined();
    expect(engine.candidate(key('feishu', 'om_explicitOff'))?.strength).toBe('explicit');
  } finally { await close(); }
});

test('Feishu topic subscriptions receive unmentioned people and gate follow-ups on the recorded thread', async () => {
  using db = new Database(':memory:');
  const { settings, engine, repo, receive, close } = messages(db, undefined, undefined, undefined, 'ou_owner');
  try {
    const chatId = 'oc_topic', rootId = 'om_root';
    settings.update({ feishu: { chats: [{ chatId, listen: 'mentions' }], allowed: [{ id: 'ou_member' }] } });
    receive('feishu', feishuEvent(rootId, { chatId, mentioned: true }));
    engine.evaluateDue();
    const ticketId = engine.decide(key('feishu', rootId), accept).ticketId!;
    const ticket = repo.tickets.get(ticketId)!;
    const thread = repo.threads.get(`feishu:${chatId}:${rootId}`)!;
    for (const [sender, strength] of [['ou_member', 'explicit'], ['ou_guest', 'inferred']] as const) {
      const id = `om_${sender}`;
      expect(receive('feishu', feishuEvent(id, { chatId, rootId, sender }))).toBe('stored');
      const triggerId = key('feishu', id);
      const trigger = repo.triggers.get(triggerId)!;
      expect(repo.triggers.disposition(triggerId)?.fanout).toEqual([ticketId]);
      expect(settings.policy().gate(trigger, thread, [ticket]))
        .toMatchObject({ admissible: true, strength, basis: { via: 'followup', row: chatId } });
      expect(settings.policy().gate(trigger, { ...thread, context: [ticketId] }, [ticket]).admissible).toBe(false);
    }
    receive('feishu', feishuEvent('om_elsewhere', { chatId }));
    engine.evaluateDue();
    expect(repo.triggers.disposition(key('feishu', 'om_elsewhere'))?.fanout).toEqual([]);
    expect(engine.candidate(key('feishu', 'om_elsewhere'))).toBeUndefined();
  } finally { await close(); }
});

test('Feishu persists a patched policy, migrates bound-owner defaults, and revalidates on access changes', async () => {
  using db = new Database(':memory:');
  db.run('CREATE TABLE settings (id INTEGER PRIMARY KEY CHECK (id=1), body TEXT NOT NULL)');
  db.query('INSERT INTO settings VALUES (1, ?)').run(JSON.stringify({
    paused: false, maxWorkers: 3, mode: 'observe', sources: {}, rules: [copy],
  }));
  const owner = 'ou_owner', sub = 'ou_member', chatId = 'oc_topic';
  const bus = messages(db, undefined, undefined, undefined, owner);
  const { settings, engine, repo } = bus;
  try {
    expect(settings.get().feishu).toEqual({
      directMessages: true, otherChats: 'none', chats: [], allowed: [{ id: owner }], bots: [], admission: {}, syncChat: '',
    });
    expect(bus.receive('feishu', feishuEvent('om_owner', { direct: true, sender: owner }))).toBe('stored');
    expect(bus.receive('feishu', feishuEvent('om_rejected', { direct: true }))).toBe('filtered');
    settings.update({ feishu: { allowed: [{ id: sub }], admission: { direct: { unlistedAddressed: 'explicit' } } } });
    settings.update({ feishu: { chats: [{ chatId, listen: 'all' }] } });
    for (const [id, options] of [['om_guest', { direct: true, sender: 'ou_guest' }], ['om_group', { chatId, mentioned: true }]] as const) {
      expect(bus.receive('feishu', feishuEvent(id, options))).toBe('stored');
    }
    engine.evaluateDue();
    const guest = repo.tickets.get(engine.decide(key('feishu', 'om_guest'), accept).ticketId!)!;
    const group = repo.tickets.get(engine.decide(key('feishu', 'om_group'), accept).ticketId!)!;
    expect(guest.mandate.basis).toMatchObject({ via: 'admission', row: 'direct', cell: 'unlistedAddressed' });
    expect(group.mandate.actor.id).toBe(sub);

    const version = settings.policy().version;
    settings.update({ feishu: { chats: [{ chatId, listen: 'mentions' }] } });
    expect(settings.policy().version).toBe(version);
    expect(settings.policy().revalidate(group.mandate)).toBe(true);
    settings.update({ feishu: { admission: {} } });
    expect(settings.policy().version).not.toBe(version);
    expect(settings.policy().revalidate(guest.mandate)).toBe(false);
    expect(repo.tickets.get(guest.id)?.inputs).toContainEqual(expect.objectContaining({ kind: 'policy-changed', effect: {
      requesterAllowed: false, requester: { id: 'ou_guest', source: 'feishu' },
    } }));
    expect(bus.receive('feishu', feishuEvent('om_removedOwner', { direct: true, sender: owner }))).toBe('filtered');
    settings.update({ feishu: { directMessages: false, chats: [] } });
    expect(settings.policy().revalidate(group.mandate)).toBe(false);
    expect(bus.receive('feishu', feishuEvent('om_dmDisabled', { direct: true }))).toBe('filtered');
    expect(repo.triggers.disposition(key('feishu', 'om_dmDisabled'))?.filtered?.code).toBe('direct_messages_not_allowed');
  } finally { await bus.close(); }
  const restored = messages(db, undefined, undefined, undefined, owner);
  try {
    expect(restored.settings.get().feishu).toMatchObject({ directMessages: false, allowed: [{ id: sub }], admission: {}, chats: [] });
  } finally { await restored.close(); }
});

test('unbound hosts trust legacy DMs only until an allowed list is explicitly configured', async () => {
  using db = new Database(':memory:');
  const bus = messages(db);
  try {
    bus.settings.update({ paused: true });
    expect(bus.receive('feishu', feishuEvent('om_legacy', { direct: true }))).toBe('stored');
  } finally { await bus.close(); }
  const restored = messages(db);
  try {
    expect(restored.receive('feishu', feishuEvent('om_legacyRestart', { direct: true }))).toBe('stored');
    restored.settings.update({ feishu: { allowed: [] } });
    expect(restored.receive('feishu', feishuEvent('om_legacyDenied', { direct: true }))).toBe('filtered');
  } finally { await restored.close(); }
});

test('assessment records every enabled rule and refuses unsupported acceptance', async () => {
  using db = new Database(':memory:');
  const bus = messages(db);
  const { settings } = bus;
  const blocked = { ...copy, id: 'blocked', enabled: false };
  try {
    settings.update({ rules: [copy, blocked] });
    const outcomes = settings.assess(positive);
    expect(outcomes).toMatchObject({ kind: 'ignore', reason: { code: 'observed' }, audit: { would_accept: true, proposal: { scope: positive.scope } } });
    for (const rules of [[], [positive.rule_assessments[0]!, positive.rule_assessments[0]!],
      [{ rule_id: 'blocked', matched: true, reason: 'Disabled' }], [{ rule_id: 'other', matched: true, reason: 'Unknown' }]]) {
      expect(() => settings.assess({ ...positive, rule_assessments: rules })).toThrow();
    }
    expect(settings.assess({ ...positive, direction: { ...positive.direction, target_basis: 'undetermined' } }))
      .toMatchObject({ kind: 'ignore', reason: { code: 'directionUnsettled' } });
    expect(settings.assess({ ...positive, rule_assessments: [{ rule_id: 'copy', matched: false, reason: 'Not a typo' }] }))
      .toMatchObject({ kind: 'ignore', reason: { code: 'noRuleMatched' } });
    expect(() => settings.assess({ ...positive, intent_evidence: undefined })).toThrow();
    settings.update({ mode: 'auto' });
    expect(settings.assess(positive)).toMatchObject({ kind: 'accept', rules: ['copy'] });
  } finally { await bus.close(); }
});

test('policy change queues only relevant effects, restarts held Evals, and revalidates before resuming from pause', async () => {
  using db = new Database(':memory:');
  const bus = messages(db);
  const { engine, repo, settings } = bus;
  try {
    settings.update({ rules: [copy], mode: 'auto', sources: { events: source } });
    bus.receive('events', event('origin'));
    bus.receive('local', event('explicit', { addressed: 'direct' }));
    bus.receive('events', event('held'));
    engine.evaluateDue();
    const origin = key('events', 'origin'), held = key('events', 'held');
    const mandateId = engine.decide(origin, settings.assess(positive)).ticketId!;
    const ticket = repo.tickets.get(mandateId)!;
    const unrelated = engine.decide(key('local', 'explicit'), accept).ticketId!;
    const oldEval = engine.candidate(held)!.evalId;
    expect(settings.instructions(ticket)).toContain(`Copy corrections (copy): ${copy.instruction}`);
    engine.assignmentStarted(mandateId, ticket.assignments[0]!.id);

    const instruction = 'Correct spelling without changing meaning or punctuation.';
    settings.update({ rules: [{ ...copy, instruction }] });
    expect(repo.tickets.get(mandateId)?.inputs).toContainEqual(expect.objectContaining({ kind: 'policy-changed', effect: {
      rules: [{ id: 'copy', name: copy.name, change: 'changed', instruction }],
    } }));
    expect(repo.tickets.get(unrelated)?.inputs.some(input => input.kind === 'policy-changed')).toBe(false);
    expect(repo.tickets.get(mandateId)?.mandate).toEqual(ticket.mandate);
    expect(bus.decisions.list()).toContainEqual(expect.objectContaining({ evalId: oldEval, kind: 'unavailable', reason: [{ code: 'policyChanged' }] }));
    engine.evaluateDue();
    expect(engine.candidate(held)?.evalId).not.toBe(oldEval);
    expect(() => engine.decide(held, { ...settings.assess(positive), evalId: oldEval })).toThrow();

    engine.report(mandateId, { state: 'ready', summary: 'Done' });
    settings.update({ paused: true });
    const follow = key('events', 'follow');
    bus.receive('events', event('follow', { thread: 'origin', sender: 'bob', scope: 'support', addressed: 'mention' }));
    engine.evaluateDue();
    expect(repo.tickets.get(mandateId)?.ended?.outcome).toBe('completed');
    expect(repo.triggers.disposition(follow)?.fanout).toEqual([mandateId]);
    settings.update({ paused: false, mode: 'observe', rules: [{ ...copy, enabled: false }] });
    engine.evaluateDue();
    expect(repo.tickets.get(mandateId)?.ended?.outcome).toBe('completed');
    expect(repo.triggers.disposition(follow)?.fanout).toEqual([]);
    expect(engine.candidate(follow)?.strength).toBe('explicit');
    expect(() => engine.attach(mandateId, follow)).toThrow();
  } finally { await bus.close(); }
});

test('revalidation follows the original admission cell and bots, not the policy version or ongoing observation', async () => {
  using db = new Database(':memory:');
  const bus = messages(db);
  const { settings, engine, repo } = bus;
  try {
    const sourceWithListedObservation = { ...source, admission: { ...source.admission,
      default: { unlistedUnaddressed: 'ignore' } } };
    settings.update({ rules: [copy], mode: 'auto', sources: { events: sourceWithListedObservation } });
    bus.receive('events', event('listed'));
    bus.receive('events', event('bot', { sender: 'review[bot]', human: false }));
    bus.receive('events', event('support', { scope: 'support', sender: 'bob', addressed: 'mention' }));
    engine.evaluateDue();
    const mandate = (id: string) => repo.tickets.get(engine.decide(key('events', id),
      id === 'support' ? accept : settings.assess(positive)).ticketId!)!.mandate;
    const listed = mandate('listed'), bot = mandate('bot'), table = mandate('support');
    settings.update({ sources: { events: { ...sourceWithListedObservation, scopes: { ...source.scopes, default: { observed: false } } } } });
    expect(settings.policy().revalidate(listed)).toBe(true);
    expect(settings.policy().revalidate(bot)).toBe(true);
    settings.update({ mode: 'observe', rules: [{ ...copy, enabled: false }],
      sources: { events: { ...sourceWithListedObservation, allowed: [], bots: [], admission: {} } } });
    expect(settings.policy().revalidate(listed)).toBe(false);
    expect(settings.policy().revalidate(bot)).toBe(false);
    expect(settings.policy().revalidate(table)).toBe(false);
    const liveBotTicket = repo.tickets.open().find(ticket => ticket.mandate.actor.id === 'review[bot]');
    expect(liveBotTicket?.inputs).toContainEqual(expect.objectContaining({ kind: 'policy-changed', effect: {
      requesterAllowed: false, requester: { source: 'events', id: 'review[bot]' }, proactive: false,
      rules: [{ id: copy.id, name: copy.name, change: 'disabled' }],
    } }));
  } finally { await bus.close(); }
});
