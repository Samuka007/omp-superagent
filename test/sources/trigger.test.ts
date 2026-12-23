import { Database } from 'bun:sqlite';
import { expect, test } from 'bun:test';
import { mkdtemp, mkdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { key } from '../../../dsh-superagent-prototype/src/core/index.ts';
import { messages } from '../../src/app/orchestration.ts';
import type { turn } from '../../src/app/dispatch.ts';
import { Providers, type Message } from '../../src/sources/registry.ts';
import { sourceTrigger } from '../../src/sources/trigger.ts';

const accept = { kind: 'accept', title: 'A small correction', scope: 'Correct this label only', reason: 'Requested' } as const;
const message = (id: string, thread = id, extra: Partial<Message> = {}): Message => ({ id, thread, sender: 'operator',
  human: true, addressed: 'mention', text: 'Please correct this label.', ...extra });

test('correlation records native thread memberships, not an implicit subscription or new authority', async () => {
  using db = new Database(':memory:');
  const bus = messages(db);
  const { engine, repo } = bus;
  try {
    bus.settings.update({ sources: { events: { allowed: [{ id: 'operator' }] } } });
    const observed = message('link', 'project', { threads: ['timeline', 'project', 'timeline'], human: false, addressed: null,
      channel: null, meta: { actor: 'operator', addressed: 'direct', receivingScope: 'not_configured', transition: 'opened' },
      url: 'https://example.test/events/link' });
    expect(bus.receive('events', observed)).toBe('stored');
    const link = key('events', 'link');
    expect(repo.triggers.get(link)).toMatchObject({ human: false, url: observed.url,
      meta: { transition: 'opened', receivingScope: 'default' },
      threads: [{ source: 'events', id: 'project' }, { source: 'events', id: 'timeline' }] });
    expect(repo.triggers.get(link)?.addressed).toBeUndefined();
    expect(repo.triggers.get(link)?.channel).toBeUndefined();
    expect(repo.threads.get('events:project')?.correlated).toEqual(['events:timeline']);
    expect(repo.threads.get('events:timeline')?.correlated).toEqual(['events:project']);
    expect(bus.receive('events', { ...observed, human: true, channel: { address: { messageId: 'forged' } }, threads: ['different'] })).toBe('duplicate');
    expect(repo.threads.get('events:different')).toBeUndefined();
    engine.evaluateDue();
    expect(engine.candidate(link)).toBeUndefined();

    const root = message('root', 'project', { channel: { thread: 'project', address: { commentId: 'comment-1' } } });
    bus.receive('events', root);
    engine.evaluateDue();
    const ticket = engine.decide(key('events', root.id), accept).ticketId!;
    expect(repo.tickets.get(ticket)?.channels).toEqual([{ source: 'events', thread: 'project', address: { commentId: 'comment-1' } }]);
    bus.receive('events', message('timeline-only', 'timeline'));
    expect(repo.triggers.disposition(key('events', 'timeline-only'))?.fanout).toEqual([]);
    bus.receive('events', message('both-threads', 'timeline', { threads: ['project', 'project'] }));
    expect(repo.triggers.disposition(key('events', 'both-threads'))?.fanout).toEqual([ticket]);

    engine.followForContext(ticket, { source: 'events', id: 'context' });
    bus.receive('events', message('context-only', 'context', { addressed: null }));
    const context = key('events', 'context-only');
    expect(repo.triggers.disposition(context)).toMatchObject({ fanout: [ticket], context: [ticket] });

    // Replaying a successful origin never starts a second ticket; a real distinct event can still be evaluated.
    engine.reevaluate(key('events', root.id));
    engine.evaluateDue();
    expect(engine.candidate(key('events', root.id))).toBeUndefined();
    expect(engine.candidate(context)).toBeUndefined();
    expect(engine.candidate(key('events', 'timeline-only'))?.strength).toBe('explicit');
    expect(repo.tickets.list().map(ticket => ticket.id)).toEqual([ticket]);
  } finally { await bus.close(); }
});

test('raw Trigger intake refuses foreign actor, thread and channel identities', async () => {
  using db = new Database(':memory:');
  const bus = messages(db);
  try {
    bus.settings.update({ sources: { events: { allowed: [{ id: 'operator' }] } } });
    const trigger = sourceTrigger('events', message('native'), '2026-01-01T00:00:00Z');
    for (const forged of [
      { ...trigger, id: 'actor-forgery', actor: { source: 'local', id: 'operator' } },
      { ...trigger, id: 'thread-forgery', threads: [...trigger.threads, { source: 'local', id: 'native' }] },
      { ...trigger, id: 'channel-forgery', channel: { source: 'feishu', thread: 'native', address: { messageId: 'om_other' } } },
    ]) {
      expect(bus.receiveTrigger(forged)).toBe('filtered');
      expect(bus.repo.triggers.disposition(forged.id)?.filtered?.code).toBe('source_mismatch');
    }
    expect(bus.repo.threads.list()).toEqual([]);
  } finally { await bus.close(); }
});

test('Feishu defaults to the bound owner’s DMs and preserves a legacy Mandate', async () => {
  using db = new Database(':memory:');
  const owner = 'ou_owner';
  const bus = messages(db, undefined, undefined, undefined, owner);
  const { repo, settings, engine } = bus;
  try {
    const thread = 'oc_chat:om_root';
    const root: Message = { id: 'om_root', sender: owner, thread, text: 'Please correct this label.',
      feishu: { chatId: 'oc_chat', rootId: 'om_root', parentId: 'om_parent', threadId: 'omt_native', createdAt: 1_760_000_000_000 },
      channel: { thread: 'oc_other:om_other', address: { messageId: 'om_other' } } };
    expect(bus.receive('feishu', root)).toBe('stored');
    const origin = key('feishu', root.id);
    expect(repo.triggers.get(origin)).toMatchObject({ meta: { ...root.feishu, direct: true, messageId: root.id }, addressed: 'direct',
      channel: { source: 'feishu', thread, address: { chatId: 'oc_chat', messageId: root.id, direct: 'true' } } });
    engine.evaluateDue();
    const ticket = repo.tickets.get(engine.decide(origin, accept).ticketId!)!;
    const legacy = { ...ticket.mandate, policyVersion: 'owner-dm-text-v1',
      basis: { via: 'addressed', addressed: 'direct', source: 'feishu', sender: owner } as const };
    expect(settings.policy().revalidate(legacy)).toBe(true);
    expect(settings.policy().revalidate({ ...legacy, actor: { source: 'feishu', id: 'ou_other' } })).toBe(false);

    for (const rejected of [message('other', thread, { sender: 'ou_other', addressed: 'direct' }),
      message('group', thread, { sender: owner, feishu: { chatId: 'oc_chat', direct: false, mentioned: true, createdAt: 1_760_000_000_000 } }),
      message('bot', thread, { sender: owner, human: false })]) {
      expect(bus.receive('feishu', rejected)).toBe('filtered');
      expect(repo.triggers.disposition(key('feishu', rejected.id))?.fanout).toEqual([]);
    }
    bus.receive('local', { id: 'local', thread: 'local', sender: 'any-local-actor', text: 'Please correct this label.' });
    engine.evaluateDue();
    expect(engine.candidate(key('local', 'local'))?.strength).toBe('explicit');
  } finally { await bus.close(); }
});

test('Feishu group addressing and reply targets come from native facts, not message overrides', () => {
  const id = 'om_reply', thread = 'oc_chat:om_root';
  const feishu = { chatId: 'oc_chat', rootId: 'om_root', direct: false, mentioned: false, createdAt: 1_760_000_000_000 };
  const group = message(id, thread, { sender: 'ou_member', addressed: 'direct', human: false, feishu,
    meta: { direct: true, mentioned: true, chatId: 'oc_other' }, threads: ['oc_other:om_root'],
    channel: { thread: 'oc_other:om_root', address: { messageId: 'om_other' } } });
  const at = '2026-01-01T00:00:00Z';
  expect(sourceTrigger('feishu', group, at)).toEqual({
    id: key('feishu', id), source: 'feishu', threads: [{ source: 'feishu', id: thread }], actor: { source: 'feishu', id: 'ou_member' },
    human: false, at, text: group.text, meta: { ...feishu, messageId: id },
    channel: { source: 'feishu', thread, address: { chatId: 'oc_chat', messageId: id } },
  });
  expect(sourceTrigger('feishu', { ...group, human: true, addressed: null, feishu: { ...feishu, mentioned: true } }, at))
    .toMatchObject({ human: true, addressed: 'mention' });
});

test('a loadable provider can submit inferred work, but only a complete assessment in commanded auto mode accepts it', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'omp-source-'));
  using db = new Database(':memory:');
  const calls: unknown[] = [];
  const rule = { id: 'copy', name: 'Copy', instruction: 'Correct spelling only.', enabled: true };
  const run: typeof turn = async (role, _session, envelope) => {
    calls.push(envelope);
    if (role === 'worker') return { kind: 'waiting', text: 'Standing by' };
    const { messages } = envelope as { messages: { text: string }[] };
    if (messages[0]?.text === 'shortcut') return accept;
    return { kind: 'assessment', decision: 'accept', title: accept.title, scope: accept.scope, reason: accept.reason,
      intent_evidence: 'The feed requested the existing label spelling.', direction: { implementation_requested: true, target_basis: 'specified',
        requires_design_decision: false, evidence: 'The feed includes the corrected spelling.' },
      rule_assessments: [{ rule_id: 'copy', matched: true, reason: 'Spelling only.' }] };
  };
  const bus = messages(db, undefined, run);
  const providers = new Providers(dir, (source, message) => bus.receive(source, message) === 'stored' ? 1 : null);
  try {
    const source = join(dir, 'src', 'sources', 'events');
    await mkdir(source, { recursive: true });
    await Bun.write(join(source, 'index.ts'), `export default ({emit}) => (text) => emit({
      id: text, sender: 'author', thread: 'feed', human: true, addressed: null, scope: 'feed', text,
    });`);
    await providers.load('events');
    const command = (mode: string) => bus.settings.update(JSON.parse(JSON.stringify({ mode, rules: [rule],
      sources: { events: { allowed: [{ id: 'author' }], scopes: { feed: { observed: true } } } } })));
    command('off');
    expect(providers.send('events', 'off')).toBe(1);
    await bus.wake();
    expect(calls).toEqual([]);

    command('observe');
    expect(providers.send('events', 'observation')).toBe(1);
    await bus.wake();
    expect(calls[0]).toMatchObject({ type: 'candidate', strength: 'inferred', assessment: { mode: 'observe', rules: [rule] } });
    expect(bus.decisions.list()).toContainEqual(expect.objectContaining({ kind: 'ignore', audit: expect.objectContaining({ would_accept: true }) }));
    expect(bus.repo.tickets.list()).toEqual([]);

    command('auto');
    expect(providers.send('events', 'shortcut')).toBe(1);
    await bus.wake();
    expect(bus.repo.tickets.list()).toEqual([]);
    expect(bus.decisions.list()).toContainEqual(expect.objectContaining({ kind: 'unavailable', triggerIds: [key('events', 'shortcut')] }));
    expect(providers.send('events', 'implementation')).toBe(1);
    await bus.wake();
    expect(bus.repo.tickets.list()).toMatchObject([{ mandate: { strength: 'inferred', actor: { source: 'events', id: 'author' },
      basis: { via: 'admission', cell: 'listedUnaddressed', row: 'feed', rules: ['copy'] } } }]);
    expect(calls).toContainEqual(expect.objectContaining({ type: 'work', instructions: expect.arrayContaining(['Copy (copy): Correct spelling only.']) }));
  } finally {
    await providers.unload('events');
    await bus.close();
    await rm(dir, { recursive: true, force: true });
  }
});
