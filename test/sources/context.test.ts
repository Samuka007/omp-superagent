import { Database } from 'bun:sqlite';
import { expect, test } from 'bun:test';
import { mkdtemp, mkdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { key, type OutboundMessage } from '../../../dsh-superagent-prototype/src/core/index.ts';
import { messages, type MessageBus } from '../../src/app/orchestration.ts';
import { createSourceContext, type SourceContext } from '../../src/sources/context.ts';
import { Providers } from '../../src/sources/registry.ts';

const allowed = [{ id: 'operator' }];
const configure = (bus: MessageBus) => bus.settings.update({ sources: { events: { allowed }, other: { allowed } } });

const reply = (text: string, source = 'events'): OutboundMessage => ({
  id: text, text, kind: 'reply', channel: { source, thread: 'feed', address: { messageId: 'first' } },
});

test('a provider commits its event and cursor together, and reload revokes just the old generation', async () => {
  const root = await mkdtemp(join(tmpdir(), 'omp-source-context-'));
  using db = new Database(':memory:');
  const bus = messages(db);
  const contexts: SourceContext[] = [];
  const providers = new Providers(root, (source, message) => bus.receive(source, message) === 'stored' ? 1 : null, {
    context(source, signal) {
      const context = createSourceContext(db, bus, source, signal);
      contexts.push(context);
      return context;
    },
  });
  const signal = new AbortController().signal;
  try {
    configure(bus);
    const dir = join(root, 'src', 'sources', 'events');
    await mkdir(dir, { recursive: true });
    const helper = join(dir, 'version.ts');
    await Bun.write(helper, 'export const version = "one";');
    await Bun.write(join(dir, 'index.ts'), `import { version } from './version.ts';
      export default ({ source, emit, signal, channel }) => {
        const message = id => ({ id, sender: 'operator', thread: 'feed', text: id, human: true, addressed: 'direct' });
        signal.addEventListener('abort', () => emit(message('stale-' + version)), { once: true });
        channel(async ({text}, delivery) => {
          if (text === 'wait') {
            const { promise, reject } = Promise.withResolvers();
            delivery.addEventListener('abort', () => reject(delivery.reason), { once: true });
            await promise;
          }
          source.state.set('delivery', version + ':' + text);
          return 'sent';
        });
        return text => source.atomic(() => {
          source.state.set('cursor:feed', { version, text });
          const result = emit(message(text));
          if (text === 'rollback') throw new Error('interrupted');
          return result;
        });
      };`);
    await providers.load('events');
    const first = contexts[0]!;
    const sendFirst = providers.sender('events')!;
    const other = createSourceContext(db, bus, 'other', signal);
    other.state.set('cursor:feed', { version: 'unrelated' });
    other.state.set('cursor:other', 2);
    expect(providers.send('events', 'first')).toBe(1);
    expect(() => providers.send('events', 'rollback')).toThrow('interrupted');
    expect(bus.repo.triggers.get(key('events', 'rollback'))).toBeUndefined();
    expect(bus.repo.threads.get('events:feed')?.pending).toEqual([key('events', 'first')]);
    expect(first.state.get('cursor:feed')).toEqual({ version: 'one', text: 'first' });
    expect(first.state.keys('cursor:')).toEqual(['cursor:feed']);
    expect(await sendFirst(reply('foreign', 'other'), signal)).toBe('gone');
    expect(first.state.get('delivery')).toBeUndefined();

    const inFlight = sendFirst(reply('wait'), signal).then(() => 'sent', (error: Error) => error.name);
    await Bun.write(helper, 'export const version = "two";');
    await providers.load('events');
    const second = contexts[1]!;
    expect(await inFlight).toBe('AbortError');
    await expect(sendFirst(reply('stale'), signal)).rejects.toMatchObject({ name: 'AbortError' });
    expect(() => first.state.set('cursor:feed', 'stale')).toThrow();
    expect(bus.repo.triggers.get(key('events', 'stale-one'))).toBeUndefined();
    const snapshot = second.state.get<{ version: string; text: string }>('cursor:feed')!;
    expect(snapshot).toEqual({ version: 'one', text: 'first' });
    snapshot.text = 'edited locally';
    expect(second.state.get('cursor:feed')).toEqual({ version: 'one', text: 'first' });
    expect(providers.send('events', 'next')).toBe(1);
    expect(second.state.get('cursor:feed')).toEqual({ version: 'two', text: 'next' });
    expect(await providers.sender('events')!(reply('current'), signal)).toBe('sent');
    expect(second.state.get('delivery')).toBe('two:current');
    expect(other.state.get('cursor:feed')).toEqual({ version: 'unrelated' });
    second.state.set('cursor:feed', undefined);
    expect(second.state.keys('cursor:')).toEqual([]);

    await providers.unload('events');
    expect(providers.sender('events')).toBeUndefined();
    expect(() => second.state.get('delivery')).toThrow();
    expect(bus.repo.triggers.get(key('events', 'stale-two'))).toBeUndefined();
  } finally {
    if (providers.names().includes('events')) await providers.unload('events');
    await bus.close();
    await rm(root, { recursive: true, force: true });
  }
});

test('sources see only their subscriptions and can close only their own ticket bindings', async () => {
  using db = new Database(':memory:');
  const bus = messages(db);
  const { engine, repo } = bus;
  try {
    configure(bus);
    const signal = new AbortController().signal;
    const events = createSourceContext(db, bus, 'events', signal);
    const other = createSourceContext(db, bus, 'other', signal);
    const issue = { source: 'events', id: 'issue' };
    const foreign = { ...issue, source: 'other' };
    for (const thread of [issue, foreign]) bus.receive(thread.source, {
      id: 'origin', thread: thread.id, sender: 'operator', text: 'Please correct this label.', human: true, addressed: 'direct',
    });
    engine.evaluateDue();
    const accept = { kind: 'accept', title: 'Copy fix', scope: 'Correct this label', reason: 'Requested' } as const;
    const ticket = engine.decide(key('events', 'origin'), accept).ticketId!;
    const unrelated = engine.decide(key('other', 'origin'), accept).ticketId!;
    engine.followForContext(unrelated, issue);
    expect(events.threads.subscribed().map(({ ref, subscriptions, context }) => ({ ref, subscriptions, context })))
      .toEqual([{ ref: issue, subscriptions: [ticket], context: [] }]);
    expect(other.threads.subscribed().map(thread => thread.ref)).toEqual([foreign]);
    events.threads.subscribed()[0]!.subscriptions.length = 0;
    expect(repo.threads.get('events:issue')?.subscriptions).toEqual([ticket, unrelated]);

    const pr = { source: 'events', id: 'pr-7' };
    expect(() => events.tickets.bindThread(unrelated, pr, true)).toThrow('another source');
    expect(() => other.tickets.bindThread(unrelated, pr, true)).toThrow('another source');
    expect(repo.threads.get('events:pr-7')).toBeUndefined();
    events.tickets.bindThread(ticket, pr, true);
    const ready = engine.report(ticket, { state: 'ready', summary: 'PR ready to merge' });
    expect(ready).not.toHaveProperty('ended');
    expect(ready.follows).toEqual([{ thread: 'events:pr-7', own: true }]);
    const at = new Date(Date.parse(ready.updatedAt) + 1000).toISOString();
    expect(() => other.tickets.threadClosed(pr, 'closed', at)).toThrow('another source');
    expect(repo.tickets.get(ticket)).not.toHaveProperty('ended');
    events.tickets.threadClosed(pr, 'merged', at);
    expect(repo.tickets.get(ticket)?.ended).toEqual({ by: 'executor', outcome: 'merged', at });
    expect(repo.tickets.get(unrelated)).not.toHaveProperty('ended');

    const legacy = { source: 'events', id: 'old-binding' };
    engine.bindThread(unrelated, legacy, true);
    expect(() => events.tickets.threadClosed(legacy, 'merged', at)).toThrow('another source');
    expect(repo.tickets.get(unrelated)?.follows).toEqual([{ thread: 'events:old-binding', own: true }]);
  } finally { await bus.close(); }
});
