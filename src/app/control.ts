import type { Database } from 'bun:sqlite';
import { z } from 'zod';
import { UserError, canRetry, key, threadKey, ticketStage, type Thread, type Ticket }
  from '../../../dsh-superagent-prototype/src/core/index.ts';
import { IM_WORDS, wordCount } from '../../../dsh-superagent-prototype/src/infra/text.ts';
import type { Providers } from '../sources/registry.ts';
import type { MessageBus } from './orchestration.ts';

const request = z.object({ command: z.string(), name: z.string().default(''), text: z.string().default('') });
export const validProviderName = /^[a-z][a-z0-9_-]{0,47}$/;
const bad = (message: string) => new Response(message, { status: 400 });

export function localInput(db: Database, providers: Providers, command: 'send' | 'reply', name: string, text: string) {
  if (command === 'send' && name !== 'local') return bad('only local input is supported');
  if (!text.trim()) return bad('empty message');
  let thread: string;
  if (command === 'reply') {
    if (!/^\d+$/.test(name)) return bad('invalid sequence');
    const row = db.query<{ source: string; thread: string }, [string]>('SELECT source, thread FROM inbox WHERE seq=?').get(name);
    if (!row) return bad('unknown sequence');
    if (row.source !== 'local') return bad('cannot reply to non-local input');
    thread = row.thread;
  } else {
    thread = crypto.randomUUID();
  }
  const seq = providers.send('local', text, thread);
  return seq == null ? bad('no local input handler') : Response.json({ seq, thread });
}

export function retryInput(db: Database, bus: MessageBus, name: string) {
  if (!/^\d+$/.test(name)) return bad('invalid sequence');
  const row = db.query<{ seq: number; source: string; id: string }, [string]>(
    'SELECT seq, source, id FROM inbox WHERE seq=?',
  ).get(name);
  if (!row) return bad('unknown sequence');
  const { engine, repo } = bus;
  const trigger = repo.triggers.get(key(row.source, row.id));
  if (!trigger) return bad('no stored trigger for sequence');
  const decisionId = repo.triggers.disposition(trigger.id)?.decisionId;
  if (!decisionId || repo.decisions.get(decisionId)?.kind !== 'unavailable') {
    return bad('latest decision is not unavailable');
  }
  const thread = repo.threads.get(threadKey(trigger.threads[0]!));
  if (thread?.pending.includes(trigger.id) || !engine.reevaluate(trigger.id)) {
    return bad('trigger already queued or evaluating');
  }
  void bus.wake();
  return Response.json({ seq: row.seq });
}

const ticketView = (ticket: Ticket) => ({ ...ticket, ...ticketStage(ticket), retryable: canRetry(ticket) });

/** Operator commands are exposed only over the runtime's private Unix socket. */
export function controlCommands({ db, bus, providers, status, replyStatus, syncMembers }: {
  db: Database; bus: MessageBus; providers: Providers; status: () => object;
  replyStatus?: (id: string) => string | undefined;
  syncMembers?: () => Promise<number | undefined>;
}) {
  const { engine, repo } = bus;
  const owners = ({ subscriptions, context = [] }: Thread) => subscriptions.filter(id => {
    if (context.includes(id)) return false;
    const ticket = repo.tickets.get(id);
    return ticket && ticket.ended?.by !== 'human';
  });
  const wake = (value: unknown) => {
    void bus.wake();
    return Response.json(value);
  };
  return async (input: unknown, unlimited?: () => void): Promise<Response> => {
    const parsed = request.safeParse(input);
    if (!parsed.success) return bad('invalid command');
    const { command, name, text } = parsed.data;
    switch (command) {
      case 'status': return Response.json(status());
      case 'idle':
        unlimited?.();
        await bus.wake();
        return Response.json(status());
      case 'tickets': return Response.json(repo.tickets.list().map(ticketView));
      case 'ticket': {
        const ticket = repo.tickets.get(name);
        return ticket ? Response.json(ticketView(ticket)) : new Response('Unknown ticket', { status: 404 });
      }
      case 'threads': return Response.json(repo.threads.list().map(thread => {
        const { key, ref, createdAt, lastAt, subscriptions, context = [] } = thread;
        return { key, ref, createdAt, lastAt, subscriptions, context, owners: owners(thread) };
      }));
      case 'thread': {
        const thread = repo.threads.get(name);
        return thread ? Response.json({ ...thread, owners: owners(thread) }) : new Response('Unknown thread', { status: 404 });
      }
      case 'decisions': return Response.json(bus.decisions.list());
      case 'decision': {
        const decision = repo.decisions.get(name);
        return decision ? Response.json(decision) : new Response('Unknown decision', { status: 404 });
      }
      case 'trigger': {
        const trigger = repo.triggers.get(name);
        return trigger ? Response.json({ ...trigger, disposition: repo.triggers.disposition(name) })
          : new Response('Unknown trigger', { status: 404 });
      }
      case 'drafts': return Response.json(bus.drafts.list().filter(d => replyStatus?.(d.id) !== 'sent'));
      case 'sessions': return Response.json(db.query(
        `SELECT * FROM sessions WHERE role='orchestrator' OR role LIKE 'worker:%' ORDER BY rowid`).all());
      case 'inbox': return Response.json(db.query(
        'SELECT seq, source, received, length(text) AS chars FROM inbox ORDER BY seq DESC LIMIT 30').all());
      case 'get': {
        if (!/^\d+$/.test(name)) return bad('invalid sequence');
        const row = db.query('SELECT * FROM inbox WHERE seq=?').get(name);
        return row ? Response.json(row) : bad('unknown sequence');
      }
      case 'retry': return text ? bad('use retry SEQ') : retryInput(db, bus, name);
    }
    if (command === 'send' || command === 'reply' || command === 'load' || command === 'unload') {
      try {
        if (command === 'send' || command === 'reply') return localInput(db, providers, command, name, text);
        if (!validProviderName.test(name)) return bad('invalid provider name');
        if (command === 'load') await providers.load(name);
        else await providers.unload(name);
        return Response.json(status());
      } catch (error) {
        const reason = error instanceof Error && /^(compile(:\d+:\d+)?|busy|invalid provider)$/.test(error.message)
          ? error.message : 'provider failure';
        console.error(`SA_ERROR ${name} ${reason}`);
        return bad(reason);
      }
    }
    try {
      switch (command) {
        case 'pause':
        case 'resume':
          if (name || text) return bad(`use ${command}`);
          return wake(bus.settings.update({ paused: command === 'pause' }));
        case 'sync-members': {
          if (name || text) return bad('use sync-members');
          if (!syncMembers || !providers.names().includes('feishu') || !bus.settings.get().feishu.syncChat) {
            return bad('load Feishu and configure feishu.syncChat first');
          }
          unlimited?.();
          const count = await syncMembers();
          return count === undefined ? new Response('Feishu membership sync failed', { status: 502 }) : Response.json({ count });
        }
        case 'settings': {
          if (name) return bad('use settings [PATCH_JSON]');
          if (!text) return Response.json(bus.settings.get());
          let patch: unknown;
          try { patch = JSON.parse(text); }
          catch { return bad('invalid settings JSON'); }
          return wake(bus.settings.update(patch));
        }
        case 'stop':
          if (!name) return bad('use stop TICKET [REASON]');
          return wake(ticketView(engine.stopTicket(name, text.trim() || undefined)));
        case 'retry-ticket':
          if (!name || text) return bad('use retry-ticket TICKET');
          return wake(ticketView(engine.retryTicket(name)));
        case 'request-status':
          if (!name || text) return bad('use request-status TICKET');
          return wake({ requested: engine.requestStatus(name) });
        case 'note': {
          const note = text.trim();
          if (!name || !note) return bad('use note TICKET TEXT');
          if (wordCount(note) > IM_WORDS) return bad(`note exceeds ${IM_WORDS} words`);
          return wake(ticketView(engine.note(name, note)));
        }
        case 'unsubscribe':
          if (!name || text) return bad('use unsubscribe THREAD');
          return wake({ removed: engine.unsubscribe(name), thread: name });
        case 'reevaluate':
          if (!name || text) return bad('use reevaluate TRIGGER');
          return wake({ queued: engine.reevaluate(name) });
        case 'dismiss':
          if (!name || text) return bad('use dismiss DECISION');
          engine.dismiss(name);
          return wake({ dismissed: true });
        default: return bad('unknown command');
      }
    } catch (error) {
      if (error instanceof UserError) return new Response(error.message, { status: error.missing ? 404 : 400 });
      if (error instanceof z.ZodError) return bad(error.issues[0]?.message ?? 'invalid settings patch');
      throw error;
    }
  };
}
