import type { Database } from 'bun:sqlite';
import { threadKey, type EngineForSources, type Thread } from '../../../dsh-superagent-prototype/src/core/index.ts';
import type { MessageBus } from '../app/orchestration.ts';

export interface SourceContext {
  /** Run synchronous work, including ctx.emit and cursor writes, in one transaction. */
  atomic<T>(work: () => T): T;
  /** JSON state private to this Source. Setting undefined removes the key. */
  state: {
    get<T>(key: string): T | undefined;
    set(key: string, value: unknown): void;
    keys(prefix: string): string[];
  };
  threads: { subscribed(): Thread[] };
  tickets: {
    bindThread(...args: Parameters<EngineForSources['bindThread']>): void;
    threadClosed(...args: Parameters<EngineForSources['threadClosed']>): void;
  };
}

export function createSourceContext(db: Database, { repo, engine }: MessageBus, source: string, signal: AbortSignal): SourceContext {
  db.run(`CREATE TABLE IF NOT EXISTS source_state (
    source TEXT NOT NULL, name TEXT NOT NULL, body TEXT NOT NULL, PRIMARY KEY(source, name))`);
  const get = db.query<{ body: string }, [string, string]>('SELECT body FROM source_state WHERE source=? AND name=?');
  const put = db.query(`INSERT INTO source_state VALUES (?,?,?) ON CONFLICT(source,name) DO UPDATE SET body=excluded.body`);
  const remove = db.query('DELETE FROM source_state WHERE source=? AND name=?');
  const keys = db.query<{ name: string }, [string, string, string]>(
    'SELECT name FROM source_state WHERE source=? AND substr(name,1,length(?))=? ORDER BY name');
  return {
    atomic(work) {
      signal.throwIfAborted();
      return repo.atomic(() => {
        const value = work();
        if (value !== null && (typeof value === 'object' || typeof value === 'function')
          && 'then' in value && typeof value.then === 'function') {
          throw new TypeError('source atomic work must be synchronous');
        }
        signal.throwIfAborted();
        return value;
      });
    },
    state: {
      get<T>(name: string): T | undefined {
        signal.throwIfAborted();
        const row = get.get(source, name);
        return row ? JSON.parse(row.body) : undefined;
      },
      set(name, value) {
        signal.throwIfAborted();
        if (value === undefined) remove.run(source, name);
        else put.run(source, name, JSON.stringify(value));
      },
      keys(prefix) {
        signal.throwIfAborted();
        return keys.all(source, prefix, prefix).map(row => row.name);
      },
    },
    threads: {
      subscribed() {
        signal.throwIfAborted();
        const subscribed: Thread[] = [];
        const owned = new Map<string, boolean>();
        const isOwned = (id: string) => {
          const prior = owned.get(id);
          if (prior !== undefined) return prior;
          const match = repo.tickets.get(id)?.mandate.actor.source === source;
          owned.set(id, match);
          return match;
        };
        // Repository reads are detached snapshots; filter subscriptions added by other Sources.
        for (const thread of repo.threads.list()) {
          if (thread.ref.source !== source || !thread.subscriptions.length) continue;
          thread.subscriptions = thread.subscriptions.filter(isOwned);
          if (!thread.subscriptions.length) continue;
          if (thread.context) thread.context = thread.context.filter(isOwned);
          subscribed.push(thread);
        }
        return subscribed;
      },
    },
    tickets: {
      bindThread(id, thread, own) {
        signal.throwIfAborted();
        if (thread.source !== source || repo.tickets.get(id)?.mandate.actor.source !== source) {
          throw new Error('thread or ticket belongs to another source');
        }
        engine.bindThread(id, thread, own);
      },
      threadClosed(thread, outcome, at) {
        signal.throwIfAborted();
        if (thread.source !== source) throw new Error('thread belongs to another source');
        const key = threadKey(thread);
        // The Engine applies closure to all open followers, including bindings made outside this port.
        if (repo.tickets.open().some(ticket => ticket.mandate.actor.source !== source
          && ticket.follows?.some(follow => follow.thread === key && !follow.closed))) {
          throw new Error('thread closure would affect another source');
        }
        engine.threadClosed(thread, outcome, at);
      },
    },
  };
}
