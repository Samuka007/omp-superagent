import type { Database } from 'bun:sqlite';
import type { Decision, OutboundMessage, Repositories, Thread, Ticket, Trigger, TriggerDisposition } from '../../../dsh-superagent-prototype/src/core/index.ts';

export interface Collection<T> {
  get(key: string): T | undefined;
  save(value: T, key?: string): void;
  list(filter?: string, ...params: string[]): T[];
}

/** Schema version of the durable queue and session layout; bumped on incompatible changes. */
export const SCHEMA_VERSION = 2;

export function storage(db: Database) {
  db.run(`CREATE TABLE IF NOT EXISTS domain (
    kind TEXT, id TEXT, body TEXT NOT NULL, PRIMARY KEY(kind,id))`);
  db.run(`CREATE TABLE IF NOT EXISTS sessions (role TEXT PRIMARY KEY, uuid TEXT NOT NULL)`);
  migrate(db);
  const get = db.query<{ body: string }, [string, string]>('SELECT body FROM domain WHERE kind=? AND id=?');
  const put = db.query(`INSERT INTO domain VALUES (?,?,?) ON CONFLICT(kind,id) DO UPDATE SET body=excluded.body`);
  function collection<T>(kind: string, id: (value: T) => string): Collection<T> {
    function save(value: T, key = id(value)) { put.run(kind, key, JSON.stringify(value)); }
    function read(key: string): T | undefined {
      const row = get.get(kind, key);
      return row ? JSON.parse(row.body) : undefined;
    }
    function list(filter = '1', ...params: string[]): T[] {
      return db.query<{ body: string }, string[]>(`SELECT body FROM domain WHERE kind=? AND (${filter}) ORDER BY rowid`)
        .all(kind, ...params).map(row => JSON.parse(row.body));
    }
    return { get: read, save, list };
  }
  const triggers = collection<Trigger>('trigger', t => t.id);
  const disposition = collection<TriggerDisposition>('disposition', () => { throw new Error('missing trigger id'); });
  const threads = collection<Thread>('thread', t => t.key);
  const tickets = collection<Ticket>('ticket', t => t.id);
  const decisions = collection<Decision>('decision', d => d.id);
  const drafts = collection<OutboundMessage>('draft', d => d.id);
  const repo: Repositories = {
    atomic: work => db.transaction(work)(),
    triggers: { ...triggers, disposition: disposition.get, saveDisposition: (id, value) => disposition.save(value, id) },
    threads: { ...threads, active: () => threads.list(`json_array_length(body,'$.pending')>0 OR body->'$.evaluating' IS NOT NULL`) },
    tickets: { ...tickets, open: () => tickets.list(`body->'$.ended' IS NULL`),
      active: () => tickets.list(`json_array_length(body,'$.undelivered')>0 OR body->>'$.assignments[#-1].state' IN ('pending','running')`) },
    decisions: { ...decisions, byThread: key => decisions.list(`body->>'$.threadKey'=?`, key) },
  };
  function session(role: string) {
    const previous = db.query<{ uuid: string }, [string]>('SELECT uuid FROM sessions WHERE role=?').get(role);
    if (previous) return previous.uuid;
    const uuid = crypto.randomUUID();
    db.run('INSERT INTO sessions VALUES (?,?)', [role, uuid]);
    return uuid;
  }
  return { repo, drafts, decisions, session, jobs: workQueue(db) };
}
 
type JobRole = 'router' | 'followup' | 'worker' | 'report';
export type Job = { id: string; role: JobRole; ref: string; attempts: number; due: number; claimed: number; payload: string | null };

export interface WorkQueue {
  list(): Job[];
  get(id: string): Job | null;
  put(id: string, role: JobRole, ref: string, payload?: unknown): void;
  remove(id: string): void;
  claim(id: string): boolean;
  retry(id: string, attempts: number, due: number): void;
  resume(id: string, attempts: number, due: number, payload: string | null): void;
}
 
function migrate(db: Database) {
  db.transaction(() => {
    const current = db.query<{ user_version: number }, []>('PRAGMA user_version').get()?.user_version ?? 0;
    if (current >= SCHEMA_VERSION) return;
    // One-time migration at the schema version: legacy worker Session rows keep their history under a
    // renamed role, so the host's stable worker UUIDs are minted fresh once and never collide with
    // live protocol-v1 tabs on reload.
    db.run(`UPDATE sessions SET role='legacy:'||role WHERE role LIKE 'worker:%'`);
    db.run(`CREATE TABLE IF NOT EXISTS jobs (id TEXT PRIMARY KEY, role TEXT, ref TEXT,
      attempts INTEGER NOT NULL DEFAULT 0, due INTEGER NOT NULL DEFAULT 0,
      claimed INTEGER NOT NULL DEFAULT 0, payload TEXT)`);
    const columns = new Set(db.query<{ name: string }, []>('PRAGMA table_info(jobs)').all().map(row => row.name));
    for (const [name, definition] of Object.entries({
      attempts: 'INTEGER NOT NULL DEFAULT 0', due: 'INTEGER NOT NULL DEFAULT 0',
      claimed: 'INTEGER NOT NULL DEFAULT 0', payload: 'TEXT',
    })) {
      if (!columns.has(name)) db.run(`ALTER TABLE jobs ADD COLUMN ${name} ${definition}`);
    }
    db.run(`PRAGMA user_version = ${SCHEMA_VERSION}`);
  })();
}

function workQueue(db: Database): WorkQueue {
  const list = db.query<Job, []>('SELECT * FROM jobs ORDER BY rowid');
  const get = db.query<Job, [string]>('SELECT * FROM jobs WHERE id=?');
  const put = db.query('INSERT OR IGNORE INTO jobs(id,role,ref,payload) VALUES (?,?,?,?)');
  const remove = db.query('DELETE FROM jobs WHERE id=?');
  const claim = db.query('UPDATE jobs SET claimed=1 WHERE id=? AND claimed=0');
  const retry = db.query('UPDATE jobs SET attempts=?, due=?, claimed=0 WHERE id=?');
  const resume = db.query('UPDATE jobs SET attempts=?, due=?, claimed=0, payload=? WHERE id=?');
  return {
    list: () => list.all(),
    get: (id: string) => get.get(id),
    put(id: string, role: JobRole, ref: string, payload?: unknown) { put.run(id, role, ref, payload === undefined ? null : JSON.stringify(payload)); },
    remove(id: string) { remove.run(id); },
    claim(id: string) { return claim.run(id).changes !== 0; },
    retry(id: string, attempts: number, due: number) { retry.run(attempts, due, id); },
    resume(id: string, attempts: number, due: number, payload: string | null) { resume.run(attempts, due, payload, id); },
  };
}
