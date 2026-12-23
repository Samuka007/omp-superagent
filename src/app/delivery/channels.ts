import type { Database } from 'bun:sqlite';
import type { OutboundMessage, ReplyStatus } from '../../../../dsh-superagent-prototype/src/core/index.ts';
import type { ChannelSender } from '../../sources/registry.ts';
import type { ReplyChannel } from './outbox.ts';

const failuresBeforeUnblocking = 3;

/** Feishu owns its ledger and local messages are drafts. Other Sources share a durable outbox. */
export function channels(db: Database, feishu: ReplyChannel | undefined, sender: (source: string) => ChannelSender | undefined,
  allowed: (message: OutboundMessage) => boolean): ReplyChannel {
  db.run(`CREATE TABLE IF NOT EXISTS source_deliveries (
    id TEXT PRIMARY KEY, body TEXT NOT NULL,
    source TEXT AS (json_extract(body,'$.channel.source')),
    thread TEXT AS (json_extract(body,'$.channel.thread')),
    ticket_id TEXT AS (json_extract(body,'$.ticketId')),
    status TEXT NOT NULL DEFAULT 'pending', due INTEGER NOT NULL,
    failures INTEGER NOT NULL DEFAULT 0, drop_reason TEXT)`);
  db.run(`CREATE INDEX IF NOT EXISTS source_deliveries_due ON source_deliveries(due) WHERE status='pending'`);
  db.run(`CREATE INDEX IF NOT EXISTS source_deliveries_order ON source_deliveries(source,thread,ticket_id)
    WHERE status='pending' AND failures<${failuresBeforeUnblocking}`);

  const lookup = db.query<{ status: ReplyStatus }, [string]>('SELECT status FROM source_deliveries WHERE id=?');
  const insert = db.query('INSERT OR IGNORE INTO source_deliveries(id,body,due) VALUES (?,?,?)');
  const unblocked = `NOT EXISTS (SELECT 1 FROM source_deliveries earlier WHERE earlier.status='pending'
    AND earlier.failures<${failuresBeforeUnblocking} AND earlier.rowid<d.rowid
    AND earlier.source=d.source AND earlier.thread=d.thread AND earlier.ticket_id=d.ticket_id)`;
  const pending = `FROM source_deliveries d WHERE d.status='pending' AND ${unblocked}`;
  const ready = db.query<{ source: string; body: string }, [number]>(`SELECT source,body ${pending} AND due<=? ORDER BY rowid`);
  const deadlines = db.query<{ source: string; due: number }, []>(`SELECT source,MIN(due) AS due ${pending} GROUP BY source ORDER BY due`);
  const retry = db.query(`UPDATE source_deliveries SET failures=failures+1, due=?+MIN(300000,5000 << MIN(failures,6))
    WHERE id=? AND status='pending'`);
  const drop = db.query("UPDATE source_deliveries SET status='dropped',drop_reason=? WHERE id=? AND status='pending'");
  // Withdrawal prevents another attempt, but cannot undo a send that was already in flight.
  const sent = db.query(`UPDATE source_deliveries SET status='sent',drop_reason=NULL WHERE id=?
    AND (status='pending' OR drop_reason='withdrawn')`);

  function next(at: number) {
    for (const { source, body } of ready.iterate(at)) {
      const send = sender(source);
      if (send) return { send, message: JSON.parse(body) as OutboundMessage };
    }
  }

  let flushing = false;
  return {
    enqueue(message) {
      const { id, channel } = message;
      if (channel.source === 'local') return;
      if (channel.source === 'feishu') {
        if (feishu && !lookup.get(id)) feishu.enqueue(message);
      } else if (!feishu?.status(id)) insert.run(id, JSON.stringify(message), Date.now());
    },
    status: id => lookup.get(id)?.status ?? feishu?.status(id),
    withdraw(id) {
      if (lookup.get(id)) drop.run('withdrawn', id);
      else feishu?.withdraw(id);
    },
    nextDue() {
      const feishuDue = feishu?.nextDue?.();
      for (const { source, due } of deadlines.iterate()) {
        if (feishuDue !== undefined && feishuDue <= due) break;
        // No active sender (disabled, unloaded or missing) means wait for a source change, not a timer.
        if (sender(source)) return due;
      }
      return feishuDue;
    },
    async flush(signal) {
      if (db.inTransaction) throw new Error('Channel delivery requires a committed queue');
      if (flushing || signal.aborted) return;
      flushing = true;
      try {
        await feishu?.flush(signal);
        while (!signal.aborted) {
          const row = next(Date.now());
          if (!row) return;
          const { message, send } = row;
          const { id } = message;
          if (!allowed(message)) { drop.run('channelIgnored', id); continue; }
          let result: 'sent' | 'gone';
          try { result = await send(message, signal); }
          catch {
            if (signal.aborted) return;
            retry.run(Date.now(), id);
            continue;
          }
          if (result === 'gone') drop.run('channelGone', id);
          else sent.run(id);
        }
      } finally { flushing = false; }
    },
  };
}
