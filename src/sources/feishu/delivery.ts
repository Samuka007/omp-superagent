import type { Database } from 'bun:sqlite';
import type { OutboundMessage } from '../../../../dsh-superagent-prototype/src/core/index.ts';
import { checkedImText } from '../../../../dsh-superagent-prototype/src/infra/text.ts';
import { acceptsFeishu, feishuScope, type FeishuAccess, type FeishuConfig } from './config.ts';
import { FeishuReplyError, replyTimeoutMs } from './reply.ts';
import type { Message } from '../registry.ts';

type Receipt = { messageId: string; threadId?: string };
export type DeliveryStatus = 'pending' | 'sent' | 'dropped';
type Chat = { chatId: string; direct: number };
type Pending = Chat & { id: string; target: string; text: string; thread: string };

export interface Delivery {
  resolve(message: Message): Message;
  admit(message: Message): void;
  enqueue(message: OutboundMessage): void;
  status(id: string): DeliveryStatus | undefined;
  withdraw(id: string): void;
  /** Earliest runnable send or expiration, including deadlines that have already passed. */
  nextDue(): number | undefined;
  flush(signal: AbortSignal): Promise<void>;
}
const retryDelay = 'MIN(300000, 5000 << MIN(failures, 6))';
// Leave time for the CLI round trip before the first possible remote send's one-hour key expires.
const retryWindowMs = 3_600_000 - replyTimeoutMs;

export function delivery(db: Database, access: FeishuAccess,
  send: (target: string, text: string, key: string, signal: AbortSignal) => Promise<Receipt>, now = Date.now): Delivery {
  const { owner, since } = access;
  const fields = [
    'ticket_id TEXT', 'failures INTEGER NOT NULL DEFAULT 0', 'next_attempt_at INTEGER NOT NULL DEFAULT 0',
    'attempt_at INTEGER', 'uncertain_since INTEGER', 'last_error TEXT', 'failed_at INTEGER',
    'dropped_at INTEGER', 'drop_reason TEXT',
  ];
  db.transaction(() => {
    db.run(`CREATE TABLE IF NOT EXISTS feishu_admissions (
      message_id TEXT PRIMARY KEY NOT NULL, owner TEXT NOT NULL, chat_id TEXT NOT NULL,
      thread TEXT NOT NULL, created_at INTEGER NOT NULL, direct INTEGER NOT NULL DEFAULT 1)`);
    // Only DMs were admitted before the chat type was persisted.
    if (!db.query(`SELECT 1 FROM pragma_table_info('feishu_admissions') WHERE name='direct'`).get()) {
      db.run(`ALTER TABLE feishu_admissions ADD COLUMN direct INTEGER NOT NULL DEFAULT 1`);
    }
    db.run(`CREATE TABLE IF NOT EXISTS feishu_thread_aliases (
      owner TEXT NOT NULL, chat_id TEXT NOT NULL, alias TEXT NOT NULL, thread TEXT NOT NULL,
      PRIMARY KEY (owner, chat_id, alias))`);
    db.run(`CREATE TABLE IF NOT EXISTS feishu_deliveries (
      id TEXT PRIMARY KEY NOT NULL, target TEXT NOT NULL, text TEXT NOT NULL,
      state TEXT NOT NULL CHECK (state IN ('pending','claimed','sent','dropped','uncertain')),
      reply_id TEXT, reply_thread_id TEXT, ${fields.join(', ')})`);
    if (!db.query(`SELECT 1 FROM pragma_table_info('feishu_deliveries') WHERE name='attempt_at'`).get()) {
      for (const field of fields) db.run(`ALTER TABLE feishu_deliveries ADD COLUMN ${field}`);
      // Legacy attempts have no reliable timestamp or receipt; never replay them.
      db.run(`UPDATE feishu_deliveries SET state='uncertain', last_error='legacy_unknown'
        WHERE state IN ('claimed','uncertain')`);
      if (db.query(`SELECT 1 FROM sqlite_schema WHERE type='table' AND name='domain'`).get()) {
        db.run(`UPDATE feishu_deliveries AS d SET ticket_id = (
          SELECT body->>'$.ticketId' FROM domain WHERE kind='draft' AND id=d.id)`);
      }
    }
    const at = now();
    // A crashed claim counts as an ambiguous failed attempt, using the original attempt time.
    db.query(`UPDATE feishu_deliveries SET state='pending', failures=failures+1,
      next_attempt_at=attempt_at+${retryDelay}, uncertain_since=COALESCE(uncertain_since, attempt_at),
      last_error='interrupted', failed_at=? WHERE state='claimed'`).run(at);
    db.query(`UPDATE feishu_deliveries AS d SET state='dropped', dropped_at=?, drop_reason='source_no_longer_listens'
      WHERE state='pending' AND EXISTS (
        SELECT 1 FROM feishu_admissions a WHERE a.message_id=d.target AND (a.owner<>? OR a.created_at<?))`).run(at, owner, since);
    db.run(`CREATE INDEX IF NOT EXISTS feishu_delivery_state ON feishu_deliveries(state)`);
    db.run(`CREATE INDEX IF NOT EXISTS feishu_delivery_ticket ON feishu_deliveries(ticket_id, state)`);
  })();

  const findAlias = db.query<{ thread: string }, [string, string, string]>(`SELECT thread FROM feishu_thread_aliases
    WHERE owner=? AND chat_id=? AND alias=?`);
  const putAlias = db.query(`INSERT INTO feishu_thread_aliases VALUES (?,?,?,?) ON CONFLICT DO NOTHING`);
  const putAdmission = db.query(`INSERT INTO feishu_admissions(message_id,owner,chat_id,thread,created_at,direct)
    VALUES (?,?,?,?,?,?) ON CONFLICT DO NOTHING`);
  const target = db.query<Chat, [string, string, string, number, string]>(`SELECT chat_id AS chatId,direct
    FROM feishu_admissions WHERE message_id=?1 AND thread=?2 AND owner=?3 AND created_at>=?4
    AND NOT EXISTS (SELECT 1 FROM feishu_deliveries WHERE id=?5)`);
  const queue = db.query(`INSERT INTO feishu_deliveries(id,target,text,state,ticket_id,next_attempt_at,uncertain_since)
    VALUES (?,?,?,'pending',?,?,NULL) ON CONFLICT(id) DO NOTHING`);
  const lookup = db.query<{ status: DeliveryStatus }, [string]>(`SELECT CASE WHEN state IN ('claimed','uncertain')
    THEN 'pending' ELSE state END AS status FROM feishu_deliveries WHERE id=?`);
  const bound = `FROM feishu_deliveries d JOIN feishu_admissions a ON a.message_id=d.target
    WHERE a.owner=?1 AND a.created_at>=?2`;
  const owned = `${bound} AND d.state='pending'`;
  const unsettled = "'pending','uncertain'";
  const scopes = db.query<Chat, [string, number]>(`SELECT DISTINCT a.chat_id AS chatId,a.direct ${bound}
    AND d.state IN (${unsettled})`);
  const revoke = db.query(`UPDATE feishu_deliveries AS d SET state='dropped', dropped_at=?1, drop_reason='source_no_longer_listens'
    WHERE d.state IN (${unsettled}) AND EXISTS (
      SELECT 1 FROM feishu_admissions a WHERE a.message_id=d.target
        AND a.owner=?2 AND a.created_at>=?3 AND a.chat_id=?4 AND a.direct=?5)`);
  // An earlier reply holds its ticket/thread until it stops retrying or has failed three times.
  const unblocked = `NOT EXISTS (
    SELECT 1 FROM feishu_deliveries p JOIN feishu_admissions b ON b.message_id=p.target
    WHERE p.ticket_id=d.ticket_id AND p.rowid<d.rowid AND b.owner=a.owner AND b.created_at>=?2
      AND b.chat_id=a.chat_id AND b.thread=a.thread AND p.state IN ('pending','claimed') AND p.failures<3)`;
  const next = db.query<Pending, [string, number, number]>(`SELECT d.id,d.target,d.text,a.chat_id AS chatId,a.thread,a.direct
    ${owned} AND d.next_attempt_at<=?3 AND ${unblocked} ORDER BY d.rowid LIMIT 1`);
  // Keep already-due rows visible if a retry matures just as a flush stops finding work.
  const due = db.query<{ due: number | null }, [string, number]>(`SELECT MIN(CASE WHEN ${unblocked} THEN
    MIN(d.next_attempt_at, COALESCE(d.uncertain_since+${retryWindowMs}, d.next_attempt_at))
    ELSE d.uncertain_since+${retryWindowMs} END) AS due ${owned}`);
  const claim = db.query(`UPDATE feishu_deliveries SET state='claimed', attempt_at=? WHERE id=? AND state='pending'`);
  const expire = db.query(`UPDATE feishu_deliveries SET state='uncertain', last_error='dedup_expired'
    WHERE state='pending' AND uncertain_since<=?`);
  expire.run(now() - retryWindowMs);
  // An ambiguous attempt re-pins its uncertainty to the original attempt time for one-hour window expiry.
  const fail = db.query(`UPDATE feishu_deliveries SET state=?2, failures=failures+1, last_error=?3, failed_at=?1,
    next_attempt_at=?1+${retryDelay}, uncertain_since=CASE WHEN ?4 THEN COALESCE(uncertain_since, attempt_at)
    ELSE uncertain_since END WHERE id=?5 AND state='claimed'`);
  const gone = db.query(`UPDATE feishu_deliveries SET state='dropped', dropped_at=?1, drop_reason='target_gone',
    last_error=?2, failed_at=?1, failures=failures+1 WHERE id=?3 AND state='claimed'`);
  const withdraw = db.query(`UPDATE feishu_deliveries SET state='dropped', dropped_at=?, drop_reason='withdrawn'
    WHERE id=? AND state IN ('pending','claimed','uncertain')`);
  const record = db.query(`UPDATE feishu_deliveries SET state='sent', reply_id=?, reply_thread_id=?,
    dropped_at=NULL, drop_reason=NULL WHERE id=? AND (state='claimed' OR drop_reason='withdrawn')`);

  function verified(message: Message) {
    const meta = message.feishu;
    if (meta && (meta.messageId === undefined || meta.messageId === message.id)
      && /^om_[\w-]+$/.test(message.id) && /^oc_[\w-]+$/.test(meta.chatId)
      && Number.isSafeInteger(meta.createdAt) && meta.createdAt >= since && acceptsFeishu(message, access)) return meta;
  }

  function canonicalThread(id: string, { chatId, rootId, parentId, threadId }: NonNullable<Message['feishu']>): string {
    const thread = (alias: string | undefined) => alias ? findAlias.get(owner, chatId, alias)?.thread : undefined;
    return thread(id) ?? thread(rootId) ?? thread(parentId) ?? thread(threadId)
      ?? `${chatId}:${rootId || parentId || threadId || id}`;
  }

  function resolve(message: Message): Message {
    const meta = verified(message);
    if (!meta) return message;
    const thread = canonicalThread(message.id, meta);
    return thread === message.thread ? message : { ...message, thread };
  }

  // Only bind native targets derived from the event, not its caller-supplied thread.
  function admit(message: Message): void {
    const meta = verified(message);
    if (!meta) return;
    const { chatId, rootId, parentId, threadId, createdAt, direct } = meta;
    const { id } = message;
    const thread = canonicalThread(id, meta);
    if (!putAdmission.run(id, owner, chatId, thread, createdAt, direct === false ? 0 : 1).changes) return;
    for (const alias of [id, rootId, parentId, threadId]) {
      if (alias) putAlias.run(owner, chatId, alias, thread);
    }
  }

  function listens(config: FeishuConfig | undefined, { chatId, direct }: Chat): boolean {
    return config ? feishuScope(config, chatId, direct === 1).listened : direct === 1;
  }

  function enqueue({ id, channel, text, kind, ticketId }: OutboundMessage): void {
    if ((kind !== 'reply' && kind !== 'acknowledgement') || !ticketId || channel.source !== 'feishu'
      || !/^[a-f0-9]{32}$/.test(id) || !text.trim()) return;
    const { messageId, chatId, direct } = channel.address;
    if (!messageId) return;
    const admitted = target.get(messageId, channel.thread, owner, since, id);
    // Historical DM drafts only carried a native message ID; group drafts must name the admitted chat.
    if (!admitted || (chatId === undefined ? admitted.direct !== 1 : chatId !== admitted.chatId)
      || (direct !== undefined && (direct !== 'true' || admitted.direct !== 1))
      || !listens(access.config?.(), admitted)) return;
    queue.run(id, messageId, checkedImText(text), ticketId, now());
  }

  const sent = db.transaction((row: Pending, receipt: Receipt) => {
    if (!record.run(receipt.messageId, receipt.threadId ?? null, row.id).changes) return;
    for (const alias of [receipt.messageId, receipt.threadId]) {
      if (alias) putAlias.run(owner, row.chatId, alias, row.thread);
    }
  });

  let flushing = false;
  async function flush(signal: AbortSignal): Promise<void> {
    if (db.inTransaction) throw new Error('Feishu delivery requires a committed queue');
    if (flushing || signal.aborted) return;
    flushing = true;
    try {
      // A settings change settles revoked receipts even while they are in backoff.
      const config = access.config?.();
      for (const chat of scopes.all(owner, since)) {
        if (!listens(config, chat)) revoke.run(now(), owner, since, chat.chatId, chat.direct);
      }
      while (!signal.aborted) {
        const at = now();
        expire.run(at - retryWindowMs);
        const row = next.get(owner, since, at);
        if (!row) return;
        // Recheck after every awaited attempt: settings may have changed in flight.
        if (!listens(access.config?.(), row)) {
          revoke.run(at, owner, since, row.chatId, row.direct);
          continue;
        }
        if (!claim.run(at, row.id).changes) continue;
        let receipt: Receipt;
        try { receipt = await send(row.target, row.text, row.id, signal); }
        catch (error) {
          const failure = error instanceof FeishuReplyError ? error : undefined;
          const reason = failure?.reason ?? 'send_failed';
          const retryAt = now();
          if (failure?.kind === 'gone') gone.run(retryAt, reason, row.id);
          else fail.run(retryAt, failure?.kind === 'retry' || failure === undefined || failure.kind === 'unknown' ? 'pending' : 'uncertain',
            reason, failure === undefined || failure.kind === 'unknown' ? 1 : 0, row.id);
          console.error(`SA_ERROR feishu ${reason} ref=${row.id.slice(0, 8)}`);
          continue;
        }
        sent(row, receipt);
        console.log(`SA_SENT feishu ref=${row.id.slice(0, 8)}`);
      }
    } finally { flushing = false; }
  }

  return { resolve, admit, enqueue, status: (id: string) => lookup.get(id)?.status,
    withdraw(id: string): void { withdraw.run(now(), id); },
    nextDue: () => due.get(owner, since)?.due ?? undefined, flush };
}
