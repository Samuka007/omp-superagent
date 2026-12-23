import type { Database } from 'bun:sqlite';
import type { Outbox, OutboundMessage } from '../../../../dsh-superagent-prototype/src/core/index.ts';
import type { Collection } from '../../infra/store.ts';

export interface ReplyChannel extends Pick<Outbox, 'status' | 'withdraw'> {
  enqueue(message: OutboundMessage): void;
  flush(signal: AbortSignal): Promise<void>;
  nextDue?(): number | undefined;
}

/** Called inside Engine transactions; nudge only schedules delivery after the commit. */
export function createOutbox(db: Database, drafts: Collection<OutboundMessage>, nudge: () => void, channel?: ReplyChannel): Outbox {
  const withdrawn = db.query(`SELECT 1 FROM domain WHERE kind='withdrawn-draft' AND id=?`);
  const withdrawDraft = db.query(`DELETE FROM domain WHERE kind='draft' AND id=?`);
  const retainWithdrawal = db.query(`INSERT OR IGNORE INTO domain VALUES ('withdrawn-draft',?,'{}')`);
  return {
    send(message) {
      if (channel?.status(message.id) || withdrawn.get(message.id) || drafts.get(message.id)) return;
      drafts.save(message);
      if (channel) {
        channel.enqueue(message);
        nudge();
      }
    },
    status(id) {
      return channel?.status(id) ?? (drafts.get(id) ? 'pending' : withdrawn.get(id) ? 'dropped' : undefined);
    },
    withdraw(id) {
      const status = channel?.status(id);
      if (status === 'sent') return;
      if (channel && status === 'pending') {
        channel.withdraw(id);
        nudge(); // Withdrawing an earlier message can unblock its conversation.
      }
      if (withdrawDraft.run(id).changes) retainWithdrawal.run(id);
    },
  };
}
