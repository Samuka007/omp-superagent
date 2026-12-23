import { key, type Repositories, type SourceScope, type Trigger } from '../../../dsh-superagent-prototype/src/core/index.ts';
import { feishuContent, groupId as feishuGroupId } from './feishu/presentation.ts';
import type { Message } from './registry.ts';
import { feishuScope, feishuSenderAllowed, type FeishuConfig } from './feishu/config.ts';

export const DEFAULT_SCOPE = 'default';
const receivingScope = 'receivingScope';

export function groupId(trigger: Trigger) {
  return trigger.source === 'feishu' ? feishuGroupId(trigger) : undefined;
}

export function sourceMessages(owner?: string) {
  return (trigger: Trigger, repo?: Repositories) => ({
    id: trigger.id, text: trigger.text,
    ...(trigger.source === 'wechat-kf' && typeof trigger.meta?.msgid === 'string' ? { msgid: trigger.meta.msgid } : {}),
    ...(trigger.source === 'feishu' ? feishuContent(trigger, owner, repo) : {}),
  });
}
export type MessageView = ReturnType<typeof sourceMessages>;

export function sourceTrigger(source: string, message: Message, at: string): Trigger {
  const { id, sender, text, thread, url, feishu } = message;
  const nativeFeishu = source === 'feishu';
  const direct = nativeFeishu && (feishu?.direct ?? true);
  const mentioned = feishu?.mentioned ?? false;
  const addressed = nativeFeishu ? direct ? 'direct' : mentioned ? 'mention' : null
    : message.addressed === undefined && source === 'local' ? 'direct' : message.addressed;
  const threads = nativeFeishu || !message.threads?.length ? [{ source, id: thread }]
    : [...new Set([thread, ...message.threads])].map(id => ({ source, id }));
  // Legacy DMs can lack Feishu metadata; their canonical thread still carries the chat ID.
  const separator = nativeFeishu ? thread.indexOf(':') : -1;
  const chatId = nativeFeishu ? feishu?.chatId ?? (separator > 0 ? thread.slice(0, separator) : '') : undefined;
  // Feishu replies remain bound to the admitted native message, not a provider override.
  const destination = nativeFeishu ? undefined : message.channel;
  const channel: Trigger['channel'] = destination === null ? undefined : {
    source, thread: destination?.thread ?? thread,
    address: destination?.address ?? (chatId === undefined ? { messageId: id } : {
      messageId: id, chatId, ...(direct ? { direct: 'true' } : {}),
    }),
  };
  return { id: key(source, id), source, threads, actor: { source, id: sender },
    human: !!sender && (message.human ?? (nativeFeishu || source === 'local')), ...(addressed ? { addressed } : {}),
    at, text, ...(channel ? { channel } : {}), ...(url ? { url } : {}),
    meta: nativeFeishu ? { ...feishu, chatId, messageId: id, direct, mentioned }
      : { ...message.meta, [receivingScope]: message.scope ?? DEFAULT_SCOPE },
  };
}

type ScopeInput = Pick<Trigger, 'source' | 'meta'> & Partial<Pick<Trigger, 'actor' | 'human' | 'threads' | 'channel'>>;
type SourceConfig = { enabled: boolean; self?: string; scopes: Readonly<Record<string, { observed: boolean }>> };

/** Intake can inspect the Trigger; mandate revalidation only has its original receiving metadata. */
export function sourceScope(sources: Readonly<Record<string, SourceConfig>>, feishu: FeishuConfig, trustDirect: boolean): SourceScope {
  return { scope(input: ScopeInput) {
    const { source, actor, meta, human, threads, channel } = input;
    if ((actor && actor.source !== source) || threads?.some(thread => thread.source !== source)
      || (channel && channel.source !== source)) return { listened: false, reason: 'source_mismatch' };
    if (human && !actor?.id) return { listened: false, reason: 'not_human' };
    if (source === 'local') return { listened: true, observed: true, row: DEFAULT_SCOPE };
    if (source === 'feishu') {
      const direct = meta.direct !== false;
      const current = feishuScope(feishu, typeof meta.chatId === 'string' ? meta.chatId : '', direct);
      if (current.listened && actor && !feishuSenderAllowed(feishu, actor.id, human === true, direct, trustDirect)) {
        return { listened: false, reason: human ? 'not_a_member' : 'not_human' };
      }
      return current;
    }
    const config = Object.hasOwn(sources, source) ? sources[source] : undefined;
    if (!config?.enabled) return { listened: false, reason: 'source_disabled' };
    if (actor && config.self === actor.id) return { listened: false, reason: 'own_message' };
    const row = typeof meta[receivingScope] === 'string' ? meta[receivingScope] : DEFAULT_SCOPE;
    const scope = Object.hasOwn(config.scopes, row) ? config.scopes[row] : undefined;
    return scope ? { listened: true, observed: scope.observed, row } : { listened: false, reason: 'scope_not_listened' };
  } };
}
