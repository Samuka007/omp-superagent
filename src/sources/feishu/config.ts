import { z } from 'zod';
import { ADMISSION_DEFAULTS, ADMISSION_OPTIONS } from '../../../../dsh-superagent-prototype/src/admission.ts';
import type { Message } from '../registry.ts';

const chatId = /^oc_[a-zA-Z0-9]+$/;
const unique = <T extends z.ZodType, K extends keyof z.output<T>>(schema: T, key: K) =>
  z.array(schema).refine(items => new Set(items.map(item => item[key])).size === items.length, `Duplicate ${String(key)}s`).readonly();
const identity = (pattern: RegExp) => z.strictObject({
  id: z.string().regex(pattern), name: z.string().trim().max(100).optional(),
}).readonly();
const admissionRow = z.strictObject({ listedUnaddressed: z.enum(ADMISSION_OPTIONS.listedUnaddressed).optional(),
  unlistedAddressed: z.enum(ADMISSION_OPTIONS.unlistedAddressed).optional(),
  unlistedUnaddressed: z.enum(ADMISSION_OPTIONS.unlistedUnaddressed).optional(),
}).readonly();
const fields = z.strictObject({
  directMessages: z.boolean(), otherChats: z.enum(['none', 'mentions']),
  chats: unique(z.strictObject({
    chatId: z.string().regex(chatId), name: z.string().trim().max(60).optional(), listen: z.enum(['mentions', 'all']),
  }).readonly(), 'chatId'),
  allowed: unique(identity(/^ou_[a-zA-Z0-9]+$/), 'id'),
  bots: unique(identity(/^(cli|ou)_[a-zA-Z0-9]+$/), 'id'),
  admission: z.record(z.string().regex(/^(direct|other|oc_[a-zA-Z0-9]+)$/), admissionRow).readonly(),
  syncChat: z.string().regex(/^(oc_[a-zA-Z0-9]+)?$/),
});
export const feishuConfigPatch = fields.partial();
export const feishuConfig = fields.extend({
  directMessages: fields.shape.directMessages.default(true), otherChats: fields.shape.otherChats.default('none'),
  chats: fields.shape.chats.prefault([]), allowed: fields.shape.allowed.prefault([]), bots: fields.shape.bots.prefault([]),
  admission: fields.shape.admission.prefault({}), syncChat: fields.shape.syncChat.default(''),
}).readonly();
export type FeishuConfig = z.infer<typeof feishuConfig>;

export type FeishuAccess = { owner: string; since: number; config?: () => FeishuConfig; botId?: string; appId?: string };

type FeishuScope = { listened: true; observed: boolean; row: string } | { listened: false; reason: string };
export function feishuScope(config: FeishuConfig, chatId: string, direct: boolean): FeishuScope {
  if (direct) return config.directMessages ? { listened: true, observed: false, row: 'direct' }
    : { listened: false, reason: 'direct_messages_not_allowed' };
  const chat = config.chats.find(item => item.chatId === chatId);
  if (chat) return { listened: true, observed: chat.listen === 'all', row: chat.chatId };
  return config.otherChats === 'mentions' ? { listened: true, observed: false, row: 'other' }
    : { listened: false, reason: 'chat_not_allowed' };
}

/** Person DMs are isolated by sender; group messages can reach existing tickets independently of admission. */
export function feishuSenderAllowed(config: FeishuConfig, sender: string, human: boolean, direct: boolean, trustDirect = false): boolean {
  if (!sender) return false;
  if (!human) return config.bots.some(entry => entry.id === sender);
  return !direct || trustDirect || config.allowed.some(entry => entry.id === sender)
    || (config.admission.direct?.unlistedAddressed ?? ADMISSION_DEFAULTS.unlistedAddressed) !== 'ignore';
}

/** Scope and identity checks shared by live, history and runtime admission. The ledger validates message IDs and age. */
export function acceptsFeishu(message: Message, access: FeishuAccess): boolean {
  const { feishu, sender } = message;
  if (!feishu?.chatId || !sender || sender === access.botId || sender === access.appId) return false;
  const direct = feishu.direct ?? true;
  const human = message.human ?? true;
  const config = access.config?.();
  if (!config) return direct && human && sender === access.owner;
  return feishuScope(config, feishu.chatId, direct).listened && feishuSenderAllowed(config, sender, human, direct);
}
