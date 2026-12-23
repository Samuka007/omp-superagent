import { key, type Repositories, type Trigger } from '../../../../dsh-superagent-prototype/src/core/index.ts';

export function groupId({ meta }: Trigger) {
  return meta.direct === false && typeof meta.chatId === 'string' ? meta.chatId : undefined;
}

/** Identity is derived from the active binding, not message text or persisted metadata. */
export function feishuContent(trigger: Trigger, owner?: string, repo?: Repositories) {
  const { actor, human, at, addressed, meta, channel, text } = trigger;
  const author = {
    ...(owner ? { isOwner: human && actor.source === 'feishu' && actor.id === owner } : {}),
    ...(groupId(trigger) ? { actor, human, at, addressed } : {}),
  };
  if (!repo) return author;

  const parent = typeof meta.chatId === 'string' && typeof meta.parentId === 'string'
    ? repo.triggers.get(key('feishu', meta.parentId)) : undefined;
  const repliesTo = parent?.source === 'feishu' && parent.meta.chatId === meta.chatId
    ? { id: parent.id, actor: parent.actor, preview: parent.text.replace(/\s+/g, ' ').slice(0, 160) } : undefined;
  const messageId = channel?.address.messageId;
  const images = messageId && text.includes('img_')
    ? Array.from(text.matchAll(/!\[[^\]\n]*\]\((img_[\w-]+)\)/g), match => match[1]) : undefined;
  return { ...author, ...(repliesTo ? { repliesTo } : {}),
    ...(images?.length ? { attachments: { messageId, images,
      read: '按 lark-im 用 bot 身份读取本消息的图片。资源键只与此 messageId 配对，不借用用户身份。' } } : {}) };
}
