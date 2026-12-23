import { z } from 'zod';

export const textMessage = z.object({ msgtype: z.literal('text'), text: z.object({ content: z.string() }) });
const mergedMessage = z.object({ msgtype: z.literal('merged_msg'), merged_msg: z.object({
  item: z.array(z.object({ sender_name: z.union([z.string(), z.number()]).optional(), msg_content: z.string() })),
}) });
export const inbound = z.object({
  msgid: z.string().min(1), origin: z.literal(3), open_kfid: z.string(), external_userid: z.string().min(1),
  send_time: z.number().int().positive(),
}).and(z.union([textMessage, mergedMessage,
  z.object({ msgtype: z.string().regex(/^[a-z0-9_]+$/).refine(type => type !== 'text' && type !== 'event') })
    .transform(({ msgtype }) => ({ msgtype: 'reference' as const, originalType: msgtype })),
]));

export const sendFailure = z.object({ msgtype: z.literal('event'), event: z.object({
  event_type: z.literal('msg_send_fail'), open_kfid: z.string(), external_userid: z.string(),
  fail_msgid: z.string(), fail_type: z.number().int(),
}) });

export function transcript(items: readonly { sender_name?: string | number; msg_content: string }[]) {
  const lines: string[] = [];
  for (const item of items) {
    let content: unknown;
    try { content = JSON.parse(item.msg_content); } catch { continue; }
    const text = textMessage.safeParse(content);
    if (text.success && text.data.text.content.trim()) {
      lines.push(`${item.sender_name ?? '微信用户'}：${text.data.text.content}`);
    }
  }
  return lines.join('\n');
}

export function* textParts(text: string) {
  const limit = 2048;
  if (Buffer.byteLength(text) <= limit) { yield text; return; }
  let bytes = 0;
  let start = 0;
  let end = 0;
  for (const char of text) {
    const size = Buffer.byteLength(char);
    if (bytes + size > limit) {
      yield text.slice(start, end);
      start = end;
      bytes = 0;
    }
    bytes += size;
    end += char.length;
  }
  if (end > start) yield text.slice(start, end);
}
