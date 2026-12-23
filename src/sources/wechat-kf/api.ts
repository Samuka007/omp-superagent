import { open } from 'node:fs/promises';
import { z } from 'zod';

export const pollInterval = 30_000;
const configSchema = z.strictObject({
  corpId: z.string().trim().startsWith('ww').min(3),
  secret: z.string().trim().min(8),
  openKfId: z.string().trim().startsWith('wk').min(3),
  replyVia: z.enum(['wechat', 'feishu']).optional(),
  relay: z.strictObject({
    url: z.url({ protocol: /^https$/ }),
    key: z.string().regex(/^[a-f0-9]{64}$/),
  }).optional(),
});
const responseSchema = z.object({ errcode: z.number().int() });
const tokenSchema = z.object({ access_token: z.string().min(1), expires_in: z.number().positive() });
const pageSchema = z.object({ next_cursor: z.string(), has_more: z.union([z.literal(0), z.literal(1)]), msg_list: z.array(z.unknown()) });

export type KfConfig = z.infer<typeof configSchema>;
type Fetcher = (url: URL, options?: BunFetchRequestInit) => Promise<Response>;

export async function readConfig(path: string): Promise<KfConfig> {
  try {
    await using file = await open(path, 'r');
    const stat = await file.stat();
    if (!stat.isFile() || (stat.mode & 0o077) !== 0) throw new Error();
    return configSchema.parse(JSON.parse(await file.readFile('utf8')));
  } catch {
    throw new Error('WeChat KF requires a private .state/wechat-kf.json with corpId, secret and openKfId');
  }
}

export class KfApiError extends Error {
  constructor(readonly code: number) { super(`WeChat KF API error ${code}`); }
}

async function request(url: URL, signal: AbortSignal, body: object | undefined, fetcher: Fetcher): Promise<unknown> {
  let payload: unknown;
  try {
    const response = await fetcher(url, {
      signal: AbortSignal.any([signal, AbortSignal.timeout(10_000)]), redirect: 'error',
      proxy: process.env.OMP_SA_WECHAT_KF_PROXY,
      ...(body && { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) }),
    });
    if (!response.ok) throw new Error();
    payload = await response.json();
  } catch {
    signal.throwIfAborted();
    throw new Error('WeChat KF transport failed');
  }
  const parsed = responseSchema.safeParse(payload);
  if (!parsed.success) throw new Error('Invalid WeChat KF response');
  if (parsed.data.errcode !== 0) throw new KfApiError(parsed.data.errcode);
  return payload;
}

export class KfApi {
  private token?: { value: string; expires: number };
  private refreshing?: Promise<{ value: string; expires: number }>;

  constructor(private readonly config: KfConfig, private readonly signal: AbortSignal, private readonly fetcher: Fetcher = fetch) {}

  private async accessToken() {
    if (this.token && this.token.expires > Date.now()) return this.token;
    return this.refreshing ??= this.refresh().finally(() => { this.refreshing = undefined; });
  }

  private async refresh() {
    const url = new URL('https://qyapi.weixin.qq.com/cgi-bin/gettoken');
    url.searchParams.set('corpid', this.config.corpId);
    url.searchParams.set('corpsecret', this.config.secret);
    const result = tokenSchema.safeParse(await request(url, this.signal, undefined, this.fetcher));
    if (!result.success) throw new Error('Invalid WeChat KF token response');
    const { access_token, expires_in } = result.data;
    return this.token = { value: access_token, expires: Date.now() + Math.max(0, expires_in - 60) * 1000 };
  }

  private async post(endpoint: 'sync_msg' | 'send_msg', body: object, signal: AbortSignal) {
    const call = async (token: string) => {
      const url = new URL(`https://qyapi.weixin.qq.com/cgi-bin/kf/${endpoint}`);
      url.searchParams.set('access_token', token);
      return request(url, signal, { ...body, open_kfid: this.config.openKfId }, this.fetcher);
    };
    signal.throwIfAborted();
    const token = await this.accessToken();
    try { return await call(token.value); }
    catch (error) {
      if (!(error instanceof KfApiError) || ![40014, 42001].includes(error.code)) throw error;
      if (this.token === token) this.token = undefined;
      signal.throwIfAborted();
      return call((await this.accessToken()).value);
    }
  }

  async read(cursor?: string, token?: string) {
    const result = pageSchema.safeParse(await this.post('sync_msg', {
      ...(cursor && { cursor }), ...(token && { token }), limit: 1000,
    }, this.signal));
    if (!result.success) throw new Error('Invalid WeChat KF message page');
    return result.data;
  }

  async send(userId: string, id: string, content: string, signal: AbortSignal) {
    await this.post('send_msg', { touser: userId, msgid: id, msgtype: 'text', text: { content } }, signal);
  }
}
