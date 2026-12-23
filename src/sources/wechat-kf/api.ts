import { open } from 'node:fs/promises';
import { setTimeout as sleep } from 'node:timers/promises';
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

// Each generation shares one budget across the receiver, sender and all CLI processes.
// Recheck after sleeping so concurrent waiters never spend the same slot.
export class KfLimiter {
  private next = 0;
  private nextPoll = 0;
  private readonly cooldown = new Map<string, number>();

  constructor(private readonly now = Date.now,
    private readonly wait = (ms: number, signal: AbortSignal) => sleep(ms, undefined, { signal })) {}

  async acquire(endpoint: string, unprompted: boolean, signal: AbortSignal) {
    for (;;) {
      signal.throwIfAborted();
      const now = this.now();
      if ((this.cooldown.get(endpoint) ?? 0) > now) throw new KfApiError(45009);
      const delay = Math.max(this.next, unprompted ? this.nextPoll : 0) - now;
      if (delay <= 0) {
        this.next = now + 200;
        if (unprompted) this.nextPoll = now + 6000;
        return;
      }
      await this.wait(delay, signal);
    }
  }

  limited(endpoint: string) { this.cooldown.set(endpoint, this.now() + 60_000); }
}

export class KfApi {
  private token?: { value: string; expires: number };
  private refreshing?: Promise<{ value: string; expires: number }>;

  constructor(private readonly config: KfConfig, private readonly signal: AbortSignal,
    private readonly fetcher: Fetcher = fetch, private readonly limiter = new KfLimiter()) {}

  private async accessToken() {
    if (this.token && this.token.expires > Date.now()) return this.token;
    return this.refreshing ??= this.refresh().finally(() => { this.refreshing = undefined; });
  }

  private async refresh() {
    const url = new URL('https://qyapi.weixin.qq.com/cgi-bin/gettoken');
    url.searchParams.set('corpid', this.config.corpId);
    url.searchParams.set('corpsecret', this.config.secret);
    const result = tokenSchema.safeParse(await this.request(url, undefined, this.signal));
    if (!result.success) throw new Error('Invalid WeChat KF token response');
    const { access_token, expires_in } = result.data;
    return this.token = { value: access_token, expires: Date.now() + Math.max(0, expires_in - 60) * 1000 };
  }

  private async request(url: URL, body: object | undefined, signal: AbortSignal): Promise<unknown> {
    const endpoint = url.pathname;
    const media = endpoint.startsWith('/cgi-bin/media/');
    await this.limiter.acquire(endpoint, endpoint === '/cgi-bin/kf/sync_msg' && !(body && 'token' in body && body.token), signal);
    let payload: unknown;
    try {
      const response = await this.fetcher(url, {
        signal: AbortSignal.any([signal, AbortSignal.timeout(media ? 60_000 : 10_000)]), redirect: 'error',
        proxy: process.env.OMP_SA_WECHAT_KF_PROXY,
        ...(body instanceof FormData ? { method: 'POST', body }
          : body && { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) }),
      });
      if (response.status === 429) {
        this.limiter.limited(endpoint);
        throw new KfApiError(45009);
      }
      if (!response.ok) throw new Error();
      if (media && !body && (response.headers.has('content-disposition') ||
        !/^(application\/json|text\/plain)/i.test(response.headers.get('content-type') ?? ''))) {
        return new Response(response.body, { headers: { 'Content-Type': 'application/octet-stream' } });
      }
      payload = await response.json();
    } catch (error) {
      signal.throwIfAborted();
      if (error instanceof KfApiError) throw error;
      throw new Error('WeChat KF transport failed');
    }
    if (media && body && payload && typeof payload === 'object' && 'media_id' in payload && !('errcode' in payload)) return payload;
    const parsed = responseSchema.safeParse(payload);
    if (!parsed.success) throw new Error('Invalid WeChat KF response');
    if (parsed.data.errcode === 45009) this.limiter.limited(endpoint);
    if (parsed.data.errcode !== 0) throw new KfApiError(parsed.data.errcode);
    return payload;
  }

  private async authenticated(url: URL, body: object | undefined, signal: AbortSignal) {
    const call = (token: string) => {
      url.searchParams.set('access_token', token);
      return this.request(url, body, signal);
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

  /** Private control socket only. Never forward caller-selected hosts, credentials or headers. */
  async handle(req: Request): Promise<Response> {
    const { pathname, searchParams } = new URL(req.url);
    const path = pathname.slice('/kf/'.length);
    if (path === 'info' && req.method === 'GET') return Response.json({ open_kfid: this.config.openKfId });
    const bad = () => Response.json({ error: 'Invalid KF request' }, { status: 400 });
    if (!/^(?:kf\/[a-z0-9_]+(?:\/[a-z0-9_]+)*|media\/(?:get|upload))$/.test(path)
      || [...searchParams.keys()].some(k => k.toLowerCase() === 'access_token')) return bad();
    const url = new URL(`https://qyapi.weixin.qq.com/cgi-bin/${path}`);
    url.search = searchParams.toString();
    let body: object | undefined;
    if (req.method === 'POST') {
      try {
        if (path === 'media/upload') body = await req.formData();
        else {
          const input = await req.json();
          if (!input || typeof input !== 'object' || Array.isArray(input) || 'access_token' in input) return bad();
          body = input;
        }
      } catch { return bad(); }
    } else if (req.method !== 'GET') return bad();
    try {
      const result = await this.authenticated(url, body, AbortSignal.any([this.signal, req.signal]));
      return result instanceof Response ? result : Response.json(result);
    } catch (error) {
      if (error instanceof KfApiError) return Response.json({ errcode: error.code }, { status: error.code === 45009 ? 429 : 502 });
      return Response.json({ error: 'WeChat KF request failed' }, { status: 502 });
    }
  }

  async read(cursor?: string, token?: string) {
    const url = new URL('https://qyapi.weixin.qq.com/cgi-bin/kf/sync_msg');
    const result = pageSchema.safeParse(await this.authenticated(url, {
      open_kfid: this.config.openKfId, ...(cursor && { cursor }), ...(token && { token }), limit: 1000,
    }, this.signal));
    if (!result.success) throw new Error('Invalid WeChat KF message page');
    return result.data;
  }

  async send(userId: string, id: string, content: string, signal: AbortSignal) {
    const url = new URL('https://qyapi.weixin.qq.com/cgi-bin/kf/send_msg');
    await this.authenticated(url, { open_kfid: this.config.openKfId, touser: userId, msgid: id, msgtype: 'text', text: { content } }, signal);
  }
}
