import { setTimeout as sleep } from 'node:timers/promises';
import { stateDir } from '../../infra/paths.ts';
import { KfApi, KfApiError, pollInterval, readConfig } from './api.ts';
import { inbound } from './protocol.ts';

const config = await readConfig(`${stateDir}/wechat-kf.json`).catch(() => {
  console.error('Create a private .state/wechat-kf.json before identifying your WeChat account.');
  process.exit(1);
});
const signal = AbortSignal.timeout(300_000);
const api = new KfApi(config, signal);
const code = `绑定 ${crypto.randomUUID()}`;
const since = Math.floor(Date.now() / 1000);
console.log('在普通微信打开本次的专用客服会话，将下面一行原样发给它。此命令最多等待 5 分钟：');
console.log(code);
let cursor: string | undefined;
try {
  for (;;) {
    let page;
    try { page = await api.read(cursor); }
    catch (error) {
      if (!(error instanceof KfApiError) || error.code !== 45009) throw error;
      await sleep(2 * pollInterval, undefined, { signal });
      continue;
    }
    for (const item of page.msg_list) {
      const event = inbound.safeParse(item);
      if (event.success && event.data.open_kfid === config.openKfId && event.data.send_time >= since
        && event.data.msgtype === 'text' && event.data.text.content.trim() === code) {
        console.log(`external_userid: ${event.data.external_userid}`);
        process.exit(0);
      }
    }
    const advanced = page.next_cursor && page.next_cursor !== cursor;
    if (advanced) cursor = page.next_cursor;
    await sleep(page.has_more && advanced ? 3_000 : pollInterval, undefined, { signal });
  }
} catch (error) {
  const reason = signal.aborted ? 'timed out' : error instanceof KfApiError ? `API error ${error.code}` : 'request failed';
  console.error(`WeChat identity check ${reason}.`);
  process.exitCode = 1;
}
