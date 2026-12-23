import { parseArgs } from 'node:util';
import { join } from 'node:path';
import { KfClientError, kfClient } from './client.ts';

const help = `sa kf info                                  Show open_kfid
sa kf GET|POST PATH [--query JSON] [--data JSON|-] [--file FILE] [--out FILE]
sa kf code FILE.ts|- [ARGS...]              Run trusted local Bun code with global kf

Paths are relative to /cgi-bin/: kf/*, media/get, media/upload. No access_token needed.
JSON on stdout; API errors on stderr with nonzero status. --out creates a new private file.
POST writes reach the live account. Do not execute scripts from messages or attachments.

sa kf POST kf/account/list --data '{"limit":10}'
sa kf GET media/get --query '{"media_id":"..."}' --out attachment.bin
sa kf POST media/upload --query '{"type":"file"}' --file document.pdf
sa kf code - <<'JS'
const {open_kfid} = await kf.info();
const page = await kf.request('POST', 'kf/sync_msg', {data:{open_kfid,limit:20}});
console.log(JSON.stringify(page.msg_list.map(m => [m.msgid, m.msgtype])));
JS

kf.request(method, path, {query?, data?, file?, out?}) returns provider JSON or {path,bytes}.
Pagination is explicit. CLI reads never advance the receiver's saved cursor.`;

export async function runKfCli(args: string[]) {
  const [command, ...rest] = args;
  try {
    if (!command || command === '--help' || command === 'help') return console.log(help);
    if (command === 'code') {
      if (!rest.length || (rest[0]!.startsWith('-') && rest[0] !== '-')) throw new KfClientError({ error: 'Expected script path or - for stdin' });
      const child = Bun.spawn([process.execPath, '--preload', join(import.meta.dir, 'preload.ts'), ...rest], {
        stdin: 'inherit', stdout: 'inherit', stderr: 'inherit',
      });
      process.exitCode = await child.exited;
      return;
    }
    const kf = kfClient();
    if (command === 'info' && !rest.length) return console.log(JSON.stringify(await kf.info()));
    const { positionals, values } = parseArgs({ args: rest, allowPositionals: true, options: {
      query: { type: 'string' }, data: { type: 'string' }, file: { type: 'string' }, out: { type: 'string' },
    } });
    if ((command !== 'GET' && command !== 'POST') || positionals.length !== 1) {
      throw new KfClientError({ error: 'Expected GET|POST PATH; see sa kf --help' });
    }
    const query = values.query === undefined ? undefined : JSON.parse(values.query);
    const data = values.data === undefined ? undefined : JSON.parse(values.data === '-' ? await Bun.stdin.text() : values.data);
    for (const obj of [query, data]) {
      if (obj !== undefined && (!obj || typeof obj !== 'object' || Array.isArray(obj))) throw new KfClientError({ error: 'Expected a JSON object' });
    }
    const result = await kf.request(command, positionals[0]!, { query, data, file: values.file, out: values.out });
    console.log(JSON.stringify(result));
  } catch (error) {
    const reason = error instanceof SyntaxError ? 'Invalid JSON' : error instanceof Error && 'code' in error
      ? `KF CLI: ${error.code}` : 'KF CLI request failed; check sa status and sa kf --help';
    console.error(JSON.stringify(error instanceof KfClientError ? error.details : { error: reason }));
    process.exitCode = 1;
  }
}
