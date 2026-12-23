import { createInterface } from 'node:readline';
import { Readable } from 'node:stream';
import { controlSocket } from './infra/paths.ts';
import { runKfCli } from './sources/wechat-kf/cli.ts';

export async function sa(command: string, name = '', text = '') {
  const response = await fetch('http://localhost/', {
    unix: controlSocket, method: 'POST', timeout: command !== 'idle' && command !== 'sync-members', body: JSON.stringify({ command, name, text }),
  });
  if (!response.ok) throw new Error(await response.text());
  return response.json();
}

if (import.meta.main) {
  const [command, name, ...words] = Bun.argv.slice(2);
  if (!command) {
    console.log(`sa status | pause | resume | settings [PATCH_JSON]
sa settings '{"feishu":{"chats":[{"chatId":"oc_…","listen":"mentions"}]}}' | sync-members
sa load NAME | unload NAME | send local TEXT | reply SEQ TEXT | retry SEQ
sa stop TICKET [REASON] | retry-ticket TICKET | request-status TICKET | note TICKET TEXT
sa unsubscribe THREAD | reevaluate TRIGGER | dismiss DECISION
sa inbox | get SEQ | decisions | decision ID | tickets | ticket ID | threads | thread KEY | trigger ID
sa drafts | sessions | idle | watch
sa kf --help | info | GET|POST PATH | code FILE.ts|-`);
  } else if (command === 'kf') {
    await runKfCli(Bun.argv.slice(3));
  } else if (command === 'watch') {
    const response = await fetch('http://localhost/watch', { unix: controlSocket, timeout: false });
    if (!response.ok || !response.body) throw new Error('monitor unavailable');
    const lines = createInterface({ input: Readable.from(response.body) });
    for await (const line of lines) if (line) console.log(line);
  } else {
    try {
      const result = command === 'settings'
        ? await sa(command, '', name === undefined ? '' : [name, ...words].join(' '))
        : await sa(command, name, words.join(' '));
      console.log(JSON.stringify(result, null, 2));
    } catch (error) {
      console.error(error instanceof Error ? error.message : 'command failed');
      process.exitCode = 1;
    }
  }
}
