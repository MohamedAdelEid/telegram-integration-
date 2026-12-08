import 'dotenv/config';
import { mkdir, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { randomUUID } from 'node:crypto';
import { loadConfig } from './config';
import { createPool } from './database';
import { Identities } from './identities';

async function main() {
  const config = loadConfig();
  const pool = createPool(config);
  const identities = new Identities(pool, config);
  try {
    if (process.argv[2] === 'revoke') {
      await identities.revoke();
      console.log('External access and pending enrollment links revoked.');
      return;
    }
    if (process.argv[2] !== 'enroll') throw new Error('Choose enroll or revoke');
    let sender = '';
    process.stdin.setEncoding('utf8');
    for await (const chunk of process.stdin) {
      sender += chunk;
      if (sender.length > 20) throw new Error('Invalid Telegram identity');
    }
    const token = await identities.issue(sender.trim());
    const directory = path.resolve('.secrets');
    await mkdir(directory, { recursive: true, mode: 0o700 });
    const output = path.join(directory, `telegram-enrollment-${randomUUID()}.txt`);
    await writeFile(output, `/start ${token}\n`, { flag: 'wx', mode: 0o600 });
    console.log(`One-time enrollment command saved privately in ${output}. It expires after 15 minutes.`);
  } finally { await pool.end(); }
}

main().catch(() => {
  console.error('Telegram enrollment operation failed. Check the local configuration and participant state.');
  process.exitCode = 1;
});
