import path from 'node:path';
import { readFileSync } from 'node:fs';
import { createEncryption } from './protocol/crypto';

function required(env: NodeJS.ProcessEnv, key: string): string {
  const value = env[key];
  if (!value) throw new Error(`Missing ${key}`);
  return value;
}

function number(env: NodeJS.ProcessEnv, key: string, fallback: number, maximum: number): number {
  const value = Number(env[key] || fallback);
  if (!Number.isSafeInteger(value) || value < 1 || value > maximum) throw new Error(`Invalid ${key}`);
  return value;
}

export function loadConfig(env: NodeJS.ProcessEnv = process.env) {
  const mode = env.TELEGRAM_MODE || 'disabled';
  if (mode !== 'disabled' && mode !== 'polling') throw new Error('Invalid TELEGRAM_MODE');
  const inboxMode = env.TELEGRAM_INBOX_MODE || 'public';
  if (inboxMode !== 'public' && inboxMode !== 'private') throw new Error('Invalid TELEGRAM_INBOX_MODE');
  const token = env.TELEGRAM_BOT_TOKEN || '';
  if (mode === 'polling' && (env.TELEGRAM_ALLOW_LIVE !== 'true' || !/^\d{5,20}:[A-Za-z0-9_-]{25,100}$/.test(token))) {
    throw new Error('Polling requires a valid bot token and explicit live enablement');
  }
  const encoded = required(env, 'MMC_EXTERNAL_LOOKUP_KEY');
  const lookup = Buffer.from(encoded, 'base64');
  if (lookup.length !== 32 || lookup.toString('base64') !== encoded) throw new Error('Invalid MMC_EXTERNAL_LOOKUP_KEY');
  const host = required(env, 'DB_HOST');
  const remote = !['localhost', '127.0.0.1', '::1'].includes(host.toLowerCase());
  const password = env.DB_PASS || '';
  if (remote && !password) throw new Error('Missing DB_PASS');
  const pusherValues = [env.PUSHER_APP_ID, env.PUSHER_KEY, env.PUSHER_SECRET, env.PUSHER_CLUSTER];
  if (pusherValues.some(Boolean) && (!pusherValues.every(Boolean) || !/^[a-z0-9]+$/.test(pusherValues[3] || ''))) {
    throw new Error('Invalid Pusher configuration');
  }
  const storage = required(env, 'MMC_STORAGE_PATH');
  if (!path.isAbsolute(storage)) throw new Error('MMC_STORAGE_PATH must be absolute');
  const quota = number(env, 'MMC_STORAGE_QUOTA_MIB', 512, 1048576) * 1048576;
  const uploadLimit = number(env, 'MMC_UPLOAD_LIMIT_MIB', 20, 2048) * 1048576;
  return {
    database: {
      host, password, user: required(env, 'DB_USER'), database: required(env, 'DB_NAME'),
      port: number(env, 'DB_PORT', 3306, 65535),
      ssl: remote || env.DB_TLS_CA ? {
        rejectUnauthorized: true, verifyIdentity: true,
        ...(env.DB_TLS_CA ? { ca: readFileSync(env.DB_TLS_CA) } : {}),
      } : undefined,
    },
    mode, inboxMode, token, lookup, storage: path.resolve(storage), quota, uploadLimit,
    encryption: createEncryption(env),
    pusher: pusherValues[0] ? { appId: pusherValues[0], key: pusherValues[1], secret: pusherValues[2], cluster: pusherValues[3], useTLS: true } : null,
    inboundLimit: Math.min(uploadLimit, number(env, 'TELEGRAM_DOWNLOAD_LIMIT_B', 20000000, 20000000)),
    outboundLimit: number(env, 'TELEGRAM_UPLOAD_LIMIT_B', 50000000, 50000000),
  };
}

export type Config = ReturnType<typeof loadConfig>;
