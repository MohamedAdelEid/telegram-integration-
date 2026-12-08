import 'reflect-metadata';
import 'dotenv/config';
import { Module } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { Pool } from 'mysql2/promise';
import { Config, loadConfig } from './config';
import { createPool } from './database';
import { Runtime } from './runtime';

const SETTINGS = Symbol('configuration');
const DATABASE = Symbol('mysql');
@Module({
  providers: [
    { provide: SETTINGS, useFactory: () => loadConfig() },
    { provide: DATABASE, inject: [SETTINGS], useFactory: (config: Config) => createPool(config) },
    { provide: Runtime, inject: [DATABASE, SETTINGS], useFactory: (pool: Pool, config: Config) => new Runtime(pool, config) },
  ],
})
class IntegrationModule {}

async function main() {
  const app = await NestFactory.createApplicationContext(IntegrationModule, { logger: false, abortOnError: false });
  const pool = app.get<Pool>(DATABASE);
  const runtime = app.get(Runtime);
  let closing: Promise<void> | undefined;
  const stop = () => closing ??= (async () => {
    await runtime.stop();
    await pool.end();
    await app.close();
  })();
  for (const signal of ['SIGINT', 'SIGTERM'] as const) {
    process.once(signal, () => { void stop().catch(() => { process.exitCode = 1; }); });
  }
  try {
    if (process.argv.includes('--check')) {
      await runtime.check();
      console.log('Shared database configuration verified.');
    } else await runtime.start();
  } finally { await stop(); }
}

main().catch(() => {
  console.error('Telegram integration stopped. Check its configuration and database access.');
  process.exitCode = 1;
});
