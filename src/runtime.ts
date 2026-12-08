import { Bot, GrammyError } from 'grammy';
import { setTimeout as delay } from 'node:timers/promises';
import { Pool } from 'mysql2/promise';
import { Config } from './config';
import { advisory, first } from './database';
import { Identities } from './identities';
import { IncomingUpdates } from './incoming';
import { OutgoingWork } from './outgoing';
import { TelegramGateway } from './provider';
import { Storage } from './storage';
import { createPublisher } from './protocol/realtime-publisher';

export class Runtime {
  private readonly bot?: Bot;
  private readonly incoming?: IncomingUpdates;
  private readonly outgoing?: OutgoingWork;
  private readonly publisher;
  private timer?: NodeJS.Timeout;
  private work?: Promise<void>;
  private stopped = false;
  private readonly pollingAbort = new AbortController();
  private polling?: Promise<unknown>;
  private resumeStopped?: () => void;
  private nextPublication = 0;

  constructor(private readonly pool: Pool, private readonly config: Config) {
    this.publisher = createPublisher(pool, config.pusher);
    if (config.mode === 'polling') {
      this.bot = new Bot(config.token, { client: { timeoutSeconds: 120 } });
      const gateway = new TelegramGateway(this.bot.api, config);
      const identities = new Identities(pool, config);
      const storage = new Storage(pool, config);
      this.incoming = new IncomingUpdates(pool, config, identities, storage, gateway);
      this.outgoing = new OutgoingWork(pool, config, identities, storage, gateway);
    }
  }

  async check() {
    await first(this.pool, 'SELECT token_digest FROM messaging_external_enrollments LIMIT 0');
    await first(this.pool, 'SELECT session_id FROM messaging_realtime_recipients LIMIT 0');
    await first(this.pool, 'SELECT id FROM messaging_integration_outbox LIMIT 0');
  }

  private tick() {
    if (this.stopped || this.work) return;
    this.work = (async () => {
      try { await this.outgoing?.runOnce(); }
      catch { console.error('Telegram delivery worker could not finish its current pass.'); }
      if (Date.now() < this.nextPublication) return;
      try { await this.publisher.drain(); }
      catch {
        this.nextPublication = Date.now() + 15000;
        console.error('Real-time publication postponed.');
      }
    })().finally(() => { this.work = undefined; });
  }

  async start() {
    await this.check();
    if (this.stopped) return;
    if (!this.bot) {
      console.log('Telegram integration is ready in disabled mode.');
      return new Promise<void>(resolve => {
        this.resumeStopped = resolve;
        this.timer = setInterval(() => {}, 60000);
      });
    }
    const bot = this.bot;
    const incoming = this.incoming;
    // grammY's declarations use its AbortController polyfill type. Node's native signal supplies the same abort behavior.
    const apiSignal = this.pollingAbort.signal as unknown as NonNullable<Parameters<Bot['init']>[0]>;
    this.polling = advisory(this.pool, 'mmc-telegram-poll-', async () => {
      await bot.init(apiSignal);
      if (this.stopped) return true;
      this.timer = setInterval(() => this.tick(), 1200);
      console.log('Telegram integration polling is active.');
      let offset: number | undefined;
      while (!this.stopped) {
        let updates;
        try {
          updates = await bot.api.getUpdates({ offset, timeout: 25, allowed_updates: ['message','edited_message'] }, apiSignal);
        } catch (error) {
          if (this.stopped) break;
          if (error instanceof GrammyError && error.error_code >= 400 && error.error_code < 500 && error.error_code !== 429) throw error;
          const retry = error instanceof GrammyError ? error.parameters.retry_after : undefined;
          await delay(Math.max(1, retry || 3) * 1000, undefined, { signal: this.pollingAbort.signal }).catch(() => {});
          continue;
        }
        for (const update of updates) {
          if (this.stopped) break;
          // A later getUpdates acknowledges only updates whose transaction has committed.
          await incoming?.handle(update);
          offset = update.update_id + 1;
        }
      }
      return true;
    });
    if (!await this.polling && !this.stopped) throw new Error('Another bridge is polling');
  }

  async stop() {
    this.stopped = true;
    if (this.timer) clearInterval(this.timer);
    this.resumeStopped?.();
    this.pollingAbort.abort();
    await this.polling?.catch(() => {});
    await this.work;
  }
}
