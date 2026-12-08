import { randomUUID, timingSafeEqual } from 'node:crypto';
import { Pool } from 'mysql2/promise';
import { Config } from './config';
import { advisory, first, lockConversation, recordChange, rows, run, transaction } from './database';
import { digest, Identities } from './identities';
import { DeliveryFailure, Gateway, normalizeFailure } from './provider';
import { Storage } from './storage';

type Operation = 'message.created' | 'message.edited' | 'message.deleted';
type FinalState = 'succeeded' | 'failed' | 'pending' | 'uncertain';
interface Job {
  id: string;
  conversation_id: string;
  message_id: string;
  revision: number;
  operation: Operation;
  attempts: number;
  lease_token: string;
}
interface Mapping {
  part: number;
  reference_digest: Buffer;
  reference_content: Buffer;
}
interface FileRow {
  id: string;
  metadata: Buffer;
  byte_count: number;
}

export function textParts(body: string): string[] {
  const parts: string[] = [];
  let current = '';
  for (const codePoint of body) {
    if (current.length + codePoint.length > 4000) {
      parts.push(current);
      current = '';
    }
    current += codePoint;
  }
  if (current) parts.push(current);
  return parts;
}

export class OutgoingWork {
  constructor(private readonly pool: Pool, private readonly config: Config, private readonly identities: Identities,
    private readonly storage: Storage, private readonly gateway: Gateway) {}

  private async recover() {
    const jobs = await rows<Job>(this.pool, `SELECT id, conversation_id, message_id, operation, revision, attempts, lease_token
      FROM messaging_integration_outbox WHERE status = 'processing' AND lease_until <= UTC_TIMESTAMP(3) ORDER BY id LIMIT 20`);
    for (const job of jobs) await this.finish(job, 'uncertain', 'expired_attempt');
  }

  private async claim() {
    return transaction(this.pool, async db => {
      const job = await first<Job>(db, `
        SELECT j.id, j.conversation_id, j.message_id, j.operation, j.revision, j.attempts
        FROM messaging_integration_outbox j
        WHERE j.status = 'pending' AND j.available_at <= UTC_TIMESTAMP(3)
          AND NOT EXISTS (
            SELECT 1 FROM messaging_integration_outbox prior
            WHERE prior.conversation_id = j.conversation_id AND prior.sequence < j.sequence
             AND (prior.status IN ('pending','processing') OR
               (prior.message_id = j.message_id AND (prior.status = 'uncertain' OR
                (prior.operation = 'message.created' AND prior.status = 'failed'))))
          )
        ORDER BY j.id LIMIT 1`);
      if (!job) return;
      const conversation = await lockConversation(db, job.conversation_id);
      job.lease_token = randomUUID();
      const changed = await run(db, `UPDATE messaging_integration_outbox SET status = 'processing', attempts = attempts + 1,
        lease_token = ?, lease_until = UTC_TIMESTAMP(3) + INTERVAL 10 MINUTE
        WHERE id = ? AND status = 'pending' AND available_at <= UTC_TIMESTAMP(3)`, [job.lease_token, job.id]);
      if (!changed.affectedRows) return;
      job.attempts++;
      if (job.operation === 'message.created') {
        await run(db, "UPDATE messaging_messages SET delivery = 'sending' WHERE id = ?", [job.message_id]);
        await recordChange(db, conversation, job.message_id);
      }
      return job;
    });
  }

  private async finish(job: Job, state: FinalState, code: string | null = null, wait = 0, skipped = false) {
    await transaction(this.pool, async db => {
      const conversation = await lockConversation(db, job.conversation_id);
      const result = await run(db, `UPDATE messaging_integration_outbox SET status = ?, error_code = ?,
        available_at = TIMESTAMPADD(SECOND, ?, UTC_TIMESTAMP(3)), lease_token = NULL, lease_until = NULL
        WHERE id = ? AND status = 'processing' AND lease_token = ?`, [state, code, wait, job.id, job.lease_token]);
      if (!result.affectedRows || job.operation !== 'message.created') return;
      const delivery = state === 'succeeded' ? skipped ? 'local' : 'sent' : state;
      await run(db, 'UPDATE messaging_messages SET delivery = ? WHERE id = ?', [delivery, job.message_id]);
      await recordChange(db, conversation, job.message_id);
    });
  }

  private async references(identityId: string, messageId: string, chat: string) {
    const mapped = await rows<Mapping>(this.pool, `SELECT part, reference_digest, reference_content FROM messaging_external_messages
      WHERE identity_id = ? AND message_id = ? ORDER BY part`, [identityId, messageId]);
    return new Map(mapped.map(row => {
      const { reference } = this.config.encryption.openJson(row.reference_content, `reference:${identityId}:${messageId}:${row.part}`);
      if (typeof reference !== 'string' || !reference.startsWith(`${chat}:`) ||
          !timingSafeEqual(row.reference_digest, digest(this.config, 'reference', chat, reference))) {
        throw new DeliveryFailure('permanent', 'invalid_mapping');
      }
      const suffix = reference.slice(chat.length + 1);
      const telegramId = Number(suffix);
      if (!/^[1-9]\d*$/.test(suffix) || !Number.isSafeInteger(telegramId)) throw new DeliveryFailure('permanent', 'invalid_mapping');
      return [row.part, telegramId];
    }));
  }

  private async checkpoint(job: Job, identityId: string, chat: string, part: number, externalId: number) {
    if (!Number.isSafeInteger(externalId) || externalId < 1) throw new DeliveryFailure('uncertain', 'invalid_acknowledgement');
    await transaction(this.pool, async db => {
      await lockConversation(db, job.conversation_id);
      const leased = await first(db, "SELECT id FROM messaging_integration_outbox WHERE id = ? AND lease_token = ? AND status = 'processing'",
        [job.id, job.lease_token]);
      if (!leased) throw new DeliveryFailure('uncertain', 'claim_lost');
      const reference = `${chat}:${externalId}`;
      await run(db, `INSERT INTO messaging_external_messages
        (identity_id, message_id, part, reference_digest, reference_content) VALUES (?, ?, ?, ?, ?)`,
      [identityId, job.message_id, part, digest(this.config, 'reference', chat, reference),
        this.config.encryption.sealJson({ reference }, `reference:${identityId}:${job.message_id}:${part}`)]);
    });
  }

  private async authorize(chat: string, job: Job, identityId: string) {
    const recipient = await this.identities.resolve(chat);
    if (!recipient || recipient.id !== identityId || recipient.conversation_id !== job.conversation_id) {
      throw new DeliveryFailure('permanent', 'recipient_revoked');
    }
    const lease = await first(this.pool, `SELECT id FROM messaging_integration_outbox
      WHERE id = ? AND status = 'processing' AND lease_token = ? AND lease_until > UTC_TIMESTAMP(3)`, [job.id, job.lease_token]);
    if (!lease) throw new DeliveryFailure('uncertain', 'claim_lost');
  }

  private async deliver(job: Job): Promise<boolean> {
    const message = await first<{ deleted_at: Date | null; reply_to_id: string | null; content: Buffer }>(this.pool,
      `SELECT m.deleted_at, m.reply_to_id, r.content FROM messaging_messages m
       JOIN messaging_message_revisions r ON r.message_id = m.id AND r.revision = ?
       WHERE m.id = ? AND m.conversation_id = ?`, [job.revision, job.message_id, job.conversation_id]);
    if (!message) throw new DeliveryFailure('permanent', 'message_missing');
    if (job.operation === 'message.created' && message.deleted_at) return true;
    const chat = await this.identities.recipient(job.conversation_id);
    if (!chat) throw new DeliveryFailure('permanent', 'recipient_revoked');
    const identity = await this.identities.resolve(chat);
    if (!identity) throw new DeliveryFailure('permanent', 'recipient_revoked');
    const mapped = await this.references(identity.id, job.message_id, chat);
    if (job.operation === 'message.deleted') {
      if (mapped.size) {
        await this.authorize(chat, job, identity.id);
        await this.gateway.delete(chat, [...mapped.values()]);
      }
      return false;
    }
    if (job.operation === 'message.edited' && message.deleted_at) return false;
    const { body } = this.config.encryption.openJson(message.content, `message:${job.message_id}:${job.revision}`);
    if (typeof body !== 'string') throw new DeliveryFailure('permanent', 'invalid_message');
    const parts = textParts(body);
    if (job.operation === 'message.edited') {
      const initial = await first<{ content: Buffer }>(this.pool, 'SELECT content FROM messaging_message_revisions WHERE message_id = ? AND revision = 1', [job.message_id]);
      const oldBody = initial && this.config.encryption.openJson(initial.content, `message:${job.message_id}:1`).body;
      const target = mapped.get(0);
      if (typeof oldBody !== 'string' || textParts(oldBody).length !== 1 || parts.length !== 1 || target === undefined) {
        throw new DeliveryFailure('permanent', 'edit_shape_unsupported');
      }
      await this.authorize(chat, job, identity.id);
      await this.gateway.edit(chat, target, parts[0]);
      return false;
    }

    const files = await rows<FileRow>(this.pool, `SELECT id, metadata, byte_count FROM messaging_attachments
      WHERE message_id = ? AND conversation_id = ? AND state = 'ready' ORDER BY created_at, id`, [job.message_id, job.conversation_id]);
    if (files.length > 8 || files.some(file => file.byte_count > this.config.outboundLimit)) {
      throw new DeliveryFailure('permanent', 'provider_file_limit');
    }
    if (!parts.length && !files.length) throw new DeliveryFailure('permanent', 'empty_message');
    const reply = message.reply_to_id ? (await this.references(identity.id, message.reply_to_id, chat)).get(0) : undefined;
    for (let part = 0; part < parts.length + files.length; part++) {
      if (mapped.has(part)) continue;
      await this.authorize(chat, job, identity.id);
      const latest = await first<{ deleted_at: Date | null }>(this.pool, 'SELECT deleted_at FROM messaging_messages WHERE id = ?', [job.message_id]);
      if (latest?.deleted_at) return mapped.size === 0;
      let externalId: number;
      if (part < parts.length) {
        externalId = await this.gateway.text(chat, parts[part], part === 0 ? reply : undefined);
      } else {
        const object = files[part - parts.length];
        let file;
        try { file = await this.storage.open(object.id, object.byte_count, object.metadata); }
        catch { throw new DeliveryFailure('permanent', 'storage_unavailable'); }
        externalId = await this.gateway.document(chat, file.source, file.name, file.caption, part === 0 ? reply : undefined);
      }
      await this.checkpoint(job, identity.id, chat, part, externalId);
      mapped.set(part, externalId);
    }
    return false;
  }

  async runOnce(): Promise<boolean> {
    const worked = await advisory(this.pool, 'mmc-telegram-', async () => {
      await this.recover();
      const job = await this.claim();
      if (!job) return false;
      try {
        const skipped = await this.deliver(job);
        await this.finish(job, 'succeeded', null, 0, skipped);
      } catch (error) {
        const failure = normalizeFailure(error);
        if (failure.category === 'retry' && job.attempts < 8) {
          const wait = Math.min(86400, Math.max(failure.retrySeconds || 0, 2 ** job.attempts + Math.floor(Math.random() * 5)));
          await this.finish(job, 'pending', failure.code, wait);
        } else {
          await this.finish(job, failure.category === 'uncertain' ? 'uncertain' : 'failed', failure.code);
        }
      }
      return true;
    });
    return worked ?? false;
  }
}
