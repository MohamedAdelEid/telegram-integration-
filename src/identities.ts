import { createHash, createHmac, randomBytes, randomUUID, timingSafeEqual } from 'node:crypto';
import { Pool, PoolConnection } from 'mysql2/promise';
import { Config } from './config';
import { first, lockConversation, run, transaction } from './database';

export const provider = 'telegram';
const tokenDigest = (token: string) => createHash('sha256').update(token).digest();
const identityPattern = /^[1-9]\d{0,15}$/;

export function digest(config: Config, purpose: string, identity: string, value?: string): Buffer {
  const terms = value === undefined ? [purpose, provider, identity] : [purpose, provider, identity, value];
  return createHmac('sha256', config.lookup).update(JSON.stringify(terms)).digest();
}

interface Participant {
  user_id: string;
  conversation_id: string;
}
export interface Identity extends Participant {
  id: string;
  identity_digest: Buffer;
  identity_content: Buffer;
  revoked_at: Date | null;
}

export class Identities {
  constructor(private readonly pool: Pool, private readonly config: Config) {}

  private participant() {
    return first<Participant>(this.pool, `SELECT p.user_id, p.conversation_id
      FROM messaging_participants p JOIN messaging_users u ON u.id = p.user_id
      WHERE u.kind = 'external' AND u.disabled_at IS NULL`);
  }

  resolve(sender: string, db: Pool | PoolConnection = this.pool) {
    if (!identityPattern.test(sender)) return;
    return first<Identity>(db, `SELECT i.*, p.conversation_id FROM messaging_external_identities i
      JOIN messaging_participants p ON p.user_id = i.user_id
      JOIN messaging_users u ON u.id = p.user_id AND u.kind = 'external' AND u.disabled_at IS NULL
      WHERE i.provider = ? AND i.identity_digest = ? AND i.revoked_at IS NULL`,
    [provider, digest(this.config, 'identity', sender)]);
  }

  async admit(sender: string, displayName: string, username: string | null): Promise<Identity | undefined> {
    if (!identityPattern.test(sender)) return;
    const identityDigest = digest(this.config, 'identity', sender);
    const profile = { identity: sender, display_name: displayName, username };
    const active = await this.resolve(sender);
    if (active) {
      const previous = this.config.encryption.openJson(active.identity_content, `identity:${active.id}`);
      if (previous.display_name !== displayName || (previous.username ?? null) !== username) {
        await run(this.pool, 'UPDATE messaging_external_identities SET identity_content = ? WHERE id = ? AND revoked_at IS NULL',
          [this.config.encryption.sealJson(profile, `identity:${active.id}`), active.id]);
      }
      return active;
    }

    try {
      await transaction(this.pool, async db => {
        const existing = await first(db, 'SELECT id FROM messaging_external_identities WHERE provider = ? AND identity_digest = ?',
          [provider, identityDigest]);
        if (existing) return; // A previously revoked account stays revoked.
        const operator = await first<{ id: string }>(db,
          "SELECT id FROM messaging_users WHERE kind = 'web' AND disabled_at IS NULL");
        if (!operator) throw new Error('MMC operator account is unavailable');
        const userId = randomUUID();
        const conversationId = randomUUID();
        const identityId = randomUUID();
        await run(db, "INSERT INTO messaging_users (id, kind) VALUES (?, 'external')", [userId]);
        await run(db, 'INSERT INTO messaging_conversations (id) VALUES (?)', [conversationId]);
        await run(db, 'INSERT INTO messaging_participants (conversation_id, user_id) VALUES (?, ?), (?, ?)',
          [conversationId, operator.id, conversationId, userId]);
        await run(db, 'INSERT INTO messaging_external_identities (id, user_id, provider, identity_digest, identity_content) VALUES (?, ?, ?, ?, ?)',
          [identityId, userId, provider, identityDigest, this.config.encryption.sealJson(profile, `identity:${identityId}`)]);
      });
    } catch (error) {
      if ((error as { code?: string }).code !== 'ER_DUP_ENTRY') throw error;
      // A concurrent first message can create the same identity while this transaction rolls back.
    }
    return this.resolve(sender);
  }

  async recipient(conversationId: string): Promise<string | null> {
    const row = await first<Identity>(this.pool, `SELECT i.*, p.conversation_id FROM messaging_external_identities i
      JOIN messaging_participants p ON p.user_id = i.user_id
      JOIN messaging_users u ON u.id = p.user_id AND u.kind = 'external' AND u.disabled_at IS NULL
      WHERE i.provider = ? AND p.conversation_id = ? AND i.revoked_at IS NULL`, [provider, conversationId]);
    if (!row) return null;
    const { identity } = this.config.encryption.openJson(row.identity_content, `identity:${row.id}`);
    if (typeof identity !== 'string' || !identityPattern.test(identity) ||
        !timingSafeEqual(digest(this.config, 'identity', identity), row.identity_digest)) throw new Error('Identity verification failed');
    return identity;
  }

  async issue(sender: string): Promise<string> {
    if (!identityPattern.test(sender)) throw new Error('Invalid Telegram user ID');
    const participant = await this.participant();
    if (!participant) throw new Error('External participant is missing');
    const token = randomBytes(24).toString('base64url');
    const expected = digest(this.config, 'identity', sender);
    await transaction(this.pool, async db => {
      await lockConversation(db, participant.conversation_id);
      const linked = await first<Identity>(db, 'SELECT identity_digest, provider FROM messaging_external_identities WHERE user_id = ?', [participant.user_id]);
      if (linked && (!timingSafeEqual(linked.identity_digest, expected) || (linked as Identity & { provider: string }).provider !== provider)) {
        throw new Error('An existing conversation cannot be transferred to a different identity');
      }
      await run(db, `UPDATE messaging_external_enrollments SET expires_at = UTC_TIMESTAMP(3)
        WHERE user_id = ? AND consumed_at IS NULL AND expires_at > UTC_TIMESTAMP(3)`, [participant.user_id]);
      await run(db, `INSERT INTO messaging_external_enrollments (token_digest, user_id, provider, identity_digest, expires_at)
        VALUES (?, ?, ?, ?, UTC_TIMESTAMP(3) + INTERVAL 15 MINUTE)`, [tokenDigest(token), participant.user_id, provider, expected]);
    });
    return token;
  }

  async enroll(sender: string, token: string): Promise<boolean> {
    if (!identityPattern.test(sender) || !/^[A-Za-z0-9_-]{32}$/.test(token)) return false;
    const participant = await this.participant();
    if (!participant) return false;
    const expected = digest(this.config, 'identity', sender);
    return transaction(this.pool, async db => {
      await lockConversation(db, participant.conversation_id);
      const enrollment = await first<{ identity_digest: Buffer }>(db, `SELECT identity_digest FROM messaging_external_enrollments
        WHERE token_digest = ? AND user_id = ? AND provider = ? AND consumed_at IS NULL AND expires_at > UTC_TIMESTAMP(3) FOR UPDATE`,
      [tokenDigest(token), participant.user_id, provider]);
      if (!enrollment || !timingSafeEqual(enrollment.identity_digest, expected)) return false;
      const linked = await first<Identity & { provider: string }>(db, 'SELECT id, identity_digest, provider FROM messaging_external_identities WHERE user_id = ?', [participant.user_id]);
      if (linked) {
        if (linked.provider !== provider || !timingSafeEqual(linked.identity_digest, expected)) return false;
        await run(db, 'UPDATE messaging_external_identities SET revoked_at = NULL WHERE id = ?', [linked.id]);
      } else {
        const id = randomUUID();
        await run(db, `INSERT INTO messaging_external_identities (id,user_id,provider,identity_digest,identity_content)
          VALUES (?, ?, ?, ?, ?)`,
        [id, participant.user_id, provider, expected, this.config.encryption.sealJson({ identity: sender }, `identity:${id}`)]);
      }
      await run(db, 'UPDATE messaging_external_enrollments SET consumed_at = UTC_TIMESTAMP(3) WHERE token_digest = ?', [tokenDigest(token)]);
      return true;
    });
  }

  async revoke(sender?: string): Promise<boolean> {
    const participant = sender === undefined ? await this.participant() : await this.resolve(sender);
    if (!participant) return false;
    return transaction(this.pool, async db => {
      await lockConversation(db, participant.conversation_id);
      const result = await run(db, 'UPDATE messaging_external_identities SET revoked_at = UTC_TIMESTAMP(3) WHERE user_id = ? AND provider = ? AND revoked_at IS NULL',
        [participant.user_id, provider]);
      await run(db, `UPDATE messaging_external_enrollments SET expires_at = UTC_TIMESTAMP(3)
        WHERE user_id = ? AND consumed_at IS NULL AND expires_at > UTC_TIMESTAMP(3)`, [participant.user_id]);
      return result.affectedRows === 1;
    });
  }
}
