import { mkdir, rename, rm, access } from 'node:fs/promises';
import path from 'node:path';
import { randomUUID } from 'node:crypto';
import { Pool } from 'mysql2/promise';
import { Config } from './config';
import { first, lockConversation, run, transaction } from './database';
import { Identity } from './identities';
import { Download, ProviderLimit } from './provider';
import { encryptFile, decryptFile } from './protocol/file-format';

export interface FileMetadata {
  name: string;
  media_type: string;
  caption: string;
  sha256?: string;
}

const idPattern = /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/;
export function safeFilename(name: unknown, fallback: string): string {
  if (typeof name !== 'string' || !name || name.length > 255 || !name.isWellFormed() || name === '.' || name === '..' ||
    /[\\/\u0000-\u001f\u007f]/u.test(name)) return fallback;
  return name;
}

export function safeMediaType(input: unknown): string {
  return typeof input === 'string' && input.length <= 100 && /^[a-z0-9.+-]+\/[a-z0-9.+-]+$/i.test(input)
    ? input.toLowerCase() : 'application/octet-stream';
}

export class Storage {
  constructor(private readonly pool: Pool, private readonly config: Config) {}

  private filename(id: string) {
    if (!idPattern.test(id)) throw new Error('Invalid attachment ID');
    return path.join(this.config.storage, `${id}.mmc`);
  }

  async stage(owner: Identity, download: Download, metadata: FileMetadata): Promise<string> {
    if (!Number.isSafeInteger(download.size) || download.size < 1 || download.size > this.config.inboundLimit) {
      throw new ProviderLimit('file_too_large');
    }
    const id = randomUUID();
    const context = `attachment:${id}`;
    const target = this.filename(id);
    const temporary = `${target}.part`;
    try {
      await transaction(this.pool, async db => {
        await lockConversation(db, owner.conversation_id);
        const quota = await first<{ used: string }>(db, `SELECT COALESCE(SUM(byte_count), 0) AS used FROM messaging_attachments
          WHERE conversation_id = ? AND state != 'expired'`, [owner.conversation_id]);
        if (BigInt(quota?.used || 0) + BigInt(download.size) > BigInt(this.config.quota)) throw new ProviderLimit('storage_quota');
        await run(db, `INSERT INTO messaging_attachments (id, conversation_id, owner_id, metadata, byte_count, state)
          VALUES (?, ?, ?, ?, ?, 'staging')`,
        [id, owner.conversation_id, owner.user_id, this.config.encryption.sealJson(metadata, `${context}:metadata`), download.size]);
      });
      await mkdir(this.config.storage, { recursive: true, mode: 0o700 });
      const sha256 = await encryptFile(temporary, download.bytes, download.size, this.config.encryption, `${context}:bytes`);
      await rename(temporary, target);
      const result = await run(this.pool, "UPDATE messaging_attachments SET metadata = ?, state = 'ready' WHERE id = ? AND state = 'staging'",
        [this.config.encryption.sealJson({ ...metadata, sha256 }, `${context}:metadata`), id]);
      if (result.affectedRows !== 1) {
        await rm(target, { force: true });
        throw new Error('Attachment expired');
      }
      return id;
    } catch (error) {
      await this.expire(id).catch(() => {});
      await rm(temporary, { force: true }).catch(() => {});
      // A fetch body has a cancel method when it has not yet been consumed or locked.
      const stream = download.bytes as AsyncIterable<Uint8Array> & { cancel?: () => Promise<void> };
      await stream.cancel?.().catch(() => {});
      throw error;
    }
  }

  async expire(id: string) {
    await run(this.pool, "UPDATE messaging_attachments SET state = 'expired' WHERE id = ? AND message_id IS NULL", [id]);
  }

  async open(id: string, byteCount: number, sealed: Buffer) {
    const filename = this.filename(id);
    const context = `attachment:${id}`;
    const metadata = this.config.encryption.openJson(sealed, `${context}:metadata`) as FileMetadata;
    if (!metadata.sha256 || !/^[0-9a-f]{64}$/.test(metadata.sha256) || !Number.isSafeInteger(byteCount) || byteCount < 1) {
      throw new Error('Invalid attachment metadata');
    }
    await access(filename);
    return {
      name: safeFilename(metadata.name, 'Attachment'),
      caption: typeof metadata.caption === 'string' ? metadata.caption.slice(0, 1000) : '',
      source: decryptFile(filename, byteCount, metadata.sha256, this.config.encryption, `${context}:bytes`) as AsyncIterable<Uint8Array>,
    };
  }
}
