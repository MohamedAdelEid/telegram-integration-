import { randomUUID } from 'node:crypto';
import { Message, Update } from 'grammy/types';
import { Pool } from 'mysql2/promise';
import { Config } from './config';
import { first, lockConversation, nextSequence, recordChange, run, transaction } from './database';
import { digest, Identities } from './identities';
import { Gateway, ProviderLimit } from './provider';
import { safeFilename, safeMediaType, Storage } from './storage';

interface Media {
  file_id: string;
  file_size?: number;
  file_name?: string;
  mime_type?: string;
  fallback: string;
}
interface Incoming {
  sender: string;
  displayName: string;
  username: string | null;
  id: number;
  updateId: string;
  edit: boolean;
  body: string;
  reply?: number;
  media?: Media;
}

const numberId = (value: unknown): value is number => typeof value === 'number' && Number.isSafeInteger(value) && value > 0;

function mediaFor(message: Message): Media | undefined {
  if (message.document) return { ...message.document, fallback: 'Document' };
  if (message.video) return { ...message.video, fallback: 'Video.mp4' };
  if (message.audio) return { ...message.audio, fallback: 'Audio' };
  if (message.voice) return { ...message.voice, fallback: 'Voice message.ogg' };
  if (message.animation) return { ...message.animation, fallback: 'Animation.mp4' };
  if (message.video_note) return { ...message.video_note, mime_type: 'video/mp4', fallback: 'Video message.mp4' };
  const photo = message.photo?.reduce((largest, candidate) =>
    candidate.width * candidate.height > largest.width * largest.height ? candidate : largest, message.photo[0]);
  if (photo) return { ...photo, mime_type: 'image/jpeg', fallback: 'Photo.jpg' };
}

export function normalize(update: Update): Incoming | undefined {
  const message = update.message || update.edited_message;
  if (!message || !numberId(message.message_id) || !Number.isSafeInteger(update.update_id) || update.update_id < 0 ||
      message.chat.type !== 'private' || !numberId(message.from?.id) || message.from?.is_bot ||
      message.chat.id !== message.from.id) return;
  const reply = message.reply_to_message;
  return {
    sender: String(message.from.id), id: message.message_id, updateId: String(update.update_id),
    displayName: [message.from.first_name, message.from.last_name].filter(Boolean).join(' ').trim().slice(0, 160).toWellFormed(),
    username: /^[A-Za-z0-9_]{1,64}$/.test(message.from.username || '') ? message.from.username! : null,
    edit: Boolean(update.edited_message), body: (message.text || message.caption || '').slice(0, 8000).toWellFormed(),
    reply: reply?.chat.id === message.chat.id && numberId(reply.message_id) ? reply.message_id : undefined,
    media: mediaFor(message),
  };
}

const contextFor = (id: string, revision: number) => `message:${id}:${revision}`;

export class IncomingUpdates {
  constructor(private readonly pool: Pool, private readonly config: Config, private readonly identities: Identities,
    private readonly storage: Storage, private readonly gateway: Gateway) {}

  async handle(update: Update) {
    const input = normalize(update);
    if (!input) return;
    const { sender, body, edit } = input;
    const start = !edit && /^\/start(?:@[A-Za-z0-9_]+)?\s+([A-Za-z0-9_-]{32})$/.exec(body);
    if (start && this.config.inboxMode === 'private') { await this.identities.enroll(sender, start[1]); return; }
    // Enrollment commands, including malformed tokens, must never enter conversation history.
    if (/^\/start(?:\s|@|$)/i.test(body)) return;
    if (!edit && /^\/unlink(?:@[A-Za-z0-9_]+)?$/.test(body)) { await this.identities.revoke(sender); return; }
    if (!edit && !body && !input.media) return;
    const identity = this.config.inboxMode === 'public' && !edit
      ? await this.identities.admit(sender, input.displayName, input.username)
      : await this.identities.resolve(sender);
    if (!identity) return;
    const operation = digest(this.config, 'operation', sender, input.updateId);
    if (await first(this.pool, 'SELECT 1 FROM messaging_external_operations WHERE identity_id = ? AND operation_digest = ?',
      [identity.id, operation])) return;
    const reference = `${sender}:${input.id}`;
    const referenceDigest = digest(this.config, 'reference', sender, reference);
    let draft: string | undefined;
    let notice = '';
    if (!edit && input.media && !await first(this.pool, 'SELECT 1 FROM messaging_external_messages WHERE identity_id = ? AND reference_digest = ?',
      [identity.id, referenceDigest])) {
      try {
        const file = await this.gateway.file(input.media.file_id, input.media.file_size);
        draft = await this.storage.stage(identity, file, {
          name: safeFilename(input.media.file_name, input.media.fallback),
          media_type: safeMediaType(input.media.mime_type), caption: '',
        });
      } catch (error) {
        if (!(error instanceof ProviderLimit)) throw error;
        notice = '[Attachment unavailable under the bridge transfer policy]';
      }
    }
    let attached = false;
    try {
      attached = await transaction(this.pool, async db => {
        const conversation = await lockConversation(db, identity.conversation_id);
        const confirmed = await this.identities.resolve(sender, db);
        if (!confirmed || confirmed.id !== identity.id) return false;
        if (await first(db, 'SELECT 1 FROM messaging_external_operations WHERE identity_id = ? AND operation_digest = ?', [identity.id, operation])) return false;
        await run(db, 'INSERT INTO messaging_external_operations (identity_id, operation_digest) VALUES (?, ?)', [identity.id, operation]);
        const existing = await first<{ id: string; author_id: string; deleted_at: Date | null; revision: number; content: Buffer }>(db,
          `SELECT m.id, m.author_id, m.deleted_at, m.revision, r.content FROM messaging_external_messages x
           JOIN messaging_messages m ON m.id = x.message_id
           JOIN messaging_message_revisions r ON r.message_id = m.id AND r.revision = m.revision
           WHERE x.identity_id = ? AND x.reference_digest = ? AND m.conversation_id = ?`,
          [identity.id, referenceDigest, conversation.id]);
        if (existing || edit) {
          if (!edit || !existing || existing.author_id !== identity.user_id || existing.deleted_at) return false;
          const current = this.config.encryption.openJson(existing.content, contextFor(existing.id, existing.revision));
          if (current.body === body) return false;
          const revision = existing.revision + 1;
          await run(db, 'INSERT INTO messaging_message_revisions (message_id, revision, content) VALUES (?, ?, ?)',
            [existing.id, revision, this.config.encryption.sealJson({ body }, contextFor(existing.id, revision))]);
          await run(db, 'UPDATE messaging_messages SET revision = ?, edited_at = UTC_TIMESTAMP(3) WHERE id = ?', [revision, existing.id]);
          await recordChange(db, conversation, existing.id);
          return false;
        }
        const reply = input.reply ? await first<{ id: string }>(db, `SELECT m.id FROM messaging_external_messages x
          JOIN messaging_messages m ON m.id = x.message_id
          WHERE x.identity_id = ? AND x.reference_digest = ? AND m.conversation_id = ? AND m.deleted_at IS NULL`,
        [identity.id, digest(this.config, 'reference', sender, `${sender}:${input.reply}`), conversation.id]) : undefined;
        const messageId = randomUUID();
        const sequence = await nextSequence(db, conversation);
        await run(db, `INSERT INTO messaging_messages (id, conversation_id, author_id, client_id, sequence, reply_to_id, delivery)
          VALUES (?, ?, ?, ?, ?, ?, 'local')`, [messageId, conversation.id, identity.user_id, randomUUID(), sequence, reply?.id ?? null]);
        const value = [body, notice].filter(Boolean).join('\n').slice(0, 8000).toWellFormed();
        await run(db, 'INSERT INTO messaging_message_revisions (message_id, revision, content) VALUES (?, 1, ?)',
          [messageId, this.config.encryption.sealJson({ body: value }, contextFor(messageId, 1))]);
        if (draft) {
          const linked = await run(db, `UPDATE messaging_attachments SET message_id = ? WHERE id = ?
            AND state = 'ready' AND message_id IS NULL AND owner_id = ? AND conversation_id = ?`,
          [messageId, draft, identity.user_id, conversation.id]);
          if (linked.affectedRows !== 1) throw new Error('Staged attachment unavailable');
        }
        await run(db, `INSERT INTO messaging_external_messages (identity_id, message_id, part, reference_digest, reference_content)
          VALUES (?, ?, 0, ?, ?)`, [identity.id, messageId, referenceDigest,
          this.config.encryption.sealJson({ reference }, `reference:${identity.id}:${messageId}:0`)]);
        await run(db, 'INSERT INTO messaging_realtime_outbox (conversation_id, sequence, message_id) VALUES (?, ?, ?)',
          [conversation.id, sequence, messageId]);
        return Boolean(draft);
      });
    } finally {
      if (draft && !attached) await this.storage.expire(draft).catch(() => {});
    }
  }
}
