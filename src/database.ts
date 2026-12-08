import mysql from 'mysql2';
import { Pool, PoolConnection, RowDataPacket, ResultSetHeader } from 'mysql2/promise';
import { Config } from './config';

type Handle = Pool | PoolConnection;
type Value = string | number | boolean | null | Buffer | Date;

export function createPool(config: Config) {
  const pool = mysql.createPool({
    ...config.database, timezone: 'Z', supportBigNumbers: true, bigNumberStrings: true,
    connectionLimit: 6, queueLimit: 24, connectTimeout: 10000,
  });
  pool.on('connection', connection => {
    connection.query("SET time_zone = '+00:00'", error => { if (error) connection.destroy(); });
  });
  return pool.promise();
}

export async function rows<T>(db: Handle, sql: string, values: Value[] = []): Promise<T[]> {
  const [result] = await db.execute<RowDataPacket[]>(sql, values);
  return result as unknown as T[];
}

export async function first<T>(db: Handle, sql: string, values: Value[] = []): Promise<T | undefined> {
  return (await rows<T>(db, sql, values))[0];
}

export async function run(db: Handle, sql: string, values: Value[] = []): Promise<ResultSetHeader> {
  const [result] = await db.execute<ResultSetHeader>(sql, values);
  return result;
}

export async function transaction<T>(pool: Pool, work: (db: PoolConnection) => Promise<T>): Promise<T> {
  const db = await pool.getConnection();
  try {
    await db.beginTransaction();
    const result = await work(db);
    await db.commit();
    return result;
  } catch (error) {
    await db.rollback();
    throw error;
  } finally {
    db.release();
  }
}

export async function advisory<T>(pool: Pool, key: string, work: () => Promise<T>): Promise<T | undefined> {
  const db = await pool.getConnection();
  let held = false;
  try {
    const row = await first<{ acquired: string }>(db, "SELECT GET_LOCK(CONCAT(?, LEFT(SHA2(DATABASE(),256),32)), 0) AS acquired", [key]);
    held = Number(row?.acquired) === 1;
    if (held) return await work();
  } finally {
    if (held) {
      try { await db.execute("DO RELEASE_LOCK(CONCAT(?, LEFT(SHA2(DATABASE(),256),32)))", [key]); }
      catch { db.destroy(); }
    }
    db.release();
  }
}

export interface Conversation {
  id: string;
  sequence: string;
}
export async function lockConversation(db: PoolConnection, id: string): Promise<Conversation> {
  const current = await first<Conversation>(db, 'SELECT id, sequence FROM messaging_conversations WHERE id = ? FOR UPDATE', [id]);
  if (!current) throw new Error('Conversation missing');
  return current;
}

export async function nextSequence(db: PoolConnection, conversation: Conversation): Promise<string> {
  const sequence = (BigInt(conversation.sequence) + 1n).toString();
  await run(db, 'UPDATE messaging_conversations SET sequence = ? WHERE id = ?', [sequence, conversation.id]);
  conversation.sequence = sequence;
  return sequence;
}

export async function recordChange(db: PoolConnection, conversation: Conversation, messageId: string) {
  const sequence = await nextSequence(db, conversation);
  await run(db, 'INSERT INTO messaging_realtime_outbox (conversation_id, sequence, message_id) VALUES (?, ?, ?)',
    [conversation.id, sequence, messageId]);
  return sequence;
}
