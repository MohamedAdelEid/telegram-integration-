const Pusher = require('pusher');

const channelFor = sessionId => `private-mmc-${sessionId}`;

function createPublisher(pool, config, client = config ? new Pusher({ ...config, timeout: 8000 }) : null) {
  async function drain() {
    if (!client) return;
    const db = await pool.getConnection();
    let acquired = false;
    try {
      const [[lock]] = await db.query("SELECT GET_LOCK(CONCAT('mmc-notify-', LEFT(SHA2(DATABASE(),256),32)), 0) AS acquired");
      acquired = Number(lock.acquired) === 1;
      if (!acquired) return;
      const [jobs] = await db.query(`SELECT conversation_id, MAX(sequence) AS newest_sequence FROM messaging_realtime_outbox
         WHERE published_at IS NULL GROUP BY conversation_id LIMIT 10`);
      for (const { conversation_id: conversationId, newest_sequence: cursor } of jobs) {
        const [sessions] = await db.execute(
          'SELECT session_id FROM messaging_realtime_recipients WHERE conversation_id = ?', [conversationId],
        );
        const channels = sessions.map(session => channelFor(session.session_id));
        for (let index = 0; index < channels.length; index += 100) {
          await client.trigger(channels.slice(index, index + 100), 'conversation.updated', { cursor: String(cursor) });
        }
        await db.execute(`UPDATE messaging_realtime_outbox SET published_at = UTC_TIMESTAMP(3)
          WHERE conversation_id = ? AND sequence <= CAST(? AS UNSIGNED) AND published_at IS NULL`, [conversationId, cursor]);
      }
    } finally {
      if (acquired) {
        try { await db.query("DO RELEASE_LOCK(CONCAT('mmc-notify-', LEFT(SHA2(DATABASE(),256),32)))"); }
        catch { db.destroy(); }
      }
      db.release();
    }
  }
  return { drain };
}

module.exports = { channelFor, createPublisher };
