const test = require('node:test');
const assert = require('node:assert/strict');
const { randomUUID, randomBytes, createHash } = require('node:crypto');
const { spawnSync } = require('node:child_process');
const { mkdtemp } = require('node:fs/promises');
const { tmpdir } = require('node:os');
const path = require('node:path');
const { loadConfig } = require('../dist/config');
const { createPool, first, rows, run } = require('../dist/database');
const { Identities } = require('../dist/identities');
const { normalize, IncomingUpdates } = require('../dist/incoming');
const { OutgoingWork, textParts } = require('../dist/outgoing');
const { DeliveryFailure } = require('../dist/provider');
const { Storage } = require('../dist/storage');
const { createPublisher } = require('../dist/protocol/realtime-publisher');

const keyring = { test: randomBytes(32).toString('base64') };
const keyEnv = {
  MMC_ENCRYPTION_KEYS: JSON.stringify(keyring), MMC_ACTIVE_KEY: 'test',
  MMC_EXTERNAL_LOOKUP_KEY: randomBytes(32).toString('base64'),
};
const configEnv = {
  ...keyEnv, DB_HOST: '127.0.0.1', DB_NAME: 'mmc_test_example', DB_USER: 'test', MMC_STORAGE_PATH: path.resolve('fixture-storage'),
};

function update(updateId, sender, messageId, properties, edit = false, chatType = 'private') {
  return {
    update_id: updateId,
    [edit ? 'edited_message' : 'message']: {
      message_id: messageId, chat: { id: sender, type: chatType },
      from: { id: sender, is_bot: false }, ...properties,
    },
  };
}

test('configuration is fail-closed and never starts live with placeholder settings', () => {
  assert.equal(loadConfig(configEnv).mode, 'disabled');
  assert.throws(() => loadConfig({ ...configEnv, TELEGRAM_MODE: 'polling' }), /explicit live enablement/);
  assert.throws(() => loadConfig({ ...configEnv, TELEGRAM_ALLOW_LIVE: 'true', TELEGRAM_MODE: 'polling' }), /explicit live enablement/);
  assert.throws(() => loadConfig({ ...configEnv, MMC_EXTERNAL_LOOKUP_KEY: 'bad' }), /lookup/i);
  assert.throws(() => loadConfig({ ...configEnv, MMC_STORAGE_PATH: 'relative' }), /absolute/);
});

test('provider updates accept only direct, non-bot, private sender/chat pairs', () => {
  assert.equal(normalize(update(1, 23, 1, { text: 'hello' }, false, 'group')), undefined);
  assert.equal(normalize(update(1, 23, 1, { text: 'hello', chat: { id: 24, type: 'private' } })), undefined);
  assert.equal(normalize(update(1, 23, 1, { text: 'hello', from: { id: 23, is_bot: true } })), undefined);
  const incoming = normalize(update(1, 23, 1, { text: 'hello' }));
  assert.equal(incoming.body, 'hello');
  assert.equal(incoming.sender, '23');
});

test('deterministic provider text splitting preserves surrogate pairs and all input bytes', () => {
  const body = 'x'.repeat(3999) + '😊'.repeat(3000) + '\nfinal';
  const parts = textParts(body);
  assert.equal(parts.join(''), body);
  assert.ok(parts.every(part => part.length <= 4000 && part.isWellFormed()));
});

test('MMC Doc and the independent bridge interoperate over MySQL and private streaming storage', {
  skip: process.env.MMC_TEST_BRIDGE !== '1', timeout: 90000,
}, async t => {
  assert.equal(process.env.DB_HOST, '127.0.0.1');
  assert.match(process.env.DB_NAME || '', /^mmc_test_[a-z0-9_]+$/);
  const root = process.env.MMC_DOC_TEST_ROOT;
  assert.ok(root && path.isAbsolute(root));
  const storagePath = await mkdtemp(path.join(tmpdir(), 'mmc-cross-'));
  Object.assign(process.env, keyEnv, { MMC_STORAGE_PATH: storagePath, DB_TLS_CA: '' });
  const config = loadConfig({ ...process.env, TELEGRAM_INBOX_MODE: 'private' });
  const pool = createPool(config);
  t.after(() => pool.end());
  const empty = await first(pool, 'SELECT COUNT(*) AS tables FROM information_schema.tables WHERE table_schema = DATABASE()');
  assert.equal(Number(empty.tables), 0);
  const password = 'fixture password only for bridge tests';
  for (const [file, args, input] of [['migrate.js', [], undefined], ['provision.js', ['bridge-test'], password]]) {
    const result = spawnSync(process.execPath, [path.join(root, 'scripts', file), ...args], { cwd: root, env: process.env, input });
    assert.equal(result.status, 0, `${file} failed in the local test fixture`);
  }

  const docCrypto = require(path.join(root, 'src', 'crypto.js')).createEncryption(keyEnv);
  const tokenForA = config.encryption.sealJson({ field: 'bridge-to-doc' }, 'test:context');
  assert.equal(docCrypto.openJson(tokenForA, 'test:context').field, 'bridge-to-doc');
  const tokenForB = docCrypto.sealJson({ field: 'doc-to-bridge' }, 'test:context');
  assert.equal(config.encryption.openJson(tokenForB, 'test:context').field, 'doc-to-bridge');

  const docConfig = require(path.join(root, 'src', 'config.js')).loadConfig({
    APP_ORIGIN: 'http://localhost:3847', MMC_INTEGRATION_ENABLED: 'true', MMC_STORAGE_PATH: storagePath,
  });
  const { app } = require(path.join(root, 'server.js')).createApp(docConfig);
  const docPool = require(path.join(root, 'src', 'db.js')).pool;
  t.after(() => docPool.end());
  const server = await new Promise(resolve => {
    const handle = app.listen(0, '127.0.0.1', () => resolve(handle));
  });
  t.after(() => server.close());
  const origin = `http://127.0.0.1:${server.address().port}`;
  docConfig.origin = origin;
  let cookie;
  let csrf;
  async function web(resource, { method = 'GET', payload, headers = {} } = {}) {
    const list = { Origin: origin, ...headers };
    if (cookie) { list.Cookie = cookie; list['X-CSRF-Token'] = csrf; }
    if (payload && !list['Content-Type']) list['Content-Type'] = 'application/json';
    const res = await fetch(origin + '/api/messaging' + resource, {
      method, headers: list, body: Buffer.isBuffer(payload) ? payload : JSON.stringify(payload),
    });
    return { res, status: res.status, data: res.headers.get('content-type')?.includes('json') ? await res.json() : null };
  }
  const login = await web('/session', { method: 'POST', payload: { username: 'bridge-test', password } });
  assert.equal(login.status, 200);
  cookie = login.res.headers.get('set-cookie').split(';')[0];
  csrf = login.data.csrf_token;

  const sender = 470246018;
  const sourceBytes = randomBytes(3 * 65536 + 123);
  const recorded = [];
  let telegramId = 400;
  let nextTextFailure;
  let nextFileFailure;
  const gateway = {
    async file() {
      recorded.push({ type: 'fetch' });
      return { size: sourceBytes.length, bytes: [sourceBytes.subarray(0, 9), sourceBytes.subarray(9)] };
    },
    async text(chat, body, reply) {
      recorded.push({ type: 'text', chat, body, reply });
      if (nextTextFailure) { const error = nextTextFailure; nextTextFailure = null; throw error; }
      return ++telegramId;
    },
    async document(chat, stream, name, caption) {
      const chunks = [];
      for await (const chunk of stream) chunks.push(chunk);
      recorded.push({ type: 'document', chat, bytes: Buffer.concat(chunks), name, caption });
      if (nextFileFailure) { const error = nextFileFailure; nextFileFailure = null; throw error; }
      return ++telegramId;
    },
    async edit(chat, id, body) { recorded.push({ type: 'edit', chat, id, body }); },
    async delete(chat, ids) { recorded.push({ type: 'delete', chat, ids }); },
  };
  const identities = new Identities(pool, config);
  const storage = new Storage(pool, config);
  const inbound = new IncomingUpdates(pool, config, identities, storage, gateway);
  const makeWorker = () => new OutgoingWork(pool, config, identities, storage, gateway);
  const worker = makeWorker();
  const create = payload => web('/conversation/messages', { method: 'POST', payload: { client_id: randomUUID(), ...payload } });
  const currentJob = id => first(pool, `SELECT * FROM messaging_integration_outbox WHERE message_id = ? AND operation = 'message.created'`, [id]);
  let inboundMessage;
  let outboundMessage;

  await t.test('one-time enrollment binds the intended user and prevents unauthorized file retrieval', async () => {
    const expired = await identities.issue(String(sender));
    await run(pool, 'UPDATE messaging_external_enrollments SET expires_at = UTC_TIMESTAMP(3)');
    assert.equal(await identities.enroll(String(sender), expired), false);
    const token = await identities.issue(String(sender));
    await inbound.handle(update(1, sender, 1, { document: { file_id: 'auth-required', file_name: 'forbidden' } }));
    assert.deepEqual(recorded, []);
    assert.equal(await identities.enroll(String(sender + 1), token), false);
    await inbound.handle(update(2, sender, 2, { text: '/start ' + token }));
    assert.ok(await identities.resolve(String(sender)));
    assert.equal(await identities.enroll(String(sender), token), false);
    assert.equal((await web('/conversation/messages')).data.messages.length, 0);
  });

  await t.test('incoming attachments and edits round-trip to MMC Doc and replay safely', async () => {
    const received = update(3, sender, 3, { caption: 'Original caption', document: {
      file_id: 'fixture-document', file_name: 'inbound.bin', file_size: sourceBytes.length, mime_type: 'application/octet-stream',
    } });
    await Promise.all([inbound.handle(received), inbound.handle(received)]);
    await inbound.handle(update(4, sender, 3, { caption: 'Duplicate reference', document: received.message.document }));
    const snapshot = await web('/conversation/messages');
    assert.equal(snapshot.data.messages.length, 1);
    inboundMessage = snapshot.data.messages[0];
    assert.equal(inboundMessage.body, 'Original caption');
    assert.equal(inboundMessage.attachments.length, 1);
    const receivedFile = await web('/attachments/' + inboundMessage.attachments[0].id);
    assert.deepEqual(Buffer.from(await receivedFile.res.arrayBuffer()), sourceBytes);
    assert.equal(receivedFile.res.headers.get('x-content-sha256'), createHash('sha256').update(sourceBytes).digest('hex'));
    await inbound.handle(update(5, sender, 3, { caption: 'Edited caption', document: received.message.document }, true));
    const change = await web('/conversation/changes?after=' + snapshot.data.cursor);
    assert.equal(change.data.messages[0].body, 'Edited caption');
    assert.equal(change.data.messages[0].revision, 2);
  });

  await t.test('one active worker publishes outbound replies, edits and deletions on confirmed mappings', async () => {
    const responses = await Promise.all([create({ body: 'Reply from MMC Doc', reply_to_id: inboundMessage.id }), create({ body: 'Concurrent page write' })]);
    assert.deepEqual(responses.map(result => result.status), [201, 201]);
    outboundMessage = responses[0].data.message;
    const results = await Promise.all([worker.runOnce(), makeWorker().runOnce()]);
    assert.equal(results.filter(Boolean).length, 1);
    assert.equal(await worker.runOnce(), true);
    assert.equal(recorded.find(item => item.body === 'Reply from MMC Doc').reply, 3);
    assert.equal((await currentJob(outboundMessage.id)).status, 'succeeded');
    const patch = await web('/conversation/messages/' + outboundMessage.id, { method: 'PATCH',
      payload: { action: 'edit', body: 'Edited from MMC Doc', revision: outboundMessage.revision } });
    assert.equal(patch.status, 200);
    await worker.runOnce();
    const edit = recorded.find(item => item.type === 'edit');
    assert.equal(edit.body, 'Edited from MMC Doc');
    await web('/conversation/messages/' + outboundMessage.id, { method: 'DELETE' });
    await worker.runOnce();
    assert.deepEqual(recorded.find(item => item.type === 'delete').ids, [edit.id]);
    const liveChange = await web('/conversation/changes?after=0');
    assert.equal(liveChange.data.messages.find(message => message.id === outboundMessage.id).body, null);
  });

  await t.test('multipart retry preserves confirmed parts and streams unmodified web files to the bridge', async () => {
    const metadata = encodeURIComponent(JSON.stringify({ name: 'outbound.bin', caption: 'Original file', media_type: 'application/octet-stream' }));
    const upload = await web('/attachments', { method: 'POST', payload: sourceBytes,
      headers: { 'Content-Type': 'application/octet-stream', 'X-File-Metadata': metadata } });
    assert.equal(upload.status, 201);
    const sent = await create({ body: 'Multipart text', attachment_ids: [upload.data.attachment.id] });
    nextFileFailure = new DeliveryFailure('retry', 'rate_limited', 5);
    await worker.runOnce();
    const firstJob = await currentJob(sent.data.message.id);
    assert.equal(firstJob.status, 'pending');
    assert.equal(firstJob.error_code, 'rate_limited');
    assert.equal((await rows(pool, 'SELECT part FROM messaging_external_messages WHERE message_id = ?', [sent.data.message.id])).length, 1);
    await run(pool, 'UPDATE messaging_integration_outbox SET available_at = UTC_TIMESTAMP(3) WHERE id = ?', [firstJob.id]);
    await makeWorker().runOnce();
    assert.equal((await currentJob(sent.data.message.id)).status, 'succeeded');
    assert.equal(recorded.filter(item => item.body === 'Multipart text').length, 1);
    const attachments = recorded.filter(item => item.type === 'document');
    assert.equal(attachments.length, 2);
    assert.equal(attachments.at(-1).name, 'outbound.bin');
    assert.equal(attachments.at(-1).caption, 'Original file');
    assert.deepEqual(attachments.at(-1).bytes, sourceBytes);
  });

  await t.test('ambiguous delivery and an expired worker claim stay uncertain without automatic resend', async () => {
    const ambiguous = await create({ body: 'Ambiguous attempt' });
    nextTextFailure = new Error('simulated transport loss');
    await worker.runOnce();
    assert.equal((await currentJob(ambiguous.data.message.id)).status, 'uncertain');
    assert.equal(await makeWorker().runOnce(), false);
    assert.equal(recorded.filter(item => item.body === 'Ambiguous attempt').length, 1);
    const retry = await web('/conversation/messages/' + ambiguous.data.message.id, { method: 'PATCH', payload: { action: 'retry' } });
    assert.equal(retry.status, 409);
    const crash = await create({ body: 'Expired attempt' });
    await run(pool, `UPDATE messaging_integration_outbox SET status = 'processing',
      lease_token = ?, lease_until = UTC_TIMESTAMP(3) - INTERVAL 1 SECOND WHERE message_id = ?`, [randomUUID(), crash.data.message.id]);
    assert.equal(await worker.runOnce(), false);
    assert.equal((await currentJob(crash.data.message.id)).status, 'uncertain');
    assert.equal(recorded.filter(item => item.body === 'Expired attempt').length, 0);
  });

  await t.test('bridge publishes the web session cursor and revocation stops inbound processing', async () => {
    const broadcasts = [];
    const client = { trigger: async (channels, event, data) => { broadcasts.push({ channels, event, data }); } };
    const publish = createPublisher(pool, null, client);
    await publish.drain();
    assert.equal(broadcasts.length, 1);
    assert.equal(broadcasts[0].event, 'conversation.updated');
    assert.equal(broadcasts[0].channels.length, 1);
    assert.match(broadcasts[0].channels[0], /^private-mmc-/);
    assert.deepEqual(Object.keys(broadcasts[0].data), ['cursor']);
    const latest = await web('/conversation/changes?after=0');
    assert.equal(latest.data.cursor, broadcasts[0].data.cursor);
    await inbound.handle(update(6, sender, 6, { text: '/unlink' }));
    assert.equal(await identities.resolve(String(sender)), undefined);
    await inbound.handle(update(7, sender, 7, { text: 'blocked after unlink' }));
    const after = await web('/conversation/messages');
    assert.equal(after.data.messages.some(message => message.body === 'blocked after unlink'), false);
  });

  await t.test('public bot inbox creates and routes two independent conversations without enrollment', async () => {
    const unregistered = [472446200, 472446201];
    const names = ['First Telegram Contact', 'Second Telegram Contact'];
    const publicConfig = loadConfig({ ...process.env, TELEGRAM_INBOX_MODE: 'public' });
    const publicIdentities = new Identities(pool, publicConfig);
    const messages = new IncomingUpdates(pool, publicConfig, publicIdentities, storage, gateway);
    const firstUpdate = update(101, unregistered[0], 1, {
      text: 'First contact message', from: { id: unregistered[0], first_name: names[0], username: 'first_fixture', is_bot: false },
    });
    await Promise.all([messages.handle(firstUpdate), messages.handle(firstUpdate)]);
    await messages.handle(update(102, unregistered[1], 1, {
      text: 'Second contact message', from: { id: unregistered[1], first_name: names[1], is_bot: false },
    }));
    const inbox = await web('/conversations');
    assert.equal(inbox.status, 200);
    const [firstThread, secondThread] = names.map(name => inbox.data.conversations.find(thread => thread.name === name));
    assert.ok(firstThread && secondThread);
    assert.notEqual(firstThread.id, secondThread.id);
    assert.equal(firstThread.username, 'first_fixture');
    assert.equal(firstThread.unread, true);
    assert.equal((await fetch(origin + '/api/messaging/conversations')).status, 401);
    const scoped = thread => ({ 'X-Conversation-Id': thread.id });
    const firstHistory = await web('/conversation/messages', { headers: scoped(firstThread) });
    const secondHistory = await web('/conversation/messages', { headers: scoped(secondThread) });
    assert.deepEqual(firstHistory.data.messages.map(message => message.body), ['First contact message']);
    assert.deepEqual(secondHistory.data.messages.map(message => message.body), ['Second contact message']);
    const misrouted = await web('/conversation/messages', { method: 'POST', headers: scoped(firstThread),
      payload: { client_id: randomUUID(), body: 'wrong thread', reply_to_id: secondHistory.data.messages[0].id } });
    assert.equal(misrouted.status, 404);
    assert.equal((await web('/conversation/messages', { headers: { 'X-Conversation-Id': randomUUID() } })).status, 404);
    for (const [index, thread] of [firstThread, secondThread].entries()) {
      const reply = await web('/conversation/messages', { method: 'POST', headers: scoped(thread),
        payload: { client_id: randomUUID(), body: 'Inbox reply ' + index } });
      assert.equal(reply.status, 201);
    }
    const publicWorker = new OutgoingWork(pool, publicConfig, publicIdentities, storage, gateway);
    assert.equal(await publicWorker.runOnce(), true);
    assert.equal(await publicWorker.runOnce(), true);
    for (const [index, sender] of unregistered.entries()) {
      assert.equal(recorded.find(call => call.body === 'Inbox reply ' + index)?.chat, String(sender));
    }
  });
});
