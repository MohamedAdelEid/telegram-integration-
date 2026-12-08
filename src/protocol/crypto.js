const { createCipheriv, createDecipheriv, randomBytes, hkdfSync } = require('node:crypto');

function createEncryption(env = process.env) {
  let keyring;
  try { keyring = JSON.parse(env.MMC_ENCRYPTION_KEYS || '{}'); } catch { throw new Error('Invalid encryption keyring'); }
  if (!keyring || typeof keyring !== 'object' || Array.isArray(keyring)) throw new Error('Invalid encryption keyring');
  const entries = Object.entries(keyring);
  const keys = new Map(entries.map(([id, encoded]) => {
    if (!/^[A-Za-z0-9_-]{1,32}$/.test(id) || typeof encoded !== 'string') throw new Error('Invalid encryption key');
    const key = Buffer.from(encoded, 'base64');
    if (key.length !== 32 || key.toString('base64') !== encoded) throw new Error('Invalid encryption key');
    return [id, key];
  }));
  const active = env.MMC_ACTIVE_KEY;
  if (!keys.has(active)) throw new Error('Configure MMC_ENCRYPTION_KEYS and MMC_ACTIVE_KEY');

  function seal(plaintext, context) {
    const nonce = randomBytes(12);
    const header = Buffer.from(`MMC1:${active}:`);
    const cipher = createCipheriv('aes-256-gcm', keys.get(active), nonce);
    cipher.setAAD(Buffer.concat([header, Buffer.from(context)]));
    const ciphertext = Buffer.concat([cipher.update(plaintext), cipher.final()]);
    return Buffer.concat([header, nonce, cipher.getAuthTag(), ciphertext]);
  }

  function open(payload, context) {
    if (!Buffer.isBuffer(payload) || payload.subarray(0, 5).toString() !== 'MMC1:') throw new Error('Invalid envelope');
    const end = payload.indexOf(58, 5);
    if (end < 6 || end > 37 || payload.length < end + 29) throw new Error('Invalid envelope');
    const key = keys.get(payload.subarray(5, end).toString('ascii'));
    if (!key) throw new Error('Unknown encryption key');
    const offset = end + 1;
    const decipher = createDecipheriv('aes-256-gcm', key, payload.subarray(offset, offset + 12), { authTagLength: 16 });
    decipher.setAAD(Buffer.concat([payload.subarray(0, offset), Buffer.from(context)]));
    decipher.setAuthTag(payload.subarray(offset + 12, offset + 28));
    return Buffer.concat([decipher.update(payload.subarray(offset + 28)), decipher.final()]);
  }

  return {
    seal, open, activeKey: active,
    attachmentKey(id, context) {
      const key = keys.get(id);
      if (!key) throw new Error('Unknown encryption key');
      return Buffer.from(hkdfSync('sha256', key, 'MMC attachment secretstream v1', context, 32));
    },
    sealJson: (value, context) => seal(JSON.stringify(value), context),
    openJson: (value, context) => JSON.parse(open(value, context).toString('utf8')),
  };
}

module.exports = { createEncryption };
