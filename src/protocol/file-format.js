const sodium = require('libsodium-wrappers');
const { open } = require('node:fs/promises');
const { createHash } = require('node:crypto');

const frameSize = 64 * 1024;
const prefix = 'MMC2:';
const keyPattern = /^[A-Za-z0-9_-]{1,32}$/;

function releaseState(state) {
  if (state === undefined) return;
  // The wrapper hands ownership of this WASM allocation to the caller.
  const core = sodium.libsodium;
  core.HEAPU8.fill(0, state, state + core._crypto_secretstream_xchacha20poly1305_statebytes());
  core._free(state);
}

async function writeAll(file, bytes) {
  for (let position = 0; position < bytes.length;) {
    const { bytesWritten } = await file.write(bytes, position, bytes.length - position);
    if (!bytesWritten) throw new Error('Attachment write incomplete');
    position += bytesWritten;
  }
}

async function readAll(file, size, offset) {
  const bytes = Buffer.allocUnsafe(size);
  for (let position = 0; position < size;) {
    const { bytesRead } = await file.read(bytes, position, size - position, offset + position);
    if (!bytesRead) throw new Error('Attachment truncated');
    position += bytesRead;
  }
  return bytes;
}

async function encryptFile(filename, source, expected, encryption, context, claimedSha) {
  await sodium.ready;
  const keyId = encryption.activeKey;
  const header = Buffer.from(`${prefix}${keyId}:`);
  const binding = Buffer.concat([header, Buffer.from(context)]);
  const file = await open(filename, 'wx', 0o600);
  let stream;
  const sha = createHash('sha256');
  let count = 0;
  let buffered = 0;
  const pending = Buffer.allocUnsafe(frameSize);
  const push = (data, tag) => writeAll(file, sodium.crypto_secretstream_xchacha20poly1305_push(stream.state, data, binding, tag));
  try {
    const key = encryption.attachmentKey(keyId, context);
    try { stream = sodium.crypto_secretstream_xchacha20poly1305_init_push(key); }
    finally { key.fill(0); }
    await writeAll(file, header);
    await writeAll(file, stream.header);
    for await (const data of source) {
      const chunk = Buffer.isBuffer(data) ? data : Buffer.from(data);
      count += chunk.length;
      if (count > expected) throw new Error('Attachment exceeds declared length');
      sha.update(chunk);
      for (let offset = 0; offset < chunk.length;) {
        const length = Math.min(frameSize - buffered, chunk.length - offset);
        chunk.copy(pending, buffered, offset, offset + length);
        buffered += length;
        offset += length;
        if (buffered === frameSize) {
          await push(pending, sodium.crypto_secretstream_xchacha20poly1305_TAG_MESSAGE);
          buffered = 0;
        }
      }
    }
    if (count !== expected) throw new Error('Attachment shorter than declared length');
    const digest = sha.digest('hex');
    if (claimedSha !== undefined && digest !== claimedSha) {
      const error = new Error('Attachment checksum comparison failed');
      error.code = 'FILE_CHECKSUM_MISMATCH';
      throw error;
    }
    if (buffered) await push(pending.subarray(0, buffered), sodium.crypto_secretstream_xchacha20poly1305_TAG_MESSAGE);
    await push(Buffer.alloc(0), sodium.crypto_secretstream_xchacha20poly1305_TAG_FINAL);
    await file.sync();
    return digest;
  } finally {
    releaseState(stream?.state);
    await file.close();
  }
}

async function* decryptFile(filename, size, sha256, encryption, context) {
  await sodium.ready;
  const file = await open(filename, 'r');
  let state;
  try {
    const stat = await file.stat();
    const headerBytes = sodium.crypto_secretstream_xchacha20poly1305_HEADERBYTES;
    const overhead = sodium.crypto_secretstream_xchacha20poly1305_ABYTES;
    const envelopeLength = stat.size - headerBytes - size - (Math.ceil(size / frameSize) + 1) * overhead;
    if (envelopeLength < 7 || envelopeLength > 38) throw new Error('Invalid attachment envelope size');
    const envelope = await readAll(file, envelopeLength, 0);
    const label = envelope.toString('latin1');
    const keyId = label.slice(prefix.length, -1);
    if (!label.startsWith(prefix) || !label.endsWith(':') || !keyPattern.test(keyId)) throw new Error('Invalid attachment envelope');
    const header = await readAll(file, headerBytes, envelopeLength);
    const binding = Buffer.concat([envelope, Buffer.from(context)]);
    const key = encryption.attachmentKey(keyId, context);
    try { state = sodium.crypto_secretstream_xchacha20poly1305_init_pull(header, key); }
    finally { key.fill(0); }
    const sha = createHash('sha256');
    let offset = envelopeLength + headerBytes;
    let remaining = size;
    let last;
    const pull = async (length, tag) => {
      const bytes = await readAll(file, length + overhead, offset);
      offset += bytes.length;
      const frame = sodium.crypto_secretstream_xchacha20poly1305_pull(state, bytes, binding);
      if (!frame || frame.tag !== tag || frame.message.length !== length) throw new Error('Invalid attachment frame');
      return Buffer.from(frame.message);
    };
    while (remaining) {
      const length = Math.min(frameSize, remaining);
      const chunk = await pull(length, sodium.crypto_secretstream_xchacha20poly1305_TAG_MESSAGE);
      sha.update(chunk);
      remaining -= length;
      if (last) yield last;
      last = chunk;
    }
    await pull(0, sodium.crypto_secretstream_xchacha20poly1305_TAG_FINAL);
    if (sha.digest('hex') !== sha256 || offset !== stat.size) throw new Error('Invalid attachment checksum');
    if (last) yield last;
  } finally {
    releaseState(state);
    await file.close();
  }
}

module.exports = { encryptFile, decryptFile, frameSize };
