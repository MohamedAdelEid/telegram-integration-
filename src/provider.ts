import { Api, GrammyError, InputFile } from 'grammy';
import { Config } from './config';

export interface Download {
  size: number;
  bytes: AsyncIterable<Uint8Array>;
}
export interface Gateway {
  file(id: string, expected?: number): Promise<Download>;
  text(chat: string, body: string, reply?: number): Promise<number>;
  document(chat: string, source: AsyncIterable<Uint8Array>, name: string, caption: string, reply?: number): Promise<number>;
  edit(chat: string, id: number, body: string): Promise<void>;
  delete(chat: string, ids: number[]): Promise<void>;
}

export class ProviderLimit extends Error {}
export class DeliveryFailure extends Error {
  constructor(readonly category: 'retry' | 'permanent' | 'uncertain', readonly code: string, readonly retrySeconds?: number) {
    super(code);
  }
}

export function normalizeFailure(error: unknown): DeliveryFailure {
  if (error instanceof DeliveryFailure) return error;
  if (error instanceof GrammyError) {
    if (error.error_code === 429) return new DeliveryFailure('retry', 'rate_limited', error.parameters.retry_after);
    if (error.error_code >= 400 && error.error_code < 500) return new DeliveryFailure('permanent', 'provider_rejected');
  }
  return new DeliveryFailure('uncertain', 'provider_outcome_unknown');
}

const replyParameters = (reply?: number) => reply === undefined ? {} : {
  reply_parameters: { message_id: reply, allow_sending_without_reply: true },
};

export class TelegramGateway implements Gateway {
  constructor(private readonly api: Api, private readonly config: Config) {}

  async file(id: string, expected?: number): Promise<Download> {
    if (expected !== undefined && expected > this.config.inboundLimit) throw new ProviderLimit('file_too_large');
    const file = await this.api.getFile(id);
    if ((file.file_size || 0) > this.config.inboundLimit) throw new ProviderLimit('file_too_large');
    if (!file.file_path) throw new ProviderLimit('file_unavailable');
    const segments = file.file_path.split('/');
    if (segments.some(part => !part || part === '.' || part === '..')) throw new ProviderLimit('file_unavailable');
    const resource = segments.map(encodeURIComponent).join('/');
    const response = await fetch(`https://api.telegram.org/file/bot${this.config.token}/${resource}`, {
      redirect: 'error', headers: { 'accept-encoding': 'identity' }, signal: AbortSignal.timeout(120000),
    });
    if (!response.ok || !response.body) {
      await response.body?.cancel();
      if (response.status >= 400 && response.status < 500 && response.status !== 429) throw new ProviderLimit('file_unavailable');
      throw new Error('Provider file transfer failed');
    }
    const header = response.headers.get('content-length');
    const size = header === null ? file.file_size ?? expected : Number(header);
    if (typeof size !== 'number' || !Number.isSafeInteger(size) || size < 1 || size > this.config.inboundLimit ||
        (response.headers.has('content-encoding') && response.headers.get('content-encoding') !== 'identity') ||
        (file.file_size !== undefined && size !== file.file_size) || (expected !== undefined && size !== expected)) {
      await response.body.cancel();
      throw new ProviderLimit('file_length_invalid');
    }
    return { size, bytes: response.body as unknown as AsyncIterable<Uint8Array> };
  }

  async text(chat: string, body: string, reply?: number) {
    return (await this.api.sendMessage(chat, body, { ...replyParameters(reply), link_preview_options: { is_disabled: true } })).message_id;
  }

  async document(chat: string, source: AsyncIterable<Uint8Array>, name: string, caption: string, reply?: number) {
    return (await this.api.sendDocument(chat, new InputFile(source, name), {
      ...replyParameters(reply), ...(caption ? { caption } : {}), disable_content_type_detection: true,
    })).message_id;
  }

  async edit(chat: string, id: number, body: string) {
    try { await this.api.editMessageText(chat, id, body, { link_preview_options: { is_disabled: true } }); }
    catch (error) {
      if (!(error instanceof GrammyError && error.error_code === 400 && /message is not modified/i.test(error.description))) throw error;
    }
  }

  async delete(chat: string, ids: number[]) {
    await this.api.deleteMessages(chat, ids);
  }
}
