# MMC Doc Telegram Integration Service

This TypeScript/NestJS process transports separate private conversations between the MMC Doc operator and people who message the Telegram bot. It uses grammY long polling, MySQL, Pusher Channels, and the shared private object directory. The web application owns all schema changes. The service runs directly on Windows and has its own Node package, environment file, and startup commands.

## Local setup

Use Node.js 24 or later. Install in this directory with `npm ci` and compile with `npm run build`. Apply migrations and provision the web user from the MMC Doc project before starting this service. Use `node dist/main.js --check` to validate shared database access without contacting Telegram or Pusher. Run `node dist/main.js` for disabled local operation. Use two terminals to run the web app and bridge.

The private `.env` contains the shared subset of MMC Doc's configuration. See [.env.example](.env.example) for the available names.

| Settings | Purpose |
| --- | --- |
| `DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_USER`, `DB_PASS`, `DB_TLS_CA` | Database access. Non-loopback connections verify TLS. Use scoped service permissions where the hosting account permits them. |
| `MMC_ENCRYPTION_KEYS`, `MMC_ACTIVE_KEY`, `MMC_EXTERNAL_LOOKUP_KEY` | Versioned AES record keys and separate identity HMAC key. Keep both applications compatible during rotation. |
| `MMC_STORAGE_PATH`, `MMC_UPLOAD_LIMIT_MIB`, `MMC_STORAGE_QUOTA_MIB` | Absolute shared private directory, MMC Doc's per-file limit, and conversation quota. |
| `PUSHER_APP_ID`, `PUSHER_KEY`, `PUSHER_SECRET`, `PUSHER_CLUSTER` | Shared Pusher configuration. Set all four or omit all four. Disabled mode sends no events. |
| `TELEGRAM_MODE`, `TELEGRAM_ALLOW_LIVE`, `TELEGRAM_BOT_TOKEN` | Stay in `disabled` mode until live delivery is authorized. The token is issued by Telegram's BotFather and belongs only in this service's environment. |
| `TELEGRAM_DOWNLOAD_LIMIT_B`, `TELEGRAM_UPLOAD_LIMIT_B` | Optional lower caps for this bridge. The hosted Bot API transport is capped here at 20,000,000 bytes inbound and 50,000,000 bytes per outbound document. MMC Doc can store larger files locally. |

The local web-app configuration and bridge configuration are separate from test fixtures. Keep `.env` and enrollment files outside source control and restrict their NTFS ACLs to the service/operator identities.

## Enable a bot after approval

1. Set the bot token in this service’s private `.env`. Enable `TELEGRAM_MODE=polling` and `TELEGRAM_ALLOW_LIVE=true` only after approving live traffic. Use one polling consumer. The default is `TELEGRAM_INBOX_MODE=public`.
2. Apply MMC Doc’s multi-contact inbox migration. Enable `MMC_INTEGRATION_ENABLED=true` before starting the web process.
3. Each sender opens the private bot chat and sends a message. MMC Doc creates a conversation showing that contact’s Telegram name. The operator selects the conversation and replies from MMC. Contacts only interact with the bot.

The optional private mode retains the legacy operator-managed enrollment commands. Group and channel updates stay outside the private-chat inbox.

## Architecture and compatibility

- `src/database.ts` implements UTC connections, transactions, and advisory locks. The integration service holds no schema migrations. Its polling lock prevents a second consumer using the same database. The Telegram offset advances only after the update transaction completes.
- `src/identities.ts` implements pre-bound enrollment, HTTPS-polling sender checks, identity lookup, and revocation. It stores token digests and uses the separate shared HMAC key for identity and provider reference lookups.
- `src/incoming.ts` validates incoming updates, resolves replies, persists new and edited content, and appends real-time change records in the same transaction. Incomplete file writes remain unpublished.
- `src/outgoing.ts` claims queued work, writes part-by-part provider acknowledgements, and resumes known retryable failures with backoff. An expired claim or a request whose acceptance is unknown becomes `uncertain`. The service never automatically resends an uncertain part.
- `src/storage.ts` writes original bytes in authenticated frames. The protocol modules in `src/protocol/` are version-matched copies of MMC Doc's protocol implementation. Build and operate either app independently. Integration tests verify compatibility in both directions.
- Both publishers consume the same real-time outbox under a shared advisory lock. Events are private, carry a decimal cursor, and never carry message or attachment content. The bridge reads the active-recipient view rather than the web sessions table.

The complete schema, ERD, AAD bindings, formats, retention model, and update transactions are in [MMC Doc's shared contract](../mmc-doc/docs/messaging.md). The bridge needs `SELECT` on users' ID, kind and disabled status, participants, conversations, messages, revisions, attachments, the external identity/enrollment/reference/operation tables, and both outboxes plus the active recipient view. Grant only the needed `INSERT` and `UPDATE` on those application tables as described in the contract. The current remote database account cannot create or grant separate users. Supply a restricted account before production.

## Supported capabilities and reconciliation

The service delivers text, mapped replies, and original attachments sent as documents. It ingests direct messages, supported files, and edited text or captions. Original Telegram filenames are preserved when the Bot API supplies them. For Telegram photos the service receives the rendition offered by the provider, and preserves those received bytes. Provider text edits currently require a single existing text part and a single replacement part. Outbound deletions use the provider's deletion API and remain subject to its time and permission rules.

The bridge leaves pins, bookmarks, web reactions, and the unread cursor inside MMC Doc. It does not mirror inbound private-chat deletion or reaction notifications, replace a previously synchronized incoming attachment, or report recipient reads, typing, presence, or recipient delivery. The web label “Sent” records provider acceptance. Telegram and the trusted processes have plaintext access. [Telegram Bot API](https://core.telegram.org/bots/api)

If an operation remains `uncertain`, inspect the provider conversation and checkpoint mappings before taking action. Freeze the polling worker while reconciling. Preserve every confirmed part mapping. A provider-confirmed absence can be recorded as a known failure eligible for operator retry. If provider state is unobservable, leave the job uncertain. Nothing on the web side clears that status automatically.

## Tests

Run `npm test` for TypeScript compilation and the standalone tests. The cross-application suite requires a new, empty loopback MySQL database named `mmc_test_…`. Set `MMC_TEST_BRIDGE=1`, the fixture database connection variables, and `MMC_DOC_TEST_ROOT=F:/mmc/mmc-doc`. The fixture applies MMC Doc's migrations, creates synthetic records, and uses a mocked Telegram gateway and Pusher publisher. Run the standalone MMC Doc browser suite from its own checkout.

If `--check` fails, check both migrations, the active-recipient view, the DB grants, and the matching shared keys and storage settings. If polling cannot start, check the live switch, bot token, existing webhook, and other pollers. Transfer-limit and rate-limit conditions are recorded as sanitized outbox statuses rather than logged with sensitive provider details.
