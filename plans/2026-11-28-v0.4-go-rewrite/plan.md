# Bazaar Compute 0.4 — Go + MoeLua Rewrite Plan (Strict 0.3 BCN Behavioral Parity)

> Created: 2026-11-28  
> Repository: `yuchanns/bazaar-compute-node` (branch `0.4`, branched off `origin/0.3` `v0.3.0rc35`)  
> Target merge: `0.4` -> `0.3` once all Go 0.4 modules pass full 0.3 behavioral parity tests, live cutover verification, and legacy Python removal.

---

## 1. Core Principles

1. **Strict 0.3 BCN Behavioral Parity (`4 × 10 = 40`)**:
   - Implementation follows clean Go 1.27 and Lua 5.5 (`moelua`) idioms, but **every observable runtime behavior evolved since 0.1 MUST remain faithful to 0.3 BCN** (`contrib/agent`, `contrib/messages`, `contrib/collaboration`, `contrib/reminder`, `contrib/channel`, `contrib/harness`, `contrib/timer-wheel`).
   - All 0.3 Python reference code (`app/`, `alias/`, `core/`, `contrib/`, `scripts/`, `tests/`, `pyproject.toml`, `pyrightconfig.json`, `uv.lock`, `.python-version`) is moved cleanly into `legacy/` in Commit 1 so the repository root stays pure Go 0.4 while both implementation and `@codex review` cross-check every state transition directly against `legacy/`.
   - The `legacy/` directory is deleted in the final cleanup PR after all parity tests and live cutover verification pass.
2. **Thick Go Core + Capability-Sandboxed Lua 5.5 Plugins**:
   - Single static Go binary (`cmd/bcn` including embedded `bcc`), standalone migration binary (`cmd/bcn-migrate`), and future independent server binary (`cmd/bcs`) sharing `internal/plugin`, `internal/storage`, `internal/timerwheel`, and `internal/upgrade` in the same Go module (`github.com/yuchanns/bazaar-compute-node`).
   - Zero plugin-to-plugin dependencies; plugins communicate solely with the Go host via `require("bazaar.*")` inside per-instance `moelua` sandboxes (`LibSafe|LibPackageSafe`, `WithNoEnv`, `32 MiB` Arena limit).
   - **Permission-gated environment credentials (`permissions.env`)**: Plugins support both direct `writeOnly` config values (`token`, `appSecret`, `apiKey`) and user-configured `*_env` references (`tokenEnv`, `appSecretEnv`, `apiKeyEnv`). Host-side env resolution runs **only** when the user explicitly approves `permissions.env: true` (visible in the install/upgrade permission card and covered by `approvalHash`), reads **only** the exact env var name configured by the user for a manifest-declared `writeOnly` field, and injects it through `bazaar.secrets` + `Redactor` (plugins never receive general `os.getenv` access).
   - Official standalone plugins live under `open-bazaar/plugin-*` (discovered via GitHub topic `bazaar-compute-plugin`). While pre-release `0.4.0-rc.1` has no external users, maintain `0.4.0-rc.1` rather than bumping rc numbers.
3. **No 0.3 BCS Compatibility**:
   - 0.4 BCN does not implement compatibility shims for 0.3 BCS (`bazaar-contrib-starlink-conversation` / 0.3 server RPC contracts).

---

## 2. Reference 0.3 Source & Test Matrix

| 0.4 Package | Authoritative 0.3 Source | Authoritative 0.3 Test Suite |
|---|---|---|
| `internal/timerwheel` | `contrib/timer-wheel/` | `contrib/timer-wheel/tests/test_wheel.py`, `tests/core/test_timerwheel.py` |
| `internal/node/conversation` + `internal/node/bcc` | `contrib/messages/`, `contrib/collaboration/` | `tests/contrib/test_sqlite_inbox.py`, `test_review.py`, `test_message_references.py`, `test_sqlite_search.py`, `tests/core/test_delivery.py`, `test_inbox.py`, `tests/app/test_bcc_process.py`, `test_attachments.py` |
| `internal/node/reminder` | `contrib/reminder/` | `tests/core/test_reminder.py`, `test_reminder_scheduler.py` |
| `internal/node/harness` + `internal/node/orchestrator` + `internal/node/templates` | `contrib/agent/`, `contrib/harness/` | `tests/contrib/test_orchestration.py`, `tests/app/test_agent_lifecycle.py`, `test_registry.py`, `tests/core/test_actor.py`, `test_approval.py`, `test_error_feedback.py`, `test_instruction.py`, `test_children.py` |
| `open-bazaar/plugin-channel-telegram` | `open-bazaar/contrib-telegram` | `tests/contrib/test_telegram_channel.py`, `test_telegram_approval.py` |
| `open-bazaar/plugin-channel-lark` | `open-bazaar/contrib-lark` | `tests/contrib/test_lark.py` |
| `open-bazaar/plugin-harness-{antigravity,claudecode,codex}` | `open-bazaar/contrib-{antigravity,claudecode,codex}` | `tests/contrib/test_claude.py`, `test_codex.py`, `test_codex_approval.py` + `contrib-antigravity/tests/` |

---

## 3. Serial Delivery Roadmap (Branch `0.4`)

Every PR targets branch `0.4` (or stacks on the prior unmerged PR), must have 100% GPG-signed commits, 3-OS Go 1.27 CI green (`ubuntu-latest`, `macos-latest`, `windows-latest`), and iterative `@codex review` cross-checked against 0.3 source until 0 findings.

### PR 1 — `feat/0.4-01-foundation-ci`: Legacy Isolation, Plan, Go CI/Release, & Proven Go Foundation
- Commit 1: `git mv` all 0.3 Python source, tests, scripts, and packaging files into `legacy/` and remove outdated 0.3 `AGENTS.md` so the repository root stays purely Go 0.4.
- Commit 2: Add this plan under `plans/2026-11-28-v0.4-go-rewrite/plan.md`, replace `.github/workflows/pull-request.yml` (pure Go 1.27 3-OS vet + `-race` tests on branch `0.4` & PRs, zero Python CI) and `.github/workflows/release.yml` (Go 1.27 6-target binary release on `v0.4.*` tags), and migrate proven Go foundation packages under module `github.com/yuchanns/bazaar-compute-node`:
  - `go.mod` / `go.sum` (`moelua v0.1.3`), `sdk/plugin-types/`.
  - `internal/plugin/` (`moelua` runtime, `luatask`, `host/*`, package verifier & store) with:
    - `Permissions.Env` (`permissions.env: true`) across manifest validation, `ApprovalHash`, `AddedPermissions`, and `ExtractWriteOnlySecrets`.
    - Unix recursive descendant tree kill (kills `setpgid`/`setsid` descendants alongside `-pgid`).
    - Windows `hasDetachedChildren` scoped to grandchildren (`depth >= 2`) so direct worker children (`agy acp --worker`) never trigger false positives.
  - `internal/timerwheel/`, `internal/storage/` (Day-1 schema with `messages.notifies_runtime`, `messages.provider_msg_ids_json`, `conversations.following DEFAULT 0`, `reminders` full 0.3 columns, and `runtime_attempts`), `internal/service/` (`io.github.yuchanns.bazaar-compute` + legacy plist migration + `LoadEnvFile`), `internal/upgrade/` (`yuchanns/bazaar-compute-node`), and `internal/node/{config,bootstrap,ipc,channel,bridge}/`.

### PR 2 — `feat/0.4-02-conversation-bcc`: Conversation, Review, Search, & `bcc` Parity Rewrite
Written directly against `contrib/messages/` + `contrib/collaboration/` + 0.3 tests:
- Persist `messages.notifies_runtime` (`inbound && approved && !silent && (dm || following || mentions_agent)`) and filter all unread counts, `bcc message check`, startup wakeups, and send freshness guards strictly on `is_outbound = 0 AND notifies_runtime = 1`.
- Group/thread conversations default `following = false` unless first message is DM or `mentions_agent`; subsequent `@mention` immediately flips `following = true`. `UnfollowThread` applies only to group/thread conversations and returns `changed`.
- Denied/rejected conversations re-enter `pending` when receiving a new inbound message.
- `ReadHistory` (`bcc message read`) **never** advances `delivered_seq` (only updates process-local freshness snapshot).
- Two-phase locked freshness guard on `SendMessage` (`UNREVIEWED_CONTEXT` + saved draft + `--send-draft`); persist newly opened `dm:@handle` conversations only **after** outbound delivery succeeds; support both `human` and `agent` known senders (`dm:@other_bot`).
- Resolve inbound `reply_to_id` / `edit_of_id` provider IDs to host UUIDs, store all multi-chunk outbound provider IDs (`provider_msg_ids_json`), suppress silent outbound echoes, and render `Referenced messages: N` in check/read/freshness windows.
- SQL-level `bcc message search` with `--after`, `--before`, `--offset`, `--limit` (default 20, max 50), `SEARCH_FILTER_REQUIRED` in `dangerous_individual` mode, and snippet previews.

### PR 3 — `feat/0.4-03-reminder`: Reminder Engine & CLI Parity Rewrite
Written directly against `contrib/reminder/` + `tests/core/test_reminder*.py`:
- Scope reminders by `owner_thread_id` (`conversation_id`) and resolve visibility dynamically by current agent mode (`session` = 1 thread; `dangerous_individual` = all approved agent threads) so mode switching never hides active reminders.
- `Snooze` computes `fire_at + by` for `scheduled` reminders and `now + by` for one-time `fired` reminders.
- `bcc reminder update` supports `--fire-at`, `--in`, `--cadence` (with `--repeat` alias), `--title`, enforces future `--fire-at` and positive `--delay-seconds`, and rejects blank titles.
- `bcc reminder list` supports `--status` and renders `next=`/`fired_at=`/`canceled_at=`, `anchor=<uuid>`, and repeat cadence.
- Recurring reminders advance from `scheduled_for_ms` (drift-free) and advance nonexistent DST spring-forward wall-clock times to the first valid instant on the same day.

### PR 4 — `feat/0.4-04-orchestrator-harness`: Orchestrator, Harness Adapter, & Templates Parity Rewrite
Written directly against `contrib/agent/` + `contrib/harness/` + 0.3 tests:
- Single/all-harnesses-banned fallback selects `min(banned_until_ms)` and reports error feedback to the channel on total establishment failure (zero 1-hour silent lockouts).
- Remove hot-path `inspectSlot` (12s timeout) before `OpenSession`; retry `OpenSession` with jittered backoff; do not ban harness or post error text on provider-initiated `interrupted` cancellation.
- True `pending` wakeup queue + 3s debounce + `Adapter.SteerTurn(...) (bool, error)` returning Lua's boolean acceptance: accepted steers clear `pending` and merge newly joined conversations/humans into active turn tracking (plus pending upgrade notice); rejected steers stay coalesced for the next turn (zero cross-conversation / wrong-human approval routing).
- Turn-scoped approval cancellation (`CancelInteraction` on turn end, failure, session close, or agent stop); default 600s approval timeout; strict `allowed_scopes` validation & channel/agent binding; pass anchor `providerMsgID` for reminder-triggered approvals.
- Wire full `ReconcileSession` / `ResumeSessionID` (capturing `providerSessionId`/`providerThreadId` from `session_started`) and `runtime_attempts` idempotency.
- `idle_timeout` defaults to `0` (never reap); `HasBackgroundJob` fails safe (`true`) on error; `session_expired` respects `HasBackgroundJob` and marks sibling bindings; drain active turns before disconnecting replaced channels; drain `CloseSession` events before cancelling dispatcher.
- Restore full 0.3 `developer_instructions.tmpl` (bot identities, RFC 5424 headers, heredoc rules, draft recovery, reminder anchoring, conversation etiquette, `MEMORY.md` compaction safety, `[inbox notice]` handling), inject `BCN_AGENT_MODE`, and redact `sessionToken` across all harness event text/errors.

### PR 5 — `feat/0.4-05-cli-migrate`: `cmd/bcn` CLI & Minimal `cmd/bcn-migrate`
- Wire `cmd/bcn` (0.3 CLI parity + Lipgloss v2 UI + `permissions.env` card + `bcn run --env-file` + `bcn agent add` default `--idle-timeout 0`).
- Wire minimal `cmd/bcn-migrate` (zero channel-specific address translation: auto-detect `sqlite.config.name`, preserve `provider_thread_id` and `*_env`, migrate `[[bridges]]`, auto-map installed plugins + strict-schema pruning, default `idle_timeout = 0`, advance trailing-outbound cursors, APFS CoW `unix.Clonefile`).
- Enable `go build ./cmd/bcn ./cmd/bcn-migrate` in `.github/workflows/pull-request.yml`.

### Milestone 6 — Official Lua Plugin Parity Alignment (`open-bazaar/plugin-*`, `0.4.0-rc.1`)
- `plugin-channel-telegram`: 0.3 `telegram:<botId>:<chatId>:<topicId>` + `botId` validation + `@username` bot DM delivery, Bot API 10.1 `sendRichMessage` (32 KiB Markdown), lazy attachment download, parent group auto-creation, `@<numeric_id>(Name)` sender header, fail-closed callback actor check, `tokenEnv` + `permissions.env: true`.
- `plugin-channel-lark`: 0.3 `lark:bot:<botOpenId>:chat:<chatOrOpenId>:thread:<threadId>` + `botId` validation + filter synthetic `group:` IDs, preserve bare `@Bot` pings, reply-to-bot mention detection, lazy attachment download, parent group auto-creation, `@ou_xxx(Name)` sender header, `appSecretEnv` + `permissions.env: true`.
- `plugin-bridge-starlink`: `server` (`/starlink/v1` auto-append) + `serverUrl`, `tokenEnv` + `permissions.env: true`, terminate on HTTP 401, retry `announce` on transport errors, fix `KV_AFTER_SEQ` premature commit / empty-200 spin / report failure backoff.
- `plugin-harness-antigravity`: remove `hasDetachedChildren` from `_runSettleLoop` (fixes Windows & Unix daemon deadlocks), restore error classification & `INVALID_THINKING_SIGNATURE` `broken = true` session rebuild, allow post-turn permission requests, respect custom `HOME`/`USERPROFILE`.
- `plugin-harness-codex`: active-turn `thread/read` reconciliation, forward `workspace` (`cwds`) in `inspect`, classify stdout read errors as `connection_lost`, preserve bucket order/labels.
- `plugin-harness-claudecode`: `steerTurn` boolean contract aligned with `Adapter.SteerTurn`, classify stdout read errors as `connection_lost`, support `CLAUDE_CONFIG_DIR`.

### PR 7 — Live Cutover Verification, Python Removal, & Merge `0.4` -> `0.3`
- Migrate live local `~/.bcn` -> `~/.bcn-04` using `bcn-migrate` (config + DB only, zero workspace copy) and verify all 131 conversations (37 approved / 93 rejected / 1 pending), 107k+ messages, reminders, and live multi-agent operation.
- Remove `legacy/` (and obsolete `.github/actions/`), update restrained bilingual `README.md`, and merge `0.4` -> `0.3`.
