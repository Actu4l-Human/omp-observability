# OMP Observability

Export Oh My Pi sessions as OTLP/HTTP JSON traces and metrics to a gateway you control. Inspect the current request, token counts, cost estimates, cache decisions, tool activity and delivery from `/otel`. Starting with 3.0.19, use OMP 19.9.0 or newer and Git. Upgrade OMP first. If you still use OMP 19.8, stay on the previous extension and check the host version before upgrading.

**Off by default.** Until the active profile has a valid connection and settings, the plugin registers a local help command and no capture handlers. Installing it requires no account or npm setup.

## Install

```sh
omp plugin marketplace add Actu4l-Human/omp-marketplace
omp plugin install observability@actu4l-human
```

Add the marketplace only once per profile. Restart OMP and run `/otel doctor`. Expect **Observability disabled** on first use. Older hosts show an upgrade notice.

Already use a manual or managed telemetry extension? Close OMP and back up the profile, including its stop markers. Disable and remove the other extension with its own manager before loading this one. Never run two owners of `/otel`. This plugin has independent credentials and stop controls. If central controls, credential storage or network pinning are mandatory, keep the managed installation until equivalent controls are in place. OMP's native exporters are independent and can duplicate data.

## Decide whether to enable capture

Enabling `full` exports system and user prompts, assistant output, tool arguments and results, paths, errors, session IDs, user and device labels, provider identifiers and usage in all workspaces for this profile, including headless use. Files read by tools can contain credentials. The extension does **no client-side secret masking**. Field limits do not protect private content. Only opt in if your gateway, destinations, retention, backups and access policies can handle this data. Verify authentication and redaction on all receiving paths with synthetic data first. Leave it disabled for sensitive profiles.

The extension runs with your OMP account's permissions. It reads profile configuration and session events, writes usage history and optional stop and export files, and sends HTTPS requests to your configured gateway. Optional shared control uses a local or mounted directory. There is no hosted telemetry service or bundled server.

**Upgrading to 3.0.7** changes two defaults inside a profile that already opted in to `full`. Missing flags enable both options. Before starting OMP, use `"spotlightContent": false` or `"advisorUsage": false` in the new version's private `settings.json` to exclude the corresponding feature. Earlier versions do not recognize `advisorUsage`. Installing the extension alone still leaves capture disabled.

- Spotlight comparisons may contain original text and withheld candidates the model never saw. The observer follows decisions made by OMP.
- Advisor usage comes from newly appended assistant records in the owning session's separate advisor journals. It includes usage, timing, model and correlation metadata. The usage reader excludes prompts, replies, tool bodies and credential fields. It requires a persisted session and skips existing history on activation. The extension does not turn on the advisor.

## Configure one profile

1. Close OMP. In the active **agent directory** (normally `~/.omp/agent` or `%USERPROFILE%\.omp\agent`), create a private `observability` directory. Use its native filesystem. On Linux and macOS use owner-only mode `0700` for the directory and `0600` for files. On Windows restrict the ACL to your account and trusted administrators. Avoid symlinks, shared directories, repositories and synchronized folders.
2. Copy [settings.example.json](settings.example.json) there as `settings.json`. Customize the user and device aliases, project names, field limits, local retention days, cost thresholds and HTTPS Phoenix origin. The `~/otel-admin/omp-validation` subtree selects the validation project. All other paths use the main project. Budgets are informational. A Phoenix project mapping is optional.
3. Create an empty file named `DISABLED` there to keep capture stopped during setup. With a private editor, save `connection.json` in the same directory. This file contains the bearer token in plaintext. Never paste the token into a chat, a command, an issue or source control. The example deliberately cannot connect.

```json
{
  "capture": "full",
  "instance": "workstation-1",
  "endpoint": "https://collector.example.invalid",
  "token": "REPLACE_PRIVATELY"
}
```

4. Use a lowercase HTTPS origin without a path, trailing slash, query or embedded credentials. A non-default port is allowed. Use a dedicated 64-character lowercase hexadecimal ingest token. The gateway must accept bearer-authenticated OTLP/HTTP JSON at `/v1/traces` and `/v1/metrics` and respond with HTTP 200 and JSON. Redirects are rejected. Keep TLS verification enabled.
5. Restart and check `/otel doctor` for the persistent stop. To opt in, close OMP, remove **only your intentional setup stop**, restart in an isolated workspace and run `/otel explain`, `/otel test` and `/otel status`. The probe sends a synthetic trace and gauge without calling a model. Starting in 3.0.7, check `omp.transport.check` in `validationProject` and match the exact ID in both destinations. Acceptance alone cannot prove storage.
6. Close and restart OMP after any settings, credential or endpoint change. Invalid files, changed settings, unavailable control directories and stop markers block capture. If setup fails, inspect file locations, permissions, host version, gateway TLS and token format privately.

For optional shared control add `controlDir` as an absolute trusted directory in `connection.json`. Administrators control `DISABLED` and optional `settings.json` there. Shared settings must match the local file byte for byte. Do not share `connection.json`. Use `/otel test end-to-end` and `/otel health` only with a compatible independent broker, its request/report directories and health publisher.

## Operate and remove

In 3.0.7, a linked agent shares the owning `session.id` while `gen_ai.conversation.id` identifies its own OMP journal. Filter on `omp.operation` for stable operation keys. Agent, model and tool names include reported qualifiers. Real ranking attempts use RERANKER. A zero-call control uses CHAIN. An advisor review that starts after the final answer can appear as an independent LLM trace in the session. Compare `omp.auxiliary.*` by purpose with foreground usage separately to avoid double counting.

| Command | Effect |
| --- | --- |
| `/otel status` | Check delivery counts, recent acknowledgements and the latest export issues. |
| `/otel off` | Pause this session. In-flight requests may finish. |
| `/otel off persistent` | Write a local `DISABLED` marker. Confirm success and close other sessions. |
| `/otel on` | Resume a paused session if all controls permit it. Cannot override a persistent stop. |
| `/otel request` and `/otel context` | Inspect recent request and context measurements. |
| `/otel export` | Write a local usage snapshot. Protect exported files separately. |
| `/otel help` | List all commands. |

Usage history in the profile is bounded by retention and size. Local stops and uninstall do not delete remote data, usage files, credentials or exports. To remove the plugin, stop capture, close active sessions and run `omp plugin uninstall observability@actu4l-human`. Retire credentials and private files separately. Restore any previous client only after checking settings and stop state.

## Check delivery

From 3.0.14, the exporter sends up to two regular metric batches at once. A separate heartbeat reports the queue while those slots are busy. A burst of points can share a request. Spotlight result and comparison counters share the same request and timestamps when comparison capture is enabled.

If OMP reports `metrics unconfirmed`, run `/otel status` in that session. Check the latest metrics issue, UTC time, attempt count and affected points. A later acknowledgement (`laterAck=yes`) applies to a subsequent request. The earlier points remain uncertain. A heartbeat issue applies only to the exporter's own health report. Repeated warnings for the same signal and cause are limited to once every five minutes. The counters keep increasing for each affected request.

- A refused connection or temporary resolver failure can be retried before sending. A reset, timeout, failed response stream or invalid acknowledgement can happen after acceptance. The exporter leaves those deliveries unconfirmed to avoid duplicate counts.
- For a rejection, check the HTTP code, authorized route and payload limit. For a TLS or redirect error, check the configured HTTPS origin and its certificate. Keep verification enabled.
- A successful `/otel test` checks gateway acknowledgement. Check the destination separately for stored data. Keep credentials, URLs and raw exception text out of issue reports.

A raw read covering disjoint ranges can lose its original rows inside the host before the extension runs. The plugin uses only the evidence OMP retained. It never reopens the source to recreate missing rows. An extension upgrade alone cannot restore those rows.

## Updates

```sh
omp plugin marketplace update actu4l-human
omp plugin upgrade --dry-run
omp plugin upgrade observability@actu4l-human
```

Restart OMP after upgrading. Catalog refresh and plugin installation are separate operations.

## Development and releases

Use Node 24 or newer for `npm test`. Run `node test/cli.mjs` with standalone OMP on PATH. It uses a disposable profile and a local fixture without model calls. On Linux, `bash scripts/typecheck.sh` checks the pinned SDK in a temporary directory.

Change the stable `package.json` version when releasing. Pushes to `main` run tests on Windows and Linux against the minimum and latest stable OMP, strict type checking and a secret scan. A successful new version publishes a GitHub release at that commit. Existing tags are never moved.

Review code, permissions and dependencies before publishing. Publishing a stable GitHub release [notifies the marketplace](.github/workflows/notify-marketplace.yml) immediately. Its [updater](https://github.com/Actu4l-Human/omp-marketplace/actions/workflows/check-updates.yml) discovers the release and opens a PR with the version, tag and commit SHA. A daily check at 06:17 UTC catches missed notifications. Eligible plugin updates [merge automatically](https://github.com/Actu4l-Human/omp-marketplace/blob/main/docs/publishing.md#automatic-merges) once all six marketplace checks pass and the release is verified again. Installed copies still require a local upgrade.

The automated publisher calls the notification workflow directly after creating the release. Manual releases [forward the tag](.github/workflows/release-published.yml) to `main`. The notification job checks the stable release before minting a short-lived token scoped to the marketplace. Keep the shared App key in the main-only `automation` environment. See [setup and recovery](https://github.com/Actu4l-Human/omp-marketplace/blob/main/docs/publishing.md#release-notifications). To retry a delivery, run `gh workflow run notify-marketplace.yml --ref main -f tag=v2.1.1` with the published tag.

### Verified upstream releases

An authenticated `standalone-release` delivery can advance this package to a newer stable version. The normal delivery carries the version and the approved SHA-256 of `index.ts`. A code update also identifies the exact file it replaces and uses one of three encodings.

- `deltaBr` carries Brotli-compressed `OMP1` edits against the verified local `index.ts`. Up to 4,096 ordered byte ranges can be replaced with literal bytes. Edits cannot select another file or run a command.
- `sourceBr` carries the full entry point in Brotli. The legacy `source` format uses gzip.

Brotli deliveries allow up to 63,000 base64 characters and gzip up to 60,000. Decoded edits and the final file each have a 256 KiB limit. The receiver verifies the SHA-256 of the complete result before staging it and checks the same source and opt-in rules for every encoding. A changed base, ambiguous encoding, trailing data or digest mismatch stops the update. This workflow never fetches upstream repositories, installations or settings.

[Verify and release](.github/workflows/verify.yml) accepts deliveries from the configured App on `main`. It tests the proposed files on Windows and Linux with both supported OMP targets, runs type checking and scans for credentials. A separate job reconstructs the files from the same delivery without executing the extension. It commits only `package.json` and, when changed, `index.ts`. A normal push verifies that commit again before publishing and notifying the marketplace. Repeated or older versions leave the branch unchanged.

If a check fails, inspect the failed step before asking the publisher to replay the release. A changed base requires a fresh delivery. For a missed publication after the commit landed, rerun **Verify and release** on `main`. Never move a published tag. The `automation` environment must allow only `main`. Install the App on this repository and keep its client ID and numeric bot ID in repository variables. The short-lived write token for the commit is scoped to this repository.

## License

AGPL-3.0-or-later. See [LICENSE](LICENSE). The OMP download helper is adapted from the marketplace under its [MIT license](scripts/LICENSE-marketplace).
