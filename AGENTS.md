# AGENTS.md

## Project Overview

`omp-observability` (`@actu4l-human/omp-observability`) is an opt-in TypeScript extension for [Oh My Pi (OMP)](https://github.com/can1357/oh-my-pi) (`>=19.8.6`) that exports session telemetry as bearer-authenticated OTLP/HTTP JSON traces (`/v1/traces`) and metrics (`/v1/metrics`) to an operator-controlled gateway, while providing `/otel` request/context inspection, cost estimation, and local usage snapshots.

Capture starts **disabled by default** until the active OMP profile explicitly configures a private `observability/settings.json` and `observability/connection.json` without a `DISABLED` stop marker.

## Directory & Module Map

- `index.ts`: Single runtime extension entry point (`package.json` declares `omp.extensions: ["./index.ts"]`). Implements profile settings/connection validation, stop-marker checks, `/otel` slash commands (`doctor`, `explain`, `test`, `status`, `request`, `context`, `export`, `health`, `on`, `off`, `help`), OpenInference/GenAI span construction, OTLP metric aggregation, and bounded local usage history.
- `package.json`: Package manifest (`@actu4l-human/omp-observability`, `AGPL-3.0-or-later`), OMP host compatibility declaration (`>=19.8.6`), and unit test script.
- `settings.example.json`: Example schema-2 profile configuration (`identity`, `project`, `validationProject`, `caps`, `retentionDays`, `budgets`, `phoenixOrigin`).
- `scripts/download-omp.mjs`: Downloads and verifies standalone OMP binaries for CI and CLI testing (MIT-licensed helper; see `scripts/LICENSE-marketplace`).
- `scripts/sdk-pins.txt` & `scripts/typecheck.sh`: Strict TypeScript validation of `index.ts` against pinned `@oh-my-pi/pi-coding-agent` SDK tarballs in a temporary directory without mutating the repository tree.
- `scripts/stage-release.mjs`: Validates and stages authenticated `standalone-release` dispatches from `actu4l-automation[bot]`, permitting updates only to `package.json` and approved `index.ts` digests. Keep the same checks on full-file and `OMP1` deliveries. Test predecessor changes, invalid ranges, decoded sizes, mixed encodings and replays with `node --test test/stage-release.test.mjs`.
- `test/activation.test.mjs`, `test/extension.test.mjs`, `test/stage-release.test.mjs`: `node:test` unit suites covering settings parsing, opt-in/stop gates, telemetry export behavior, and standalone release staging.
- `test/cli.mjs`: Disposable-profile CLI smoke test driving a real standalone `omp` executable offline without model calls.
- `.github/workflows/`: `verify.yml` (Ubuntu/Windows OMP matrix tests, SDK typecheck, Gitleaks credential scan, verified standalone sync, GitHub release publication), `release-published.yml`, and `notify-marketplace.yml`.

## Tech Stack & Prerequisites

- **Host Runtime**: Oh My Pi `>=19.8.6` (loads `./index.ts` directly; zero runtime `node_modules` installation).
- **Development & Tests**: Node.js `>=24` (`"type": "module"`, built-in `node:test`).
- **Typecheck (POSIX/Linux)**: `bash`, `curl`, `npm`, and `tsc` via `scripts/typecheck.sh` using exact tarball pins in `scripts/sdk-pins.txt`.

## Verified Commands

Run from the repository root on Node.js 24+:

```sh
# Run unit tests (offline, no OMP binary required)
npm test

# Download a standalone OMP release binary for local CLI testing (optional GH_TOKEN)
node scripts/download-omp.mjs latest

# Run disposable-profile OMP CLI smoke test (requires standalone omp on PATH)
node test/cli.mjs

# Strictly typecheck index.ts against pinned OMP SDK tarballs in a temp directory (Bash/Linux)
bash scripts/typecheck.sh
```

## Conventions & Safety Notes

- **Single entry point & zero runtime dependencies**: Keep `./index.ts` as the sole entry in `omp.extensions` and keep `package.json` free of runtime `dependencies` so marketplace clones load directly inside OMP.
- **Standalone release invariants**: `scripts/stage-release.mjs` enforces strict invariants on `index.ts` (`// SPDX-License-Identifier: AGPL-3.0-or-later` header, opt-in `capture === "full"` and `connection.json` checks, no embedded HTTP(S) URLs, IPv4 literals, `.dpapi` references, `INSTALL_CONFIG`, `node:child_process`, or `node:dns`). Do not violate these guards when editing `index.ts`.
- **Privacy & credentials**: The extension performs no client-side secret masking when `full` capture is enabled. Never commit real `connection.json` files, 64-hex ingest tokens, gateway URLs, or exported usage files; CI runs Gitleaks with `--ignore-gitleaks-allow`.
- **Immutable tags**: Bump `package.json` to a new stable `X.Y.Z` version for releases; never move or overwrite an existing `vX.Y.Z` Git tag.
