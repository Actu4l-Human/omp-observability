import { strict as assert } from "node:assert";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import test from "node:test";
import { brotliCompressSync, gzipSync } from "node:zlib";
import { planRelease, verifySender } from "../scripts/stage-release.mjs";

const current = readFileSync(new URL("../index.ts", import.meta.url));
const hash = bytes => createHash("sha256").update(bytes).digest("hex");
const pkg = { name: "@actu4l-human/omp-observability", version: "3.9.1",
  license: "AGPL-3.0-or-later", omp: { extensions: ["./index.ts"] }, untouched: true };
const bump = { version: "3.10.0", sha256: hash(current) };
const update = bytes => ({ ...bump, replaces: hash(current), sha256: hash(bytes),
  sourceBr: brotliCompressSync(bytes).toString("base64") });

test("only the configured App on the default branch may deliver", () => {
  const sender = { type: "Bot", login: "actu4l-automation[bot]", id: 1234 };
  const event = { action: "standalone-release", sender };
  const env = { GITHUB_EVENT_NAME: "repository_dispatch", GITHUB_ACTOR_ID: "1234",
    GITHUB_ACTOR: sender.login, GITHUB_REPOSITORY: "Actu4l-Human/omp-observability",
    GITHUB_REF: "refs/heads/main", BOT_ID: "1234" };
  verifySender(event, env);
  for (const field of Object.keys(env)) assert.throws(() => verifySender(event, { ...env, [field]: "other" }));
  assert.throws(() => verifySender({ ...event, action: "other" }, env));
  for (const field of Object.keys(sender)) {
    assert.throws(() => verifySender({ ...event, sender: { ...sender, [field]: "other" } }, env));
  }
});

test("only version and approved source can change", () => {
  const planned = planRelease(bump, pkg, current);
  assert.deepEqual(planned.manifest, { ...pkg, version: "3.10.0" });
  assert.equal(planned.source, current);
  const next = Buffer.concat([current, Buffer.from("// example change\n")]);
  const change = update(next);
  assert.deepEqual(planRelease(change, pkg, current).source, next);
  assert.equal(planRelease(change, planned.manifest, next), undefined);
  assert.equal(planRelease({ ...bump, version: "3.8.9" }, pkg, current), undefined);
  assert.throws(() => planRelease({ ...change, version: pkg.version }, pkg, current));
  assert.throws(() => planRelease(change, pkg, Buffer.from("unexpected independent changes")));
});

test("old gzip, size limits and exactly one authenticated code format", () => {
  const minimal = Buffer.from('// SPDX-License-Identifier: AGPL-3.0-or-later\nconst version=pkg.version;\n' +
    'export default async function observability(){must(value.capture==="full");join(root,"connection.json")}\n');
  // Deterministic, poorly compressible padding exercises the 3.0.7 size range.
  const padding = Buffer.concat(Array.from({length: 1430}, (_, n) =>
    createHash("sha256").update(String(n)).digest())).toString("base64");
  const larger = Buffer.concat([minimal, Buffer.from("// " + padding + "\n")]);
  const expanded = update(larger);
  assert.ok(expanded.sourceBr.length > 60000 && expanded.sourceBr.length <= 63000);
  assert.deepEqual(planRelease(expanded, pkg, current).source, larger);
  const br = update(minimal);
  const { sourceBr, ...meta } = br;
  const legacy = { ...meta, source: gzipSync(minimal).toString("base64") };
  for (const payload of [legacy, br]) {
    assert.deepEqual(planRelease(payload, pkg, current).source, minimal);
    assert.throws(() => planRelease({ ...payload, sha256: hash(current) }, pkg, current));
    assert.throws(() => planRelease({ ...payload, replaces: hash(minimal) }, pkg, current));
  }
  for (const invalid of [
    { ...legacy, sourceBr }, { ...meta, sourceBr: legacy.source }, { ...meta, source: sourceBr },
    { ...meta, sourceBr: "A".repeat(63004) }, { ...meta, sourceBr: "%%%=" },
    { ...meta, sourceBr: Buffer.concat([Buffer.from(sourceBr, "base64"), Buffer.from("extra")]).toString("base64") },
    { ...meta, sourceBr: sourceBr.slice(0, -4) }, { ...meta, sourceBr: null }, { ...meta, source: null },
    { ...meta, encoding: "br", sourceBr }
  ]) assert.throws(() => planRelease(invalid, pkg, current));
});

test("reject invalid versions, extra fields, unapproved or oversized data and unsafe defaults", () => {
  for (const version of ["v3.10.0", "03.10.0", "3.10.0-rc", "3.10.0+meta", "3.10.0\n", 3, null]) {
    assert.throws(() => planRelease({ ...bump, version }, pkg, current));
  }
  for (const fields of [{ settings: {} }, { path: "elsewhere" }, { sha256: "0".repeat(64) },
    { source: "abcd" }, { replaces: hash(current), source: "A".repeat(60004) },
    { replaces: hash(current), source: "abcd" }]) {
    assert.throws(() => planRelease({ ...bump, ...fields }, pkg, current));
  }
  for (const unsafe of ["INSTALL_CONFIG", "https://example.invalid", "192.0.2.1", "node:child_process"]) {
    assert.throws(() => planRelease(update(Buffer.from(current + unsafe)), pkg, current));
  }
  assert.throws(() => planRelease(update(Buffer.alloc(300000)), pkg, current));
  assert.throws(() => planRelease(update(Buffer.from("export default function enable(){}")), pkg, current));
});
