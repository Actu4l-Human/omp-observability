import { strict as assert } from "node:assert";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import test from "node:test";
import { gzipSync } from "node:zlib";
import { planRelease, verifySender } from "../scripts/stage-release.mjs";

const current = readFileSync(new URL("../index.ts", import.meta.url));
const hash = bytes => createHash("sha256").update(bytes).digest("hex");
const pkg = { name: "@actu4l-human/omp-observability", version: "3.9.1",
  license: "AGPL-3.0-or-later", omp: { extensions: ["./index.ts"] }, untouched: true };
const bump = { version: "3.10.0", sha256: hash(current) };
const update = bytes => ({ ...bump, replaces: hash(current), sha256: hash(bytes),
  source: gzipSync(bytes).toString("base64") });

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
