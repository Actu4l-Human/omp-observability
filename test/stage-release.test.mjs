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

// Construct the wire records independently of the publisher. Offsets address
// bytes in the verified previous file, never files or commands on this host.
function edit(start, end, insert = Buffer.alloc(0)) {
  const data = Buffer.from(insert), header = Buffer.alloc(12);
  header.writeUInt32BE(start);
  header.writeUInt32BE(end, 4);
  header.writeUInt32BE(data.length, 8);
  return Buffer.concat([header, data]);
}
const delta = (next, ...changes) => ({ ...bump, replaces: hash(current), sha256: hash(next),
  deltaBr: brotliCompressSync(Buffer.concat([Buffer.from("OMP1"), ...changes])).toString("base64") });

test("bounded ordered edits restore approved bytes and preserve old-version and replay gates", () => {
  const line = current.indexOf(10) + 1;
  const note = "// café π\n";
  const added = Buffer.from("// end\n");
  const next = Buffer.concat([current.subarray(0, line), Buffer.from(note), current.subarray(line), added]);
  const payload = delta(next, edit(line, line, note), edit(current.length, current.length, added));
  const plan = planRelease(payload, pkg, current);
  assert.deepEqual(plan.source, next);
  assert.deepEqual(plan.manifest, { ...pkg, version: bump.version });
  assert.equal(planRelease(payload, plan.manifest, next), undefined);
  assert.equal(planRelease({ ...payload, version: "2.9.0" }, pkg, current), undefined);
  const cut = current.indexOf(10, line) + 1;
  const replaced = Buffer.concat([current.subarray(0,line), Buffer.from(note), current.subarray(cut)]);
  const deleted = Buffer.concat([current.subarray(0,line), current.subarray(cut)]);
  assert.deepEqual(planRelease(delta(replaced, edit(line,cut,note)), pkg, current).source, replaced);
  assert.deepEqual(planRelease(delta(deleted, edit(line,cut)), pkg, current).source, deleted);
  for (const extra of [
    {sourceBr:payload.deltaBr}, {source:payload.deltaBr}, {sha256:hash(current)}, {replaces:hash(next)},
    {version:pkg.version}, {deltaBr:null}, {deltaBr:"A".repeat(63004)}, {deltaBr:payload.deltaBr.slice(0,-4)},
    {deltaBr:Buffer.concat([Buffer.from(payload.deltaBr,"base64"),Buffer.from("x")]).toString("base64")},
    {deltaBr:payload.deltaBr+"\n"}, {path:"other.ts"}
  ]) assert.throws(() => planRelease({...payload,...extra}, pkg, current));
  assert.throws(() => planRelease(payload, pkg, Buffer.from("changed")));
});

test("reject malformed records, amplification, unsafe insertions and a corrupt intermediate buffer", () => {
  const at = current.indexOf(10) + 1, end = current.length;
  const extra = Buffer.from("// added\n");
  const next = Buffer.concat([current,extra]);
  for (const record of [
    Buffer.alloc(0), Buffer.from([0]), edit(at+1,at), edit(end+1,end+1,extra),
    edit(end,end+1,extra), edit(end,end,extra).subarray(0,13),
    Buffer.concat([edit(at,at), edit(end,end,extra)]),
    Buffer.concat([edit(end,end,extra),edit(at,at,"x")]),
    Buffer.concat([edit(at,at+4,"x"),edit(at+1,at+3,"y")]),
    Buffer.concat([edit(end,end,extra),Buffer.alloc(1)]),
    Buffer.concat([edit(end,end,"// "),edit(end,end,"added\n")]),
    edit(end,end,Buffer.alloc(256*1024))
  ]) assert.throws(() => planRelease(delta(next,record),pkg,current));
  const repeats = Array.from({length:4097}, (_,i) => edit(i*2,i*2+1,current.subarray(i*2,i*2+1)));
  assert.throws(() => planRelease(delta(current,...repeats),pkg,current));
  const wrong = brotliCompressSync(Buffer.concat([Buffer.from("OMP2"),edit(end,end,extra)])).toString("base64");
  assert.throws(() => planRelease({...delta(next),deltaBr:wrong},pkg,current));
  for (const value of ["INSTALL_CONFIG","https://example.invalid","192.0.2.1","node:dns",
    Buffer.from([0xff]),Buffer.from([0]),Buffer.alloc(256*1024-current.length+1,32)]) {
    const bytes = Buffer.from(value);
    assert.throws(() => planRelease(delta(Buffer.concat([current,bytes]),edit(end,end,bytes)),pkg,current));
  }
  const split = current.indexOf("connection.json");
  assert.ok(split>0);
  const changed = Buffer.concat([current.subarray(0,split),current.subarray(split+1)]);
  assert.throws(() => planRelease(delta(changed,edit(split,split+1)),pkg,current));
});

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
  const change = delta(next, edit(current.length, current.length, "// example change\n"));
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

test("3.0.19 needs both reviewed digests and rejects any sender-supplied host data", () => {
  const old = { ...pkg, version: "3.0.18", omp: { ...pkg.omp,
    compatibility: { host: ">=19.8.6", tested: ["19.8.6"] } } };
  const version = "3.0.19";
  const unexpected = Buffer.concat([current, Buffer.from("\n// unreviewed\n")]);
  const payload = { ...update(unexpected), version };
  assert.throws(() => planRelease(payload, old, current));
  assert.throws(() => planRelease({ ...bump, version }, old, current));
  assert.throws(() => planRelease({ ...payload, host: ">=19.5.0" }, old, current));
  assert.throws(() => planRelease(payload, { ...old, omp: pkg.omp }, current));
  assert.equal(old.omp.compatibility.host, ">=19.8.6");
});
