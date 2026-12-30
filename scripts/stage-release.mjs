// Accept a release version and, only for code updates, one approved TypeScript file.
import { createHash } from "node:crypto";
import { appendFileSync, lstatSync, readFileSync, writeFileSync } from "node:fs";
import { pathToFileURL } from "node:url";
import { brotliDecompressSync, gunzipSync } from "node:zlib";

const digest = bytes => createHash("sha256").update(bytes).digest("hex");
const stable = /^(0|[1-9]\d{0,8})\.(0|[1-9]\d{0,8})\.(0|[1-9]\d{0,8})$/;
const sha = /^[a-f0-9]{64}$/;

function requireValid(ok) {
  if (!ok) throw new Error("Invalid or inconsistent standalone release");
}

// OMP1 contains ordered, non-overlapping replacements in one verified
// index.ts. Each record is [start, end, inserted length] as big-endian u32
// followed by the literal bytes. No path, executable patch or nested codec.
const fileLimit = 256 * 1024;
function restore(current, edits) {
  requireValid(current.length > 0 && current.length <= fileLimit &&
    edits.length > 4 && edits.subarray(0, 4).equals(Buffer.from("OMP1")));
  const chunks = [];
  let pos = 4, cursor = 0, size = 0, records = 0;
  while (pos < edits.length) {
    requireValid(++records <= 4096 && pos + 12 <= edits.length);
    const start = edits.readUInt32BE(pos);
    const end = edits.readUInt32BE(pos + 4);
    const length = edits.readUInt32BE(pos + 8);
    pos += 12;
    requireValid((records === 1 || start > cursor) && start <= end && end <= current.length &&
      (start !== end || length > 0) && pos + length <= edits.length);
    size += start - cursor + length;
    requireValid(size <= fileLimit);
    chunks.push(current.subarray(cursor, start), edits.subarray(pos, pos + length));
    cursor = end;
    pos += length;
  }
  requireValid(size + current.length - cursor <= fileLimit);
  chunks.push(current.subarray(cursor));
  return Buffer.concat(chunks);
}

export function verifySender(event, env) {
  requireValid(env.GITHUB_EVENT_NAME === "repository_dispatch" &&
    env.GITHUB_REPOSITORY === "Actu4l-Human/omp-observability" &&
    env.GITHUB_REF === "refs/heads/main" && event?.action === "standalone-release" &&
    event.sender?.type === "Bot" && event.sender.login === "actu4l-automation[bot]" &&
    env.GITHUB_ACTOR === event.sender.login && /^[1-9]\d+$/.test(env.BOT_ID) &&
    env.GITHUB_ACTOR_ID === env.BOT_ID && String(event.sender.id) === env.BOT_ID);
}

export function planRelease(payload, pkg, current) {
  requireValid(pkg.name === "@actu4l-human/omp-observability" &&
    pkg.license === "AGPL-3.0-or-later" && JSON.stringify(pkg.omp?.extensions) === '["./index.ts"]' &&
    typeof pkg.version === "string" && stable.test(pkg.version));
  const { version, sha256, replaces } = payload ?? {};
  const fields = Object.keys(payload ?? {}).sort().join(",");
  requireValid(typeof version === "string" && stable.test(version) &&
    typeof sha256 === "string" && sha.test(sha256) &&
    (fields === "sha256,version" || fields === "replaces,sha256,source,version" ||
      fields === "replaces,sha256,sourceBr,version" || fields === "deltaBr,replaces,sha256,version"));

  const before = pkg.version.split(".").map(Number);
  const after = version.split(".").map(Number);
  const i = after.findIndex((n, j) => n !== before[j]);
  if (i >= 0 && after[i] < before[i]) return; // A delayed delivery cannot roll back a release.
  const existing = digest(current);
  if (i < 0) {
    requireValid(existing === sha256); // Never change code under an existing version.
    return;
  }
  let next = current;
  if (fields !== "sha256,version") {
    const delta = fields === "deltaBr,replaces,sha256,version";
    const brotli = delta || fields === "replaces,sha256,sourceBr,version";
    const source = delta ? payload.deltaBr : brotli ? payload.sourceBr : payload.source;
    requireValid(typeof replaces === "string" && replaces === existing &&
      typeof source === "string" && source.length <= (brotli ? 63000 : 60000) && source.length % 4 === 0 &&
      /^[A-Za-z0-9+/]+={0,2}$/.test(source));
    const packed = Buffer.from(source, "base64");
    requireValid(packed.toString("base64") === source);
    const decode = brotli ? brotliDecompressSync : gunzipSync;
    const { buffer, engine } = decode(packed, { maxOutputLength: fileLimit, info: true });
    requireValid(engine.bytesWritten === packed.length);
    next = delta ? restore(current, buffer) : buffer;
  }
  requireValid(next.length <= fileLimit && digest(next) === sha256);
  const text = new TextDecoder("utf-8", { fatal: true }).decode(next);
  requireValid(text.startsWith("// SPDX-License-Identifier: AGPL-3.0-or-later\n") &&
    text.includes('must(value.capture==="full"') && text.includes('join(root,"connection.json")') &&
    text.includes("const version=pkg.version;") && text.includes("export default async function observability(") &&
    !/[\0\r]|INSTALL_CONFIG|\.dpapi\b|node:child_process|node:dns|https?:\/\/|\b(?:\d{1,3}\.){3}\d{1,3}\b/i.test(text));
  // The host floor belongs to this repository. Change it atomically with
  // the reviewed entry point, never from fields supplied by the sender.
  const manifest = { ...pkg, version };
  if (pkg.version === "3.0.18" && version === "3.0.19") {
    requireValid(pkg.omp.compatibility?.host === ">=19.8.6" &&
      existing === "7156d1067bdf93da4baafe92272378e2a8c695f19992d25818d4f77efb802e4e" &&
      sha256 === "f8bc1303f61def8929fae28806af58d5407b3b46a30f355b578c39ef8f11a8fa");
    manifest.omp = { ...pkg.omp, compatibility: { host: ">=19.9.0", tested: ["19.9.0"] } };
  }
  return { manifest, source: next };
}

function stage() {
  const event = JSON.parse(readFileSync(process.env.GITHUB_EVENT_PATH, "utf8"));
  verifySender(event, process.env);
  for (const file of ["package.json", "index.ts"]) requireValid(lstatSync(file).isFile());
  const pkg = JSON.parse(readFileSync("package.json", "utf8"));
  const current = readFileSync("index.ts");
  const plan = planRelease(event.client_payload, pkg, current);
  if (!plan) {
    console.log("Already current or superseded. No commit or release needed.");
    return;
  }
  if (!plan.source.equals(current)) writeFileSync("index.ts", plan.source);
  writeFileSync("package.json", JSON.stringify(plan.manifest, null, 2) + "\n");
  appendFileSync(process.env.GITHUB_OUTPUT, "version=" + plan.manifest.version + "\n");
  console.log("Prepared standalone v" + plan.manifest.version + " for verification.");
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  try { stage(); }
  catch {
    console.error("Cannot stage this delivery. Check the sender, version, approved source and current public base.");
    process.exitCode = 1;
  }
}
