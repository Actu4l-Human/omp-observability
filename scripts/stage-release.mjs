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
      fields === "replaces,sha256,sourceBr,version"));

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
  if (fields.startsWith("replaces,")) {
    const brotli = fields === "replaces,sha256,sourceBr,version";
    const source = brotli ? payload.sourceBr : payload.source;
    requireValid(typeof replaces === "string" && replaces === existing &&
      typeof source === "string" && source.length <= (brotli ? 63000 : 60000) && source.length % 4 === 0 &&
      /^[A-Za-z0-9+/]+={0,2}$/.test(source));
    const packed = Buffer.from(source, "base64");
    requireValid(packed.toString("base64") === source);
    const decode = brotli ? brotliDecompressSync : gunzipSync;
    const { buffer, engine } = decode(packed, { maxOutputLength: 256 * 1024, info: true });
    requireValid(engine.bytesWritten === packed.length);
    next = buffer;
  }
  requireValid(digest(next) === sha256);
  const text = new TextDecoder("utf-8", { fatal: true }).decode(next);
  requireValid(text.startsWith("// SPDX-License-Identifier: AGPL-3.0-or-later\n") &&
    text.includes('must(value.capture==="full"') && text.includes('join(root,"connection.json")') &&
    text.includes("const version=pkg.version;") && text.includes("export default async function observability(") &&
    !/[\0\r]|INSTALL_CONFIG|\.dpapi\b|node:child_process|node:dns|https?:\/\/|\b(?:\d{1,3}\.){3}\d{1,3}\b/i.test(text));
  return { manifest: { ...pkg, version }, source: next };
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
