import {execFileSync} from 'node:child_process';
import {createHash} from 'node:crypto';
import {createWriteStream} from 'node:fs';
import {appendFile, chmod} from 'node:fs/promises';
import {join} from 'node:path';
import {pipeline} from 'node:stream/promises';

const version = process.argv[2];
if (!/^(latest|v\d+\.\d+\.\d+)$/.test(version)) throw new Error('Expected latest or a stable OMP tag');
const api = 'https://api.github.com/repos/can1357/oh-my-pi/releases/';
const headers = process.env.GH_TOKEN ? {Authorization:`Bearer ${process.env.GH_TOKEN}`} : {};
const response = await fetch(api + (version === 'latest' ? version : `tags/${version}`), {
  headers, redirect:'error', signal:AbortSignal.timeout(30_000),
});
if (!response.ok) throw new Error(`Could not resolve OMP release (HTTP ${response.status})`);
const {tag_name:tag, draft, prerelease, assets} = await response.json();
if (draft || prerelease || !/^v\d+\.\d+\.\d+$/.test(tag) || (version !== 'latest' && version !== tag)) {
  throw new Error('Expected a published stable OMP release');
}
const windows = process.platform === 'win32';
const filename = `omp-${windows ? 'windows' : process.platform}-${process.arch}${windows ? '.exe' : ''}`;
const asset = assets.find(item => item.name === filename);
if (!/^sha256:[0-9a-f]{64}$/.test(asset?.digest)) throw new Error(`Missing release digest for ${filename}`);
const target = join(process.env.RUNNER_TEMP, filename);
const download = await fetch(`https://github.com/can1357/oh-my-pi/releases/download/${tag}/${filename}`, {
  signal:AbortSignal.timeout(180_000),
});
if (!download.ok) throw new Error(`Download failed (HTTP ${download.status})`);
const hash = createHash('sha256');
await pipeline(download.body, async function* (stream) {
  for await (const chunk of stream) { hash.update(chunk); yield chunk; }
}, createWriteStream(target, {flags:'wx',mode:0o600}));
if (`sha256:${hash.digest('hex')}` !== asset.digest) throw new Error('OMP binary digest mismatch');
await chmod(target, 0o700);
const actual = execFileSync(target, ['--version'], {encoding:'utf8',timeout:15_000}).trim();
if (actual !== `omp/${tag.slice(1)}`) throw new Error(`Expected OMP ${tag}`);
console.log(`Verified ${actual} (${filename})`);
await appendFile(process.env.GITHUB_ENV, `OMP_BIN=${target}\n`);
