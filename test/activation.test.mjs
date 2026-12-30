import pkg from "../package.json" with {type:"json"};
import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtempSync, realpathSync, mkdirSync, writeFileSync, copyFileSync, rmSync, chmodSync, existsSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import plugin, {activate} from '../index.ts';

function fixture(t){
  const agent=realpathSync.native(mkdtempSync(join(tmpdir(),'observer-')));
  const dir=join(agent,'observability');
  const events={},commands={},notes=[],requests=[];
  const pi={on:(n,cb)=>events[n]=cb,registerCommand:(n,c)=>commands[n]=c};
  const ctx={cwd:agent,ui:{notify:text=>notes.push(text)},agent:{kind:'main'},isIdle:()=>true,
    sessionManager:{getSessionId:()=>'synthetic-session'}};
  const original=globalThis.fetch;
  globalThis.fetch=async(url,options)=>{
    requests.push({url:url.href,...options});
    return Response.json({});
  };
  t.after(async()=>{
    try{await events.session_shutdown?.({},ctx);}
    finally{globalThis.fetch=original;rmSync(agent,{force:true,recursive:true});}
  });
  const token='c'.repeat(64);
  const config={instance:'demo-1',token,endpoint:'https://collector.example.org',capture:'full'};
  function configure(changes={}){
    mkdirSync(dir,{mode:0o700,recursive:true});
    copyFileSync(new URL('../settings.example.json',import.meta.url),join(dir,'settings.json'));
    writeFileSync(join(dir,'connection.json'),JSON.stringify({...config,...changes}),{mode:0o600});
  }
  async function start(){
    activate(pi,agent);
    await events.session_start?.({},ctx);
  }
  async function cmd(args){await commands.otel.handler(args,ctx);return notes.at(-1);}
  return {agent,dir,events,pi,cmd,start,configure,requests,token,notes};
}

test('missing opt-in registers only local help without creating files',async t=>{
  const f=fixture(t);
  await f.start();
  assert.match(await f.cmd('on'),/Observability disabled/);
  assert.deepEqual(Object.keys(f.events),[]);
  assert.equal(f.requests.length,0);
  assert.equal(existsSync(f.dir),false);
});
test('unknown or old OMP never loads export handlers',async t=>{
  const floor=pkg.omp.compatibility.host.slice(2);
  const newer=pkg.version!=='3.0.18';
  assert.equal(floor,newer?'19.9.0':'19.8.6');
  assert.deepEqual(pkg.omp.compatibility.tested,[floor]);
  for(const version of [undefined,'19.5.1','19.8.5','19.8.6-beta.1',...(newer?[
    '19.8.6','19.8.16','19.8.99+build','19.9.0-rc.1','19.9.0+','19.9.0+build..1','19.9.0\n','19.09.0'
  ]:[])]){
    const f=fixture(t);
    let reads=0;
    await plugin({...f.pi,pi:{VERSION:version,getAgentDir(){reads++;return f.agent;}}});
    assert.ok((await f.cmd('test')).includes('requires OMP '+floor+' or newer.'));
    assert.equal(reads,0);
    assert.deepEqual(Object.keys(f.events),[]);
    assert.equal(f.requests.length,0);
  }
});
test('the current release accepts stable builds while preserving opt-in',async t=>{
  for(const version of ['19.9.0','19.9.0+private.build','19.10.0','20.0.0']){
    const f=fixture(t);
    await plugin({...f.pi,pi:{VERSION:version,getAgentDir:()=>f.agent}});
    assert.match(await f.cmd('test'),/Observability disabled\. To opt in/);
    assert.deepEqual(Object.keys(f.events),[]);
    assert.equal(f.requests.length,0);
  }
});
for(const [name,changes] of Object.entries({
  consent:{capture:false},missing:{capture:undefined},http:{endpoint:'http://localhost'},
  redirect:{endpoint:'https://a.example.org/path'},userinfo:{endpoint:'https://user@a.example.org'},
  token:{token:'bad'},unknown:{ignored:1},label:{instance:'bad label'}
})){
  test('reject unsafe connection: '+name,async t=>{
    const f=fixture(t);
    f.configure(changes);await f.start();
    assert.match(await f.cmd('test'),/Observability disabled/);
    assert.equal(f.requests.length,0);
  });
}
test('unsafe permissions block startup',{skip:process.platform==='win32'},async t=>{
  const f=fixture(t);
  f.configure();chmodSync(join(f.dir,'connection.json'),0o644);
  await f.start();
  assert.match(await f.cmd('on'),/disabled/);
  assert.equal(f.requests.length,0);
});
test('opt-in uses exactly the configured HTTPS origin and avoids credential output',async t=>{
  const f=fixture(t);
  f.configure();await f.start();
  assert.match(await f.cmd('test'),/ACCEPTED demo-1/);
  assert.deepEqual(f.requests.map(r=>r.url).sort(),['https://collector.example.org/v1/metrics','https://collector.example.org/v1/traces']);
  for(const r of f.requests){
    assert.equal(r.redirect,'error');
    assert.equal(r.headers.authorization,'Bearer '+f.token);
    assert.ok(!r.body.includes(f.token));
  }
  assert.ok(!f.notes.join('').includes(f.token));
  await f.cmd('off persistent');
  assert.ok(existsSync(join(f.dir,'DISABLED')));
});
test('connection change stops export pending restart',async t=>{
  const f=fixture(t);
  f.configure();await f.start();
  f.configure({endpoint:'https://other.example.org'});
  await f.cmd('test');
  assert.equal(f.requests.length,0);
});
