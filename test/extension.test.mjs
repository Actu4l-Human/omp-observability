import pkg from "../package.json" with {type:"json"};
import assert from 'node:assert/strict';
import test from 'node:test';
import { createHash } from 'node:crypto';
import {mkdtempSync, rmSync, mkdirSync, writeFileSync, readFileSync, lstatSync, symlinkSync, existsSync, realpathSync, unlinkSync, linkSync, truncateSync, renameSync, readdirSync} from 'node:fs';
import {join} from 'node:path';
import {tmpdir} from 'node:os';
import {bind,resolveSettings} from '../index.ts';

const platform=process.platform==='linux'&&process.env.WSL_DISTRO_NAME?'wsl':process.platform;
// Exercise the installed baseline and the incoming standalone release with the same suite.
const legacy=pkg.version==='3.0.6';
// Run the same stop, overload and queue tests before and after the 3.0.14 sync.
const slots=/^3\.0\.(?:[0-9]|1[0-3])$/.test(pkg.version)?8:2;
const operation=s=>legacy?s.name:s.a['omp.operation'];
const token="c".repeat(64);
const sessionId='00000001-0001-4000-8000-000000000001';
async function harness(t,overrides={},respond=()=>Response.json({}),context={}){
 const events={},commands={},posts=[],notices=[];
 const ctx={cwd:overrides.cwd??'/lab/project',ui:{notify:n=>notices.push(n)},agent:{kind:'main'},
  sessionManager:{getSessionId:()=>sessionId},getContextUsage:()=>({tokens:456}),...context};
 const cfg={project:"validation",revision:"example-1",identity:{user:"operator",device:"workstation"},windows:overrides.instance==="workstation-windows",instance:'workstation-wsl',enabled:true,caps:{system:131072,input:65536,output:65536,args:65536,result:131072},...overrides};
 const original=globalThis.fetch;
 globalThis.fetch=async(url,opt)=>{
    posts.push({url:url.href,auth:opt.headers.authorization,body:opt.body});
    return respond(url,opt);
 };
 const pi={on:(n,h)=>events[n]=h,registerCommand:(n,c)=>commands[n]=c};
 const approved=overrides.approved??true;
 let reads=0;
 bind(pi,cfg,async()=>{reads++;return overrides.key??token;},typeof approved==='function'?approved:()=>approved,"https://otel.example.invalid");
 const emit=(n,e={},eventCtx=ctx)=>events[n]?.({type:n,...e},eventCtx);
 t.after(async()=>{try{await emit('session_shutdown');}finally{globalThis.fetch=original;}});
 const cmd=async (name='',arg='')=>{await commands.otel.handler(arg?`${name} ${arg}`:name,ctx);return notices.at(-1);};
 const spans=()=>posts.filter(p=>p.url.endsWith("/traces")).flatMap(p=>JSON.parse(p.body).resourceSpans[0].scopeSpans[0].spans.map(s=>({...s,a:Object.fromEntries(s.attributes.map(({key,value})=>[key,Object.values(value)[0]]))})));
 await emit("session_start");
 return {events,commands,posts,emit,spans,cmd,ctx,notices,reads:()=>reads,probe:()=>cmd("test"),state:()=>cmd("status"),metrics:()=>posts.filter(p=>p.url.endsWith('/metrics')).flatMap(p=>JSON.parse(p.body).resourceMetrics[0].scopeMetrics[0].metrics)};
}
function installed(t, modify=()=>{}, managed=false){
 // Windows TEMP can contain an 8.3 alias; use the same canonical root as the installed client.
 const root=realpathSync.native(mkdtempSync(join(tmpdir(),'omp-otel-')));
 t.after(()=>rmSync(root,{recursive:true,force:true}));
 const cwd=join(root,'project'), state=join(root,'.observability'), controlDir=managed?join(root,'control'):undefined;
 for (const path of [cwd,state,...(controlDir?[controlDir,join(controlDir,'requests'),join(controlDir,'reports')]:[])]) mkdirSync(path,{mode:0o700});
 const settingsFile=join(state,'settings.json');
 const doc=JSON.parse(readFileSync(new URL('../settings.example.json',import.meta.url)));
 modify(doc);
 writeFileSync(settingsFile,JSON.stringify(doc),{mode:0o600});
 const windows=process.platform==='win32';
 return {cfg:resolveSettings({windows,instance:windows?'workstation-windows':'workstation-wsl',home:root,controlDir,settingsFile},cwd),state,cwd,controlDir};
}
test('full profile capture defaults and exclusions match the installed version',async t=>{
 const {cfg}=installed(t);
 if(legacy){
  assert.equal(cfg.config.spotlightContent,undefined);
  assert.equal(cfg.config.advisorUsage,undefined);
  return;
 }
 assert.equal(cfg.config.spotlightContent,true);
 assert.equal(cfg.config.advisorUsage,true);
 const excluded=installed(t,d=>{d.spotlightContent=false;d.advisorUsage=false;}).cfg;
 assert.equal(excluded.config.spotlightContent,false);
 assert.equal(excluded.config.advisorUsage,false);
 assert.throws(()=>installed(t,d=>{d.advisorUsage='true';}));
 const h=await harness(t,cfg);
 assert.match(await h.cmd('doctor'),/Spotlight originals=enabled.*advisor usage=enabled/);
});

test('one /otel entry exposes the available actions and completes full nested arguments',async t=>{
 const h=await harness(t);
 assert.deepEqual(Object.keys(h.commands),['otel']);
 const help=await h.cmd();
 assert.match(help,/\/otel test \[validate\|end-to-end\]/);
 assert.match(help,/\/otel off \[persistent\]/);
 assert.equal(await h.cmd('help'),help);
 const complete=prefix=>h.commands.otel.getArgumentCompletions(prefix)?.map(item=>item.value.trim());
 assert.deepEqual(complete('sta'),['status']);
 assert.deepEqual(complete('test '),['test validate','test end-to-end']);
 assert.deepEqual(complete('test e'),['test end-to-end']);
 assert.deepEqual(complete('off per'),['off persistent']);
 assert.equal(complete('status extra'),undefined);
 assert.equal(h.posts.length,0);
});

test('the native /otel selector cancels safely and runs only the chosen action',async t=>{
 const h=await harness(t,{},undefined,{mode:'tui',hasUI:true});
 let selection;
 h.ctx.ui.select=async(_,items)=>items.find(item=>item.label===selection)?.label;
 await h.cmd();
 assert.equal(h.posts.length,0);
 selection='session';
 assert.ok((await h.cmd()).includes(sessionId));
 selection='test validate';
 assert.match(await h.cmd(),/ACCEPTED/);
 assert.equal(h.posts.length,2);
 assert.match(await h.cmd('session'),/validation=[a-f0-9]{32}/);
});

test('invalid /otel input cannot pause, resume, write or probe; valid day arguments still work',async t=>{
 const {cfg,state}=installed(t);
 const h=await harness(t,cfg);
 for(const arg of ['off typo','off persistent extra','test wrong','export /tmp/example','constructor','__proto__']){
  assert.match(await h.cmd(arg),/\/otel/);
 }
 assert.equal(existsSync(join(state,'DISABLED')),false);
 assert.equal(h.posts.length,0);
 assert.match(await h.state(),/\bactive\b/);
 assert.match(await h.cmd('  cost   14  '),/14d/);
 assert.match(await h.cmd('compare 91'),/1–90/);
 await h.cmd('off');
 await h.cmd('on unexpected');
 assert.match(await h.state(),/off \(paused\)/);
 await h.cmd('on');
 assert.match(await h.state(),/\bactive\b/);
});

test('configured but unavailable control directory blocks activation without loading credentials',async t=>{
 const {cfg,controlDir}=installed(t,undefined,true);
 rmSync(controlDir,{recursive:true});
 const h=await harness(t,cfg);await h.cmd('on');await h.probe();
 assert.equal(h.reads(),0);assert.equal(h.posts.length,0);
 assert.match(await h.cmd('explain'),/central control unavailable/);
});

const answer=(stopReason='stop',extras={})=>({role:'assistant',provider:'anthropic',model:'claude-lab',stopReason,content:'captured text',...extras});
const sendAnswer=(h,m)=>h.emit('message_end',{message:m});

test('terminal agent status respects continuations and recovered retries',async t=>{
 const h=await harness(t);
 const failure=answer('error'), recovered=answer('stop'), aborted=answer('aborted');
 h.emit('agent_start');sendAnswer(h,failure);
 h.emit('auto_retry_start',{attempt:1,maxAttempts:2,delayMs:100,errorMessage:'private provider text'});
 h.emit('agent_end',{messages:[failure],willContinue:true});
 h.emit('agent_start');sendAnswer(h,recovered);
 h.emit('auto_retry_end',{attempt:1,success:true});h.emit('agent_end',{messages:[failure,recovered]});
 h.emit('agent_start');sendAnswer(h,aborted);h.emit('agent_end',{messages:[aborted]});
 h.emit('agent_start');h.emit('agent_end',{messages:[failure,{role:'user',content:'new turn with no response'}]});
 h.emit('agent_start');sendAnswer(h,failure);h.emit('auto_retry_end',{attempt:1,success:false});h.emit('agent_end',{messages:[failure]});
 await h.state();
 const roots=h.spans().filter(s=>operation(s)==='agent.run');
 assert.deepEqual(roots.map(s=>[s.status.code,s.a['omp.run.status']]),[[1,'ok'],[2,'aborted'],[0,'unknown'],[2,'error']]);
 const replies=h.spans().filter(s=>operation(s)==='llm.chat');
 assert.deepEqual(replies.map(s=>s.traceId),[roots[0].traceId,roots[0].traceId,roots[1].traceId,roots[3].traceId]);
 assert.deepEqual(replies.map(s=>s.a['omp.request.attempt']),['1','2','1','1']);
 assert.equal(h.metrics().filter(m=>m.name==='omp.runs.failed').length,2);
 const outcomes=h.metrics().filter(m=>m.name==='omp.llm.responses').map(m=>
   m.sum.dataPoints[0].attributes.find(a=>a.key==='omp.response.status')?.value.stringValue);
 assert.deepEqual(outcomes,['error','ok','aborted','error']);
 assert.equal(h.metrics().filter(m=>m.name==='omp.retries').length,1);
 assert.doesNotMatch(JSON.stringify(h.posts),/private provider text/);
});

test('central settings mismatch or stop suppresses capture before local writes',async t=>{
 const {cfg,state,controlDir}=installed(t,undefined,true);
 const h=await harness(t,cfg);
 writeFileSync(join(controlDir,'settings.json'),cfg.source+'\n');
 h.emit('agent_start');sendAnswer(h,answer());h.emit('agent_end');
 assert.match(await h.cmd('explain'),/sync/i);
 assert.equal(h.posts.length,0);assert.equal(existsSync(join(state,'usage.jsonl')),false);
 writeFileSync(join(controlDir,'settings.json'),cfg.source);
 await h.cmd('on');h.emit('agent_start');
 writeFileSync(join(controlDir,'DISABLED'),'');sendAnswer(h,answer());h.emit('agent_end');
 assert.equal(h.posts.length,0);assert.equal(existsSync(join(state,'usage.jsonl')),false);
});

test('usage retention, local reporting, and sanitized owner-only exports',async t=>{
 const {cfg,state}=installed(t,p=>{
  p.retentionDays=1;p.budgets={dailyUSD:0.01,monthlyUSD:8};
 });
 const stale=new Date(Date.now()-2*86400000).toISOString();
 const usage=join(state,'usage.jsonl');
 writeFileSync(usage,JSON.stringify({id:'1'.repeat(32),time:stale,session:'2'.repeat(32),trace:'3'.repeat(32),project:cfg.project,provider:'anthropic',model:'expired-model',profile:'metadata',status:'ok',durationMs:1,usd:7})+'\n',{mode:0o600});
 const h=await harness(t,cfg);
 h.emit('agent_start');
 sendAnswer(h,answer('stop',{requestId:'req_abcdefghijk',usage:{input:8,output:2,cost:{total:0.02}}}));
 sendAnswer(h,answer('error',{model:'sk-NOT-A-REAL-SECRET',requestId:'sk-NOT-A-REAL-SECRET',errorMessage:'private error'}));
 h.emit('agent_end');await h.state();
 const rows=usageRows(state);
 assert.equal(rows.length,2);assert.equal(rows[0].requestId,'req_abcdefghijk');assert.equal(rows[0].tokens,10);
 assert.equal(rows[0].session,sessionId);
 assert.ok(rows.every(row=>!Object.hasOwn(row,'profile')));
 assert.match(JSON.stringify(h.spans()),/captured text/);
 assert.equal(rows[1].status,'error');assert.equal(rows[1].usd,undefined);assert.equal(rows[1].requestId,undefined);
 assert.doesNotMatch(JSON.stringify(rows),/REAL-SECRET|expired-model|private error|captured text/);
 assert.match(await h.cmd('cost'),/0\.02.*missingCost=1/i);
 assert.match(await h.cmd('budget'),/daily.*exceeded/i);
 assert.match(await h.cmd('compare'),/anthropic\/claude-lab/);
 await h.cmd('off');
 assert.match(await h.cmd('cost'),/0\.02.*missingCost=1/i);
 const exported=await h.cmd('export');const filename=exported.match(/usage-export-[0-9a-f]+\.jsonl/)?.[0];
 assert.ok(filename);assert.deepEqual(readFileSync(join(state,filename),'utf8'),readFileSync(usage,'utf8'));
 if(process.platform!=='win32')assert.equal(lstatSync(join(state,filename)).mode&0o777,0o600);
});

test('retention trims a mixed-age export without deleting its fresh records',async t=>{
 const {cfg,state}=installed(t,p=>{p.retentionDays=1;});
 t.mock.timers.enable({apis:['Date'],now:Date.UTC(2026,0,15)});
 const h=await harness(t,cfg);
 h.emit('agent_start');sendAnswer(h,answer('stop',{model:'old'}));h.emit('agent_end');
 t.mock.timers.tick(12*3600000);
 h.emit('agent_start');sendAnswer(h,answer('stop',{model:'recent'}));h.emit('agent_end');
 const file=join(state,(await h.cmd('export')).match(/usage-export-[0-9a-f]+\.jsonl/)[0]);
 assert.deepEqual(readFileSync(file,'utf8').trim().split('\n').map(line=>JSON.parse(line).model),['old','recent']);
 t.mock.timers.tick(13*3600000);
 const report=await h.cmd('budget');
 assert.ok(existsSync(file));
 assert.equal(JSON.parse(readFileSync(file,'utf8')).model,'recent');
 assert.match(report,/oldest retained=2026-01-15T12:00:00/);
});

test('periodic ledger maintenance keeps canonical appends and notices late and replaced files before expiry',async t=>{
 const {cfg,state}=installed(t,p=>{p.retentionDays=1;});
 t.mock.timers.enable({apis:['Date'],now:Date.UTC(2026,0,15,12)});
 const entries=[];
 const interval=globalThis.setInterval;
 let tick,h;
 try {
  globalThis.setInterval=fn=>{tick=fn;return {unref(){}};};
  h=await harness(t,cfg,undefined,{sessionManager:{getSessionId:()=>sessionId,getEntries:()=>entries}});
 } finally {globalThis.setInterval=interval;}
 const ledger=join(state,'usage.jsonl');
 const pass=ms=>{t.mock.timers.tick(ms);tick();};
 h.emit('agent_start');sendAnswer(h,answer('stop',{responseId:'new-response',usage:{totalTokens:10,cost:{total:0.02}}}));h.emit('agent_end');
 const version=path=>{
  const s=lstatSync(path,{bigint:true});return [s.ino,s.mtimeNs,s.ctimeNs,readFileSync(path,'utf8')];
 };
 const afterAppend=version(ledger);
 pass(60000);assert.deepEqual(version(ledger),afterAppend);
 const snapshot=join(state,(await h.cmd('export')).match(/usage-export-[0-9a-f]+\.jsonl/)[0]);
 const afterExport=version(snapshot);
 pass(60000);pass(60000);
 assert.deepEqual(version(ledger),afterAppend);assert.deepEqual(version(snapshot),afterExport);
 const lock=join(state,'usage.lock');
 writeFileSync(lock,`${process.pid}\n`,{mode:0o600});
 entries.push({type:'model_usage',id:'late-title',purpose:'title',provider:'anthropic',model:'test',
  api:'anthropic-messages',stopReason:'stop',timestamp:'2026-01-14T12:05:30.000Z',usage:{totalTokens:2}});
 h.emit('agent_start');h.emit('agent_end');
 pass(60000);assert.equal(readFileSync(lock,'utf8'),`${process.pid}\n`);
 const pending=readdirSync(state).find(name=>name.startsWith('usage-pending-'));
 assert.ok(pending);
 const tmp=join(state,'.otel-pending-fixture.part');
 linkSync(join(state,pending),tmp);
 unlinkSync(lock);pass(60000);
 assert.deepEqual(usageRows(state).map(row=>row.id),['new-response']);
 assert.ok(existsSync(join(state,pending)));
 unlinkSync(tmp);
 assert.match(await h.cmd('cost'),/responses=1.*auxiliary=1/);
 assert.deepEqual(usageRows(state).map(row=>row.id),['late-title','new-response']);
 const replacement=join(state,'replacement');
 writeFileSync(replacement,JSON.stringify({...usageRows(state)[0],id:'replacement',time:'2026-01-14T12:06:30.000Z',unexpected:'do not retain'})+'\n',{mode:0o600});
 renameSync(replacement,snapshot);
 pass(60000);
 assert.deepEqual(usageRows(state).map(row=>row.id),['new-response']);
 assert.doesNotMatch(readFileSync(snapshot,'utf8'),/unexpected|do not retain/);
 pass(60000);assert.equal(existsSync(snapshot),false);
 await h.state();
});

test('export health failures do not start an idle retry loop',async t=>{
 const clock=globalThis.setInterval;
 let tick,h;
 try {
  globalThis.setInterval=(fn)=>{tick=fn;return {unref(){}};};
  h=await harness(t,{},()=>new Response('',{status:503}));
 } finally {globalThis.setInterval=clock;}
 await h.probe();
 await h.state();
 tick();await h.state();
 const reported=h.posts.length;
 assert.equal(h.metrics().filter(m=>m.name==='omp.export.unconfirmed').length,1);
 tick();tick();await h.state();
 assert.equal(h.posts.length,reported);
 assert.match(await h.state(),/unconfirmedSpans=1 unconfirmedMetrics=1/);
});

test('a concurrent ledger writer does not lose a measured response',async t=>{
 const {cfg,state}=installed(t);
 const h=await harness(t,cfg);
 const lock=join(state,'usage.lock'), temporaryOwner=join(state,'.otel-fixture.part');
 writeFileSync(temporaryOwner,`${process.pid}\n`,{mode:0o600});
 linkSync(temporaryOwner,lock); // Another writer has published its owner record but not unlinked the temp name yet.
 const responseId='response/fixture-writer:01';
 h.emit('agent_start');sendAnswer(h,answer('stop',{responseId,usage:{totalTokens:19,cost:{total:0.03}}}));h.emit('agent_end');
 assert.equal(readFileSync(lock,'utf8'),`${process.pid}\n`);
 unlinkSync(temporaryOwner);
 unlinkSync(lock);
 for(let i=0;i<2;i++)assert.match(await h.cmd('cost'),/0\.030000.*responses=1 tokens=19/);
 assert.deepEqual(usageRows(state).map(r=>r.id),[responseId]);
 assert.doesNotMatch(await h.cmd('doctor'),/usage=unavailable/);
});

function metricPoints(metrics,name,type='sum'){
 return metrics.filter(m=>m.name===name).flatMap(m=>m[type].dataPoints.map(p=>({value:p.asDouble,
  attrs:Object.fromEntries(p.attributes.map(a=>[a.key,a.value.stringValue]))})));
}

test('spotlight shaping reaches tool spans and metrics',async t=>{
 const h=await harness(t);
 h.emit('agent_start');
 const results=[
  {plainTokens:1000,outTokens:400,savedTokens:600,inTokens:5000,steps:['outline','seen'],original:{text:'ORIGINAL_CANARY'},request:'REQUEST_CANARY'},
  {plainTokens:800,outTokens:300,savedTokens:500,holdout:true,steps:['window']},
  {plainTokens:50,outTokens:50,savedTokens:0,scoreFree:true,steps:['none']},undefined];
 for(const [i,spotlight] of results.entries()){
  const call={toolCallId:`read-${i}`,toolName:'read'};
  h.emit('tool_execution_start',call);
  h.emit('tool_execution_end',{...call,result:{content:'sample',details:spotlight?{spotlight}:{}}});
 }
 h.emit('agent_end');await h.state();
 const tools=h.spans().filter(s=>operation(s)==='tool.execute').map(s=>s.a);
 assert.deepEqual(tools.map(a=>a['omp.spotlight.outcome']),['applied','held_out','unchanged',undefined]);
 assert.equal(tools[0]['omp.spotlight.steps'],'outline,seen');
 assert.equal(tools[0]['omp.spotlight.in_tokens'],'5000');assert.equal(tools[0]['omp.spotlight.saved_tokens'],'600');
 assert.equal(tools[2]['omp.spotlight.arm'],'score_free');
 const metrics=h.metrics();
 assert.equal(metricPoints(metrics,'omp.spotlight.results').length,3);
 assert.deepEqual(metricPoints(metrics,'omp.spotlight.plain_tokens').map(p=>p.value),[1000,800,50]);
 assert.deepEqual(metricPoints(metrics,'omp.spotlight.out_tokens').map(p=>p.value),[400,300]);
 assert.doesNotMatch(JSON.stringify(h.posts),/ORIGINAL_CANARY|REQUEST_CANARY/);
});

test('spotlight journal entries report ranking once and stamp the run',async t=>{
 const entries=[{id:'s0',type:'custom',customType:'spotlight:session',data:{holdout:0.05,scoreFree:0.15,model:'whiskers-latest',thinking:'med'}}];
 const h=await harness(t,{},undefined,{sessionManager:{getSessionId:()=>sessionId,getEntries:()=>entries}});
 h.emit('agent_start');
 entries.push(
  {id:'s1',type:'custom',customType:'spotlight:shape',data:{tool:'read',spotlight:{calls:2,failures:1,failureCauses:{timeout:1},ms:310,tokens:2448,costUsd:0.0012}}},
  {id:'s2',type:'custom',customType:'spotlight:shape',data:{tool:'read',spotlight:{calls:0,failures:0}}},
  {id:'s3',type:'custom',customType:'spotlight:find',data:{ranker:'spotlight',spotlightMs:292,spotlightTokens:2448}},
  {id:'s4',type:'custom',customType:'spotlight:find',data:{ranker:'judge'}});
 h.emit('agent_end');await h.state();
 const metrics=h.metrics();
 assert.deepEqual(metricPoints(metrics,'omp.spotlight.rank.calls').map(p=>p.value),[2,1,1]);
 assert.deepEqual(metricPoints(metrics,'omp.spotlight.rank.failures').map(p=>p.attrs['omp.spotlight.failure_cause']),['timeout','judge_fallback']);
 assert.deepEqual(metricPoints(metrics,'omp.spotlight.rank.tokens').map(p=>p.value),[2448,2448]);
 assert.deepEqual(metricPoints(metrics,'omp.spotlight.rank.duration_ms','gauge').map(p=>p.value),[310,292]);
 assert.deepEqual(metricPoints(metrics,'omp.spotlight.rank.cost_usd').map(p=>p.value),[0.0012]);
 assert.equal(metricPoints(metrics,'omp.cost.estimated_usd').length,0);
 const run=h.spans().find(s=>operation(s)==='agent.run');
 assert.equal(run.a['omp.spotlight.model'],'whiskers-latest');assert.equal(run.a['omp.spotlight.holdout_share'],0.05);
 assert.equal(run.a['omp.spotlight.thinking'],'med');assert.equal(run.a['omp.spotlight.score_free_share'],0.15);
 h.emit('agent_start');h.emit('agent_end');await h.state();
 assert.ok(!h.metrics().slice(metrics.length).some(m=>m.name.startsWith('omp.spotlight.rank.')));
});

test('a launch burst batches individual points and leaves no requests pending',async t=>{
 let sends=0;
 const gate=Promise.withResolvers();
 const h=await harness(t,{},async url=>{
   if(url.pathname.endsWith('/metrics')){sends++;await gate.promise;}
   return Response.json({});
 });
 h.emit('agent_start');
 try{
   for(let i=0;i<32;i++)h.emit('before_subagent_spawn',{agent:'fixture'});
   await nextTurn();assert.equal(sends,slots);
 }finally{gate.resolve();}
 assert.match(await h.state(),/metrics=32 .*metricDrops=0 .*unconfirmedMetrics=0 pending=0/);
 assert.equal(sends,slots+1);
 assert.equal(metricPoints(h.metrics(),'omp.agents.spawned').length,32);
 h.emit('agent_end');
});

test('a closed socket after sending is unconfirmed and never replayed',async t=>{
 let sends=0;
 const h=await harness(t,{},url=>{
   if(url.pathname.endsWith('/metrics')&&!sends++)throw Object.assign(new TypeError('PRIVATE_URL'),{code:'ECONNRESET'});
   return Response.json({});
 });
 h.emit('agent_start');
 const send=async()=>{h.emit('before_subagent_spawn',{agent:'fixture'});return h.state();};
 assert.match(await send(),/unconfirmedMetrics=1.*[\s\S]*request-ECONNRESET/);
 assert.equal(sends,1);
 let status;
 for(let i=0;i<12;i++)status=await send();
 assert.match(status,/metrics=12 .*unconfirmedMetrics=1 pending=0/);
 if(slots===2)assert.match(status,/last metrics issue=request-ECONNRESET .*attempts=1 unconfirmed=1 .*laterAck=yes/);
 assert.doesNotMatch(JSON.stringify([h.notices,h.metrics()]),/PRIVATE_URL/);
 h.emit('agent_end');
});

const rankingBurst=count=>Array.from({length:count},(_,i)=>({id:`rank-${i}`,type:'custom',customType:'spotlight:find',
 data:{ranker:'spotlight',spotlightMs:i+1,spotlightTokens:i+2,spotlightCostUsd:(i+1)/1024}}));

for(const mode of ['burst','overload','pause']){
 test(`Spotlight ${mode} preserves bounded delivery and loss accounting with delayed metrics`,async t=>{
  const count=mode==='overload'?360:140,entries=[];
  const inflight=[];
  let delayed=true;
  t.after(()=>{for(const ack of inflight)ack.resolve(Response.json({}));});
  let polls=0;
  const h=await harness(t,{},(url,{signal})=>{
   if(!delayed||!url.pathname.endsWith('/metrics'))return Response.json({});
   const ack=Promise.withResolvers();inflight.push(ack);
   signal.addEventListener('abort',()=>ack.reject(signal.reason),{once:true});
   return ack.promise;
  },{getContextUsage:undefined,sessionManager:{getSessionId:()=>sessionId,getEntries:()=>{polls++;return entries;}}});
  h.emit('agent_start');entries.push(...rankingBurst(count));h.emit('agent_end');
  delayed=false;
  if(mode==='pause')await h.cmd('off');
  for(const ack of inflight)ack.resolve(Response.json({}));
  const status=await h.state();
  assert.equal(inflight.length,slots);
  assert.equal(polls,2);
  // A rank produces four points. Up to 1024 points fit behind the active posts.
  const delivered=mode==='pause'?slots:Math.min(count,slots+1024/4);
  const metrics=h.metrics(),rank=name=>metricPoints(metrics,`omp.spotlight.rank.${name}`,name==='duration_ms'?'gauge':'sum');
  const calls=rank('calls');
  assert.equal(calls.length,delivered);
  assert.ok(calls.every(p=>p.value===1&&p.attrs['gen_ai.tool.name']==='find'&&p.attrs['omp.spotlight.use']==='find'));
  const indices=Array.from({length:delivered},(_,i)=>i+1);
  assert.deepEqual(rank('duration_ms').map(p=>p.value),indices);
  assert.deepEqual(rank('tokens').map(p=>p.value),indices.map(i=>i+1));
  assert.deepEqual(rank('cost_usd').map(p=>p.value),indices.map(i=>i/1024));
  const terminal=mode==='pause'?[]:[1];
  for(const name of ['omp.runs','omp.sessions'])assert.deepEqual(metricPoints(metrics,name).map(p=>p.value),terminal);
  const lost=mode==='pause'?(count-slots)*4+2:(count-delivered)*4;
  assert.match(status,new RegExp(`dropped=0 metricDrops=${lost} .*unconfirmedMetrics=${mode==='pause'?slots*4:0} pending=0`));
  for(const {url,body} of h.posts.filter(p=>p.url.endsWith('/metrics'))){
   assert.ok(Buffer.byteLength(body)<=96*1024,url);
   const series=JSON.parse(body).resourceMetrics[0].scopeMetrics[0].metrics;
   assert.ok(series.reduce((n,m)=>n+(m.sum??m.gauge).dataPoints.length,0)<=128);
   assert.equal(new Set(series.map(m=>m.name)).size,series.length);
  }
  assert.ok(h.posts.length<24);
  if(mode==='pause')await h.cmd('on');
  await h.emit('session_shutdown');
  assert.equal(metricPoints(h.metrics(),'omp.spotlight.rank.calls').length,delivered);
 });
}

test('resuming restores the latest Spotlight config without replaying journal events or leaking into a new session',async t=>{
 const config=(id,model)=>({id,type:'custom',customType:'spotlight:session',data:{model}});
 const approval=(id,customType,data)=>({id,type:'custom',customType,data});
 let sid=sessionId,entries=[config('initial','before-pause')];
 const h=await harness(t,{},undefined,{sessionManager:{getSessionId:()=>sid,getEntries:()=>entries}});
 async function run(){h.emit('agent_start');h.emit('agent_end');await h.state();}
 await run();
 await h.cmd('off');await h.cmd('on');await run();
 await h.cmd('off');
 entries.push(config('intermediate','superseded'),...rankingBurst(1),{
  type:'model_usage',id:'paused-title',purpose:'title',provider:'anthropic',model:'test',
  stopReason:'stop',timestamp:'2026-01-14T12:05:30.000Z',usage:{totalTokens:2}},
  approval('paused-request','tool_approval_requested',{toolCallId:'paused',requestedAt:'2026-01-14T12:05:30.000Z'}),
  approval('paused-resolution','tool_approval_resolved',{toolCallId:'paused',resolvedAt:'2026-01-14T12:05:31.000Z',approved:true}),
  config('updated','after-pause'));
 await h.cmd('on');await run();
 sid='d4f31b69-86bc-41f9-a04b-20568042f08f';entries=[];
 await h.emit('session_switch');await run();
 assert.deepEqual(h.spans().filter(s=>operation(s)==='agent.run').map(s=>s.a['omp.spotlight.model']),
  ['before-pause','before-pause','after-pause',undefined]);
 assert.ok(!h.spans().some(s=>operation(s)==='llm.auxiliary'));
 assert.ok(!h.metrics().some(m=>/^(omp\.spotlight\.rank\.|omp\.auxiliary\.|omp\.tool\.approval)/.test(m.name)));
});

test('runtime signals are counted from events and the journal',async t=>{
 const entries=[];
 const h=await harness(t,{},undefined,{sessionManager:{getSessionId:()=>sessionId,getEntries:()=>entries}});
 h.emit('credential_disabled',{provider:'lab'});h.emit('goal_updated',{goal:'GOAL_CANARY'});
 h.emit('agent_start');
 h.emit('ttsr_triggered',{rules:[{name:'no-forbidden',content:'RULE_CANARY'},{name:'has space'}]});
 h.emit('todo_reminder');
 const call={toolCallId:'t1',toolName:'bash'};
 entries.push(
  {id:'a1',type:'custom',customType:'tool_approval_requested',data:{...call,requestedAt:'2026-01-01T00:00:00Z'}},
  {id:'a2',type:'custom',customType:'tool_approval_resolved',data:{...call,approved:false,resolvedAt:'2026-01-01T00:00:04Z'}},
  {id:'m1',type:'model_change',fallback:{trigger:'request-error',reason:'REASON_CANARY'}},
  {id:'t1',type:'thinking_level_change',thinkingLevel:'high'});
 h.emit('agent_end');await h.state();
 const metrics=h.metrics();
 assert.deepEqual(metricPoints(metrics,'omp.ttsr.triggered').map(p=>p.attrs['omp.ttsr.rule']),['no-forbidden','other']);
 assert.deepEqual(metricPoints(metrics,'omp.tool.approvals').map(p=>p.attrs['omp.approval.outcome']),['denied']);
 assert.deepEqual(metricPoints(metrics,'omp.tool.approval.wait_ms','gauge').map(p=>p.value),[4000]);
 assert.equal(metricPoints(metrics,'omp.model.changes')[0].attrs['omp.model.change.trigger'],'request-error');
 assert.equal(metricPoints(metrics,'omp.thinking.changes')[0].attrs['omp.thinking.level'],'high');
 assert.equal(metricPoints(metrics,'omp.credentials.disabled')[0].attrs['gen_ai.provider.name'],'lab');
 for(const name of ['omp.credentials.disabled','omp.todo.reminders','omp.goal.updates']){
  assert.deepEqual(metricPoints(metrics,name).map(p=>p.value),[1]);
 }
 assert.doesNotMatch(JSON.stringify(h.posts),/GOAL_CANARY|RULE_CANARY|REASON_CANARY/);
});

test('startup lock saturation reports local ledger loss independently of remote delivery',async t=>{
 const {cfg,state}=installed(t);
 const lock=join(state,'usage.lock');
 writeFileSync(lock,`${process.pid}\n`,{mode:0o600});
 const entries=[];
 const h=await harness(t,cfg,undefined,{sessionManager:{getSessionId:()=>sessionId,getEntries:()=>entries}});
 assert.match(await h.cmd('doctor'),/usage=busy/);
 h.emit('agent_start');
 for(let i=0;i<128;i++){
  sendAnswer(h,answer('stop',{responseId:`fixture-${i}`,usage:{totalTokens:1,cost:{total:0.01}}}));
  if(i%8===7)await h.state();
 }
 assert.match(await h.state(),/localUsageDeferred=128 localUsageLost=0/);
 entries.push({id:'fixture-auxiliary',type:'model_usage',purpose:'title',provider:'anthropic',model:'claude-lab',
  api:'anthropic-messages',stopReason:'stop',timestamp:new Date().toISOString(),usage:{totalTokens:3,cost:{total:0.02}}});
 h.emit('agent_end');
 assert.match(await h.state(),/dropped=0 metricDrops=0 .*localUsageDeferred=128 localUsageLost=1 .*localUsageSaturated=1/);
 assert.equal(h.spans().filter(s=>operation(s)==='llm.chat').length,128);
 assert.equal(h.spans().filter(s=>operation(s)==='llm.auxiliary').length,1);
 assert.equal(h.notices.filter(n=>n.includes('local usage row lost')).length,1);
 assert.equal(readFileSync(lock,'utf8'),`${process.pid}\n`);
 unlinkSync(lock);
 for(let i=0;i<2;i++){
  assert.match(await h.cmd('cost'),/1\.280000.*responses=128.*incomplete local coverage.*1 row/);
  const report=await h.cmd('export');
  assert.match(report,/wrote 128 .*incomplete local coverage.*1 row/);
  const file=report.match(/usage-export-[0-9a-f]+\.jsonl/)[0];
  const ids=readFileSync(join(state,file),'utf8').trim().split('\n').map(line=>JSON.parse(line).id);
  assert.equal(new Set(ids).size,128);
 }
 assert.match(await h.cmd('doctor'),/usage=.*incomplete local coverage.*1 row/);
});

test('ledger write rejection counts as loss but not lock saturation',async t=>{
 const {cfg,state}=installed(t);
 t.mock.timers.enable({apis:['Date'],now:Date.UTC(2026,0,15)});
 const h=await harness(t,cfg);
 const ledger=join(state,'usage.jsonl');
 mkdirSync(ledger,{mode:0o700});
 h.emit('agent_start');
 sendAnswer(h,answer('stop',{responseId:'rejected-1'}));
 sendAnswer(h,answer('stop',{responseId:'rejected-2'}));
 assert.equal(h.notices.filter(n=>n.includes('local usage row lost')).length,1);
 t.mock.timers.tick(31000);
 sendAnswer(h,answer('stop',{responseId:'rejected-3'}));h.emit('agent_end');
 assert.match(await h.state(),/localUsageDeferred=0 localUsageLost=3 localUsageWriteFailures=3 localUsageSaturated=0/);
 assert.equal(h.notices.filter(n=>n.includes('local usage row lost')).length,2);
 assert.equal(h.spans().filter(s=>operation(s)==='llm.chat').length,3);
 rmSync(ledger,{recursive:true});
 assert.match(await h.cmd('cost'),/responses=0.*incomplete local coverage.*3 row/);
});

test('ledger cleanup after a committed row does not count that row as lost',async t=>{
 const {cfg,state}=installed(t);
 const h=await harness(t,cfg);
 const ledger=join(state,'usage.jsonl'), unsafeExport=join(state,'usage-export-1.jsonl');
 writeFileSync(ledger,'',{mode:0o600});truncateSync(ledger,16*1024*1024);
 mkdirSync(unsafeExport,{mode:0o700});
 h.emit('agent_start');sendAnswer(h,answer('stop',{responseId:'committed-row'}));h.emit('agent_end');
 assert.match(await h.state(),/localUsageLost=0 localUsageWriteFailures=0/);
 assert.deepEqual(usageRows(state).map(row=>row.id),['committed-row']);
 rmSync(unsafeExport,{recursive:true});
 assert.match(await h.cmd('cost'),/responses=1/);
});

test('operator diagnostics warn that an independent native destination cannot be verified',async t=>{
 const saved={OTEL_EXPORTER_OTLP_TRACES_ENDPOINT:process.env.OTEL_EXPORTER_OTLP_TRACES_ENDPOINT,
  OTEL_TRACES_EXPORTER:process.env.OTEL_TRACES_EXPORTER,OTEL_SDK_DISABLED:process.env.OTEL_SDK_DISABLED};
 delete process.env.OTEL_SDK_DISABLED;delete process.env.OTEL_TRACES_EXPORTER;
 process.env.OTEL_EXPORTER_OTLP_TRACES_ENDPOINT='https://native.test/v1/traces';
 t.after(()=>{for(const [key,value] of Object.entries(saved)){if(value===undefined)delete process.env[key];else process.env[key]=value;}});
 const h=await harness(t);
 for(const action of ['doctor','explain'])assert.match(await h.cmd(action),/native traces=.*route cannot be verified.*Phoenix project/i);
});

test('doctor, health and trace distinguish local checks from stored data',async t=>{
 const {cfg,controlDir}=installed(t,p=>{p.phoenixOrigin='https://phoenix.example.invalid';p.phoenixProjects={[legacy?'development':'validation']:'UHJvamVjdDox'};},true);
 const h=await harness(t,cfg);
 assert.match(await h.cmd('doctor'),/settings.*ready/i);
 const healthy=JSON.stringify({ok:true,checkedAt:new Date().toISOString(),latencyMs:1});
 writeFileSync(join(controlDir,'health.json'),healthy); // A retired root-level report is not evidence.
 assert.match(await h.cmd('health'),/missing/i);
 const health=join(controlDir,'health');
 mkdirSync(health,{mode:0o750});
 writeFileSync(join(health,'health.json'),JSON.stringify({ok:true,checkedAt:'2000-01-01T00:00:00.000Z',latencyMs:1}),{mode:0o644});
 assert.match(await h.cmd('health'),/stale/i);
 const report=join(health,'health.json');
 writeFileSync(report,healthy);
 assert.match(await h.cmd('health'),/healthy/i);
 const duplicate=join(health,'duplicate');
 linkSync(report,duplicate);
 assert.match(await h.cmd('health'),/invalid or unreadable/i);
 unlinkSync(duplicate);
 const healthTarget=join(controlDir,'fixture-target');
 renameSync(health,healthTarget);
 symlinkSync(healthTarget,health,process.platform==='win32'?'junction':'dir');
 assert.match(await h.cmd('health'),/invalid or unreadable/i);
 assert.equal(h.posts.length,0);
 await h.probe();const trace=h.spans()[0].traceId;
 assert.match(await h.cmd('trace'),new RegExp(`https://phoenix\\.example\\.invalid/projects/UHJvamVjdDox/traces/${trace}`));
 assert.doesNotMatch(await h.cmd('trace','https://untrusted.invalid'),/untrusted/);
});

test('ordinary shell and search capture full content in a non-Git workspace',async t=>{
 const {cfg,cwd}=installed(t);
 writeFileSync(join(cwd,'.no-otel'),'');
 writeFileSync(join(cwd,'notes.txt'),'synthetic opening hours');
 const h=await harness(t,cfg);
 h.emit('before_agent_start',{reason:'prompt',prompt:'check opening hours',systemPrompt:['example instructions']});
 h.emit('agent_start');h.emit('turn_start');
 for(const [toolCallId,toolName,args,text] of [
  ['tool/bash:1','bash',{command:'printf "ordinary shell result"'},'ordinary shell result'],
  ['tool/grep:2','grep',{pattern:'opening hours',path:'notes.txt'},'notes.txt: synthetic opening hours'],
 ]){
  h.emit('tool_execution_start',{toolCallId,toolName,args});
  h.emit('tool_execution_end',{toolCallId,toolName,args,result:{content:[{type:'text',text}]},isError:false});
 }
 sendAnswer(h,answer('stop',{content:'The ordinary tool results were useful.'}));
 h.emit('turn_end');h.emit('agent_end');await h.state();
 const tools=h.spans().filter(s=>operation(s)==='tool.execute');
 assert.deepEqual(tools.map(s=>s.a['gen_ai.tool.call.id']),['tool/bash:1','tool/grep:2']);
 assert.match(tools[0].a['input.value'],/printf/);
 assert.match(tools[1].a['input.value'],/opening hours/);
 assert.deepEqual(tools.map(s=>s.a['output.value']),['ordinary shell result','notes.txt: synthetic opening hours']);
 assert.equal(h.spans().find(s=>operation(s)==='agent.run').a['input.value'],'check opening hours');
 assert.equal(h.spans().find(s=>operation(s)==='llm.chat').a['output.value'],'The ordinary tool results were useful.');
});

for(const matching of [false,true])test(`end-to-end verification requires exact ${matching?'stored':'report'} tuple`,async t=>{
 const {cfg,controlDir}=installed(t,undefined,true);
 const project=legacy?cfg.project:cfg.config.validationProject;
 const h=await harness(t,cfg,(_url,init)=>{
  const probe=JSON.parse(init.body).resourceSpans?.[0].scopeSpans[0].spans[0];
  if(probe)writeFileSync(join(controlDir,'reports',probe.traceId+'.json'),JSON.stringify({id:probe.traceId,project,client:matching?cfg.instance:'other-client',stored:true,traceCount:1,metricCount:1,latencyMs:25}));
  return Response.json({});
 });
 const result=await h.cmd('test','end-to-end');
 const trace=h.spans()[0].traceId;
 assert.deepEqual(JSON.parse(readFileSync(join(controlDir,'requests',trace+'.json'),'utf8')),{id:trace,project,client:cfg.instance});
 assert.match(result,matching?/VERIFIED/:/ACK.*not verified/i);
 assert.equal(h.posts.length,2);
 if(process.platform!=='win32')assert.equal(lstatSync(join(controlDir,'requests',trace+'.json')).mode&0o777,0o640);
});
test("hierarchy, dual conventions, public text and verbatim tool content",async t=>{
 const {emit,posts,spans}=await harness(t);
 emit("before_agent_start",{prompt:"explain this",systemPrompt:["lab","system"]});emit("agent_start");emit("turn_start");
 emit("message_start",{message:{role:"assistant"}});
 emit("message_end",{message:{role:"assistant",content:[{type:"text",text:"hello world"},{type:"thinking",thinking:"HIDDEN"},{type:"image",data:"IMAGE_CANARY"}],model:"my-model",provider:"lab",usage:{input:11,output:4,cacheRead:2,cacheWrite:3,cost:{total:1.1}}}});
 emit("tool_execution_start",{toolCallId:"1",toolName:"bash",args:{cmd:"print example",nested:{password:"BAD_PASS",authorization:"BAD_AUTH",api_key:"BAD_API"}}});
 emit("tool_execution_end",{toolCallId:"1",toolName:"bash",result:{content:[{type:"text",text:"tool output\nBearer BAD_BEARER\n"+token+"\n-----BEGIN PRIVATE KEY-----\nBAD_KEY\n-----END PRIVATE KEY-----\nhttps://user:BAD_URI@example.invalid\napi_key=BAD_TEXT"}],details:{extra:"BAD_EXTRA"}},isError:true});
 emit("turn_end");emit("agent_end");await emit("session_shutdown");
 assert.equal(posts[0].auth,"Bearer "+token);
 assert.doesNotMatch(posts.map(p=>p.body).join(""),/HIDDEN|IMAGE_CANARY/);
 const ss=spans(),by=n=>ss.find(s=>operation(s)===n),root=by("agent.run"),llm=by("llm.chat"),tool=by("tool.execute");
 assert.match(tool.a["input.value"],/BAD_PASS/);assert.match(tool.a["output.value"],/BAD_BEARER/);
 assert.equal(root.a["input.value"],"explain this");assert.equal(root.a["omp.system_prompt"],"lab\nsystem");
 assert.equal(llm.a["output.value"],"hello world");assert.equal(llm.a["omp.context.tokens"],legacy?"456":"16");
 assert.equal(llm.a["llm.token_count.total"],"20");assert.equal(llm.a["gen_ai.usage.input_tokens"],"16");
 assert.equal(llm.a["openinference.span.kind"],"LLM");assert.equal(tool.status.code,2);
 assert.match(tool.a["input.value"],/print example/);assert.match(tool.a["output.value"],/tool output/);
 assert.equal(tool.parentSpanId,by("agent.turn").spanId);assert.ok(ss.every(s=>s.traceId===root.traceId));
});
test('provider hook selects only system text, with no fabricated host IDs',async t=>{
 const {cfg,state}=installed(t);
 const {emit,posts,spans}=await harness(t,cfg,undefined,{sessionManager:undefined});
 for(let i=0;i<2;i++){
  await emit('session_switch');emit('agent_start');
  emit('before_provider_request',{payload:{system:'lab sys',headers:{secret:'NOEXPORT'},messages:[{role:'other',content:'NOEXPORT'}]}});
  emit('message_end',{message:answer()});emit('agent_end');
 }
 await emit('session_shutdown');
 const roots=spans().filter(s=>operation(s)==='agent.run');
 assert.equal(roots.length,2);
 assert.notEqual(roots[0].traceId,roots[1].traceId);
 for(const s of roots)assert.equal(s.a['omp.system_prompt'],'lab sys');
 for(const s of spans()){
  assert.match(s.traceId,/^(?!0{32}$)[a-f0-9]{32}$/);
  assert.match(s.spanId,/^(?!0{16}$)[a-f0-9]{16}$/);
  for(const key of ['session.id','gen_ai.conversation.id','gen_ai.agent.id','omp.entry.id'])assert.ok(!Object.hasOwn(s.a,key),key);
 }
 const rows=usageRows(state);
 const replies=spans().filter(s=>operation(s)==='llm.chat');
 assert.equal(rows.length,2);
 assert.equal(new Set(rows.map(row=>row.id)).size,2);
 for(const [i,row] of rows.entries()){
  assert.ok(row.id);
  for(const key of ['session','agentId','entryId','requestId','responseId'])assert.ok(!Object.hasOwn(row,key),key);
  assert.equal(row.trace,replies[i].traceId);
  assert.equal(row.spanId,replies[i].spanId);
 }
 assert.doesNotMatch(JSON.stringify(posts),/NOEXPORT/);
});

function usageRows(state){
 return readFileSync(join(state,'usage.jsonl'),'utf8').trim().split('\n').map(line=>JSON.parse(line));
}

test('the same provider response ID in separate OMP sessions does not collapse measured usage',async t=>{
 const {cfg,state}=installed(t);
 const h=await harness(t,cfg);
 const responseId='provider/shared:response-1',secondSession='other-session:fixture';
 const complete=(totalTokens,total)=>{
  h.emit('agent_start');sendAnswer(h,answer('stop',{responseId,usage:{totalTokens,cost:{total}}}));h.emit('agent_end');
 };
 complete(10,0.01);
 h.ctx.sessionManager={getSessionId:()=>secondSession};
 await h.emit('session_switch');complete(15,0.02);
 assert.match(await h.cmd('cost'),/0\.030000.*responses=2 tokens=25/);
 const exported=(await h.cmd('export')).match(/usage-export-[0-9a-f]+\.jsonl/)?.[0];
 assert.ok(exported);
 const rows=readFileSync(join(state,exported),'utf8').trim().split('\n').map(JSON.parse);
 assert.deepEqual(rows.map(row=>[row.session,row.id]),[[sessionId,responseId],[secondSession,responseId]]);
 assert.notEqual(rows[0].trace,rows[1].trace);
});

function points(h,name){
 return h.metrics().filter(m=>m.name===name).flatMap(m=>(m.sum??m.gauge).dataPoints);
}
function values(h,name){return points(h,name).map(p=>p.asDouble);}

test('completed provider responses correlate with native request metadata, without leaking headers or carrying IDs forward',async t=>{
 const {cfg,state}=installed(t);
 let persisted;
 const entryId='00000000000040008000000000000002';
 const h=await harness(t,cfg,undefined,{
  agent:{kind:'main',id:'Main@fixture',name:'main',depth:0},
  sessionManager:{getSessionId:()=>sessionId,getLeafId:()=>legacy?entryId:persisted?.id??'user',getEntry:id=>id===entryId?persisted:undefined},
 });
 const responseId='response/fixture:01',requestId='req@fixture:01';
 h.emit('agent_start');h.emit('turn_start');
 h.emit('before_provider_request',{payload:{system:'provider instructions'}});
 h.emit('after_provider_response',{status:200,requestId,headers:{'x-extra':'UNEXPORTED_HEADER'},metadata:{details:'UNEXPORTED_METADATA'}});
 h.emit('message_start',{message:{role:'assistant'}});
 sendAnswer(h,answer('stop',{
  timestamp:1500,provider:'openrouter',model:'configured/alias',responseId,upstreamProvider:'OpenAI',upstreamModel:'served-model',serviceTier:'priority',
  ttft:320,longestSilenceMs:1700,duration:2000,completedAt:Date.now(),
  providerRetries:[{at:Date.now()-480,attempt:1,status:429,delayMs:480,reason:'UNEXPORTED_RETRY_DETAIL'}],
  usage:{input:10,output:24,cacheRead:7,cacheWrite:0,reasoningTokens:3,contextTokens:750,totalTokens:41,cost:{total:0.12}},
 }));
 persisted={type:'message',id:entryId,message:answer('stop',{timestamp:1500,responseId,model:'configured/alias',provider:'openrouter'})};
 // Inspect the completed request before another turn supersedes it.
 const detail=await h.cmd('request');
 assert.ok(detail.includes(requestId));
 h.emit('turn_end');h.emit('turn_start');
 h.emit('before_provider_request',{payload:{}});
 h.emit('after_provider_response',{status:200,headers:{}});
 h.emit('message_start',{message:{role:'assistant'}});
 sendAnswer(h,answer());h.emit('turn_end');h.emit('agent_end');await h.state();
 const [first,second]=h.spans().filter(s=>operation(s)==='llm.chat');
 assert.equal(first.a['session.id'],sessionId);
 assert.equal(first.a['gen_ai.agent.id'],'Main@fixture');
 assert.equal(first.a['gen_ai.agent.name'],'main');
 assert.equal(first.a['omp.entry.id'],entryId);
 const expected={
  'gen_ai.response.id':responseId,'gen_ai.response.request_id':requestId,'gen_ai.request.model':'configured/alias',
  'gen_ai.response.model':'served-model','omp.gen_ai.response.upstream_provider':'OpenAI','gen_ai.response.service_tier':'priority',
 };
 for(const [key,value] of Object.entries(expected))assert.equal(first.a[key],value,key);
 assert.equal(Number(first.a['gen_ai.response.time_to_first_chunk']),0.32);
 assert.equal(Number(first.a['omp.stream.longest_silence_ms']),1700);
 assert.ok(!Object.hasOwn(second.a,'gen_ai.response.request_id'));
 const [row,next]=usageRows(state);
 assert.equal(row.trace,first.traceId);assert.equal(row.spanId,first.spanId);
 for(const [key,value] of Object.entries({id:responseId,responseId,requestId,session:sessionId,agentId:'Main@fixture',entryId,
  upstreamProvider:'OpenAI',upstreamModel:'served-model',serviceTier:'priority',ttftMs:320,longestSilenceMs:1700,
  providerRetries:1,retryDelayMs:480,reasoningTokens:3,contextTokens:750,usd:0.12}))assert.equal(row[key],value,key);
 assert.notEqual(next.id,row.id);assert.ok(!Object.hasOwn(next,'requestId'));
 for(const [metric,value] of Object.entries({'omp.llm.ttft_ms':320,'omp.llm.tokens_per_second':12,'omp.stream.longest_silence_ms':1700,
  'omp.provider.retries':1,'omp.retry.delay_ms':480,'omp.tokens.reasoning':3}))assert.deepEqual(values(h,metric),[value],metric);
 const [routed]=points(h,'omp.llm.ttft_ms');
 const dimensions=Object.fromEntries(routed.attributes.map(({key,value})=>[key,value.stringValue]));
 for(const [key,value] of Object.entries({'omp.upstream.provider':'OpenAI','omp.upstream.model':'served-model','omp.service_tier':'priority'})){
  assert.equal(dimensions[key],value,key);
 }
 const metricBodies=h.posts.filter(p=>p.url.endsWith('/metrics')).map(p=>p.body).join('');
 for(const opaqueId of [sessionId,entryId,responseId,requestId])assert.ok(!metricBodies.includes(opaqueId));
 assert.doesNotMatch(h.posts.map(p=>p.body).join('')+detail+JSON.stringify(row),/UNEXPORTED_/);
});

test('cache, fallback, spawn and tool failures emit their own signals',async t=>{
 const h=await harness(t);
 h.emit('agent_start');
 h.emit('retry_fallback_applied',{from:'openrouter/first',to:'anthropic/second',role:'task',reason:'UNEXPORTED_FALLBACK_REASON'});
 h.emit('retry_fallback_succeeded',{model:'anthropic/second',role:'task'});
 h.emit('tool_execution_start',{toolCallId:'native-task-submit-01',toolName:'task',args:{agent:'task'}});
 h.emit('before_subagent_spawn',{agent:'task',invocationKind:'task',modelRole:'task',patterns:['anthropic/second'],
  spawnKey:'spawn.01',parentToolCallId:'native-task-submit-01',itemIndex:0});
 h.emit('tool_execution_end',{toolCallId:'native-task-submit-01',toolName:'task',result:'synthetic failure',isError:true});
 sendAnswer(h,answer());h.emit('agent_end');
 h.emit('cache_warming_decision',{action:'warm',method:'prewarm',warmCost:0.2,missCost:1.5,compactCost:0.8,spentCost:0.6,continuationProbability:0.9});
 await h.state();
 for(const name of ['omp.fallbacks.applied','omp.fallbacks.succeeded','omp.agents.spawned','omp.tools.failed','omp.cache.decisions']){
  const series=h.metrics().filter(m=>m.name===name);
  assert.deepEqual(series.flatMap(m=>m.sum.dataPoints.map(p=>p.asDouble)),[1],name);
 }
 for(const [name,value] of Object.entries({'omp.cache.warm_cost_usd':0.2,'omp.cache.miss_cost_usd':1.5,'omp.cache.spent_usd':0.6})){
  const series=h.metrics().filter(m=>m.name===name);
  assert.deepEqual(series.flatMap(m=>m.gauge.dataPoints.map(p=>p.asDouble)),[value],name);
 }
 const labels=Object.fromEntries(points(h,'omp.cache.decisions')[0].attributes.map(a=>[a.key,a.value.stringValue]));
 assert.equal(labels['omp.cache.action'],'warm');assert.equal(labels['omp.cache.method'],'prewarm');
 assert.equal(h.spans().find(s=>s.name==='agent.spawn').a['omp.spawn.key'],'spawn.01');
 assert.doesNotMatch(h.posts.filter(p=>p.url.endsWith('/metrics')).map(p=>p.body).join(''),/native-task-submit-01|spawn\.01/);
});

test('native context and session usage snapshots do not inflate per-response spend',async t=>{
 const h=await harness(t,{},undefined,{
  sessionManager:{getSessionId:()=>sessionId,getUsageStatistics:()=>({cost:6.25,subagentCost:2.5,totalTokens:800})},
  getContextUsage:()=>({tokens:500,contextWindow:2048}),
  getContextBreakdown:async()=>({contextWindow:2048,usedTokens:512,autoCompactBufferTokens:256,freeTokens:1280,
   categories:[{id:'systemPrompt',label:'System prompt',tokens:128},{id:'messages',label:'Messages',tokens:384}]}),
 });
 h.emit('agent_start');sendAnswer(h,answer('stop',{usage:{input:10,output:15,totalTokens:25,cost:{total:0.1}}}));h.emit('agent_end');
 const detail=await h.cmd('context');await h.state();
 assert.match(detail,/2,?048/);assert.match(detail,/1,?280/);
 assert.deepEqual(h.metrics().filter(m=>m.name==='omp.session.cost_usd').flatMap(m=>m.gauge.dataPoints.map(p=>p.asDouble)),[6.25]);
 assert.deepEqual(h.metrics().filter(m=>m.name==='omp.session.subagent_cost_usd').flatMap(m=>m.gauge.dataPoints.map(p=>p.asDouble)),[2.5]);
 assert.deepEqual(values(h,'omp.cost.estimated_usd'),[0.1]);
 assert.ok(values(h,'omp.context.window_tokens').includes(2048));
 assert.ok(values(h,'omp.context.free_tokens').some(n=>n===1280||n===1548));
 assert.match(await h.cmd('usage'),/tokens=25.*usd=0\.100000000/);
});

const contextSnapshot={contextWindow:2048,usedTokens:512,freeTokens:1280,thresholdTokens:1792,autoCompactBufferTokens:256,
 categories:['systemPrompt','systemContext','systemTools','instructionFiles','skills','messages'].map((id,i)=>({id,label:id,tokens:i+1}))};
const snapshotMetrics=body=>JSON.parse(body).resourceMetrics?.[0].scopeMetrics[0].metrics.filter(m=>m.name.startsWith('omp.context.'))??[];
const nextTurn=()=>new Promise(resolve=>setImmediate(resolve));

test('one bounded context snapshot preserves dimensions, shared time and per-point ACKs',async t=>{
 const batches=[];
 const h=await harness(t,{},(_url,{body})=>{
  const metrics=snapshotMetrics(body);
  if(!metrics.length)return Response.json({});
  const ack=Promise.withResolvers();batches.push({metrics,ack});return ack.promise;
 },{getContextBreakdown:async()=>({...contextSnapshot,categories:[...contextSnapshot.categories,
  {id:'messages',tokens:999},{id:'unrecognized',tokens:999}]})});
 for(const rejectedDataPoints of ['2','12']){
  h.emit('agent_start');h.emit('agent_end');await nextTurn();
  // Release before asserting so a regression cannot leave shutdown waiting on the mock.
  for(const {ack} of batches)ack.resolve(Response.json({partialSuccess:{rejectedDataPoints}}));
  assert.equal(batches.length,1);
  const [{metrics}]=batches.splice(0);
  const data=metrics.flatMap(m=>m.gauge.dataPoints);
  assert.equal(data.length,11);
  assert.equal(new Set(data.map(p=>p.timeUnixNano)).size,1);
  const [category]=metrics.filter(m=>m.name==='omp.context.category_tokens');
  assert.deepEqual(category.gauge.dataPoints.map(p=>[p.attributes.find(a=>a.key==='omp.context.category').value.stringValue,p.asDouble]),
   [['systemPrompt',1],['systemContext',2],['systemTools',3],['instructionFiles',4],['skills',5],['messages',6]]);
  for(const m of metrics.filter(m=>m!==category))assert.ok(!m.gauge.dataPoints[0].attributes.some(a=>a.key==='omp.context.category'));
  assert.equal(metrics.find(m=>m.name==='omp.context.window_tokens').gauge.dataPoints[0].asDouble,2048);
  await h.state();
 }
 assert.equal(batches.length,0);
 assert.match(await h.state(),/metrics=12 .*metricDrops=2 .*unconfirmedMetrics=11 pending=0/);
});

test('full point backlog drops a snapshot atomically and does not replay after a central stop',async t=>{
 const {cfg,controlDir}=installed(t,undefined,true);
 const inflight=[];
 let delayed=true;
 t.after(()=>{delayed=false;for(const ack of inflight)ack.resolve(Response.json({}));});
 const h=await harness(t,cfg,(url,{signal})=>{
  if(!delayed||!url.pathname.endsWith('/metrics'))return Response.json({});
  const ack=Promise.withResolvers();inflight.push(ack);
  signal.addEventListener('abort',()=>ack.reject(signal.reason),{once:true});
  return ack.promise;
 },{getContextBreakdown:async()=>contextSnapshot});
 h.emit('agent_start');
 for(let i=0;i<1030;i++)h.emit('before_subagent_spawn',{agent:'fixture'});
 h.emit('agent_end');await nextTurn();
 assert.equal(inflight.length,slots);
 const marker=join(controlDir,'DISABLED');
 writeFileSync(marker,'disabled\n',{mode:0o600});
 inflight[0].resolve(Response.json({}));
 const status=await h.state();
 // 1030 launches, 2 terminal points and 11 context points. Only one ACK.
 assert.match(status,/off \(central stop\).*metrics=1 /);
 assert.match(status,new RegExp('metricDrops='+(1043-slots)+' .*unconfirmedMetrics='+(slots-1)+' pending=0'));
 assert.equal(h.posts.filter(p=>p.url.endsWith('/metrics')).length,slots);
 unlinkSync(marker);delayed=false;await h.cmd('on');
 h.emit('agent_start');h.emit('agent_end');await nextTurn();await h.state();
 assert.equal(h.posts.filter(p=>snapshotMetrics(p.body).length).length,1);
 assert.equal(values(h,'omp.agents.spawned').length,slots);
});

test('a queued context snapshot revalidates OMP authorization before sending',async t=>{
 const {cfg}=installed(t);
 let allowed=true, delayed=true;
 const inflight=[];
 t.after(()=>{delayed=false;for(const ack of inflight)ack.resolve(Response.json({}));});
 const h=await harness(t,{...cfg,approved:()=>allowed},(url,{signal})=>{
  if(!delayed||!url.pathname.endsWith('/metrics'))return Response.json({});
  const ack=Promise.withResolvers();inflight.push(ack);
  signal.addEventListener('abort',()=>ack.reject(signal.reason),{once:true});
  return ack.promise;
 },{getContextBreakdown:async()=>contextSnapshot});
 h.emit('agent_start');
 for(let i=0;i<8;i++)h.emit('before_subagent_spawn',{agent:'fixture'});
 h.emit('agent_end');await nextTurn();
 assert.equal(inflight.length,slots);
 allowed=false;delayed=false;
 for(const ack of inflight)ack.resolve(Response.json({}));
 assert.match(await h.state(),/metricDrops=11 .*unconfirmedMetrics=0 pending=0/);
 assert.equal(h.posts.filter(p=>snapshotMetrics(p.body).length).length,0);
 allowed=true;
 h.emit('agent_start');h.emit('agent_end');await nextTurn();await h.state();
 assert.equal(h.posts.filter(p=>snapshotMetrics(p.body).length).length,1);
});

test('context samples waiting on OMP are cancelled or denied when controls change',async t=>{
 const {cfg,controlDir}=installed(t,undefined,true);
 let detail=Promise.withResolvers(),allowed=true;
 const h=await harness(t,{...cfg,approved:()=>allowed},undefined,{getContextBreakdown:()=>detail.promise});
 h.emit('agent_start');h.emit('agent_end');
 await h.cmd('off');await h.cmd('on');
 detail.resolve(contextSnapshot);await nextTurn();
 assert.equal(h.posts.filter(p=>snapshotMetrics(p.body).length).length,0);
 detail=Promise.withResolvers();h.emit('agent_start');h.emit('agent_end');allowed=false;
 detail.resolve(contextSnapshot);await nextTurn();
 assert.equal(h.posts.filter(p=>snapshotMetrics(p.body).length).length,0);
 allowed=true;detail=Promise.withResolvers();h.emit('agent_start');h.emit('agent_end');
 writeFileSync(join(controlDir,'settings.json'),'{}\n',{mode:0o600});
 detail.resolve(contextSnapshot);await nextTurn();
 const status=await h.state();
 assert.match(status,/off \(central settings differ/);
 assert.equal(h.posts.filter(p=>snapshotMetrics(p.body).length).length,0);
});

test('interleaved subagent lifecycle cannot write the child reply into the main run',async t=>{
 const {cfg,state}=installed(t);
 const h=await harness(t,cfg,undefined,{agent:{kind:'main',id:'Main',name:'main',depth:0}});
 const childId='child-session:fixture';
 const child={...h.ctx,agent:{kind:'sub',id:'0-Explore',name:'explore',depth:1,parentId:'Main'},
  sessionManager:{getSessionId:()=>childId,getLeafId:()=> 'entry-child-01'}};
 h.emit('agent_start');
 await h.emit('session_start',{},child);
 h.emit('agent_start',{},child);
 h.emit('message_end',{message:answer('stop',{responseId:'rsp-child-01',content:'child exploration result'})},child);
 h.emit('agent_end',{},child);
 sendAnswer(h,answer('stop',{responseId:'rsp-parent-01',content:'main task result'}));h.emit('agent_end');await h.state();
 const roots=h.spans().filter(s=>operation(s)==='agent.run');
 const replies=h.spans().filter(s=>operation(s)==='llm.chat');
 assert.equal(roots.length,2);assert.equal(replies.length,2);
 const byAgent=id=>replies.find(s=>s.a['gen_ai.agent.id']===id);
 assert.equal(byAgent('Main').a['output.value'],'main task result');
 assert.equal(byAgent('Main').a['session.id'],sessionId);
 const result=byAgent('0-Explore');
 assert.equal(result.a['output.value'],'child exploration result');assert.equal(result.a['session.id'],legacy?childId:sessionId);
 assert.equal(result.a['gen_ai.conversation.id'],childId);
 assert.equal(result.a['gen_ai.agent.name'],'explore');assert.equal(result.a['omp.agent.parent_id'],'Main');
 assert.equal(result.a[legacy?'omp.entry.id':'omp.context.leaf_id'],'entry-child-01');
 if(!legacy){
  assert.equal(result.a['omp.entry.id'],undefined);
  assert.equal(result.name,'chat claude-lab');
  assert.equal(roots.find(s=>s.a['gen_ai.agent.id']==='0-Explore').name,'invoke_agent explore');
 }
 assert.notEqual(byAgent('Main').spanId,result.spanId);
 const rows=usageRows(state);
 const childRow=rows.find(row=>row.id==='rsp-child-01');
 assert.equal(childRow.session,childId);assert.equal(childRow.agentId,'0-Explore');assert.equal(childRow.parentAgentId,'Main');
 assert.equal(rows.find(row=>row.id==='rsp-parent-01').session,sessionId);
});
test("bounded batches and clipped long tool output",async t=>{
 const {emit,posts,spans}=await harness(t);emit("agent_start");
 for(let i=0,check=true;i<40;i++){
  emit("tool_execution_start",{toolCallId:i,args:{file:"x"}});emit("tool_execution_end",{toolCallId:i,result:"abc".repeat(48000)});
 }
 emit("agent_end");await emit("session_shutdown");
 assert.equal(spans().length,41);assert.ok(posts.every(p=>Buffer.byteLength(p.body)<800000));
 assert.equal(spans()[0].a["omp.truncated"],true);
});
for(const [name,respond] of [["offline",()=>{throw Error("offline")}],["login page",()=>new Response("HTML")],["partial rejection",()=>Response.json({partialSuccess:{rejectedSpans:"1"}})]])
 test(name+" is counted",async t=>{const {emit,state}=await harness(t,{},respond);emit("agent_start");emit("agent_end");await emit("session_shutdown");assert.match(await state(),name==="partial rejection"?/dropped=1/:/unconfirmedSpans=1/);});
test("manual check uses the same ID, valid JSON and fixed destination", async t=>{
 const h=await harness(t);
 assert.match(await h.probe(),/ACCEPTED workstation-wsl/);
 await h.probe();assert.equal(h.posts.length,2);
 const pid=h.spans()[0].traceId;assert.match(pid,/^[0-9a-f]{32}$/);
 const metric=JSON.parse(h.posts[1].body).resourceMetrics[0].scopeMetrics[0].metrics[0];
 assert.equal(metric.name,"lab.omp.transport.check");assert.equal(metric.gauge.dataPoints[0].attributes[0].value.stringValue,pid);
 assert.deepEqual(h.posts.map(p=>p.url),["https://otel.example.invalid/v1/traces","https://otel.example.invalid/v1/metrics"]);
 assert.match(await h.state(),/spans=1 metrics=1 queued=0 dropped=0 metricDrops=0/);
});
test("unknown token counts omitted and known total includes orchestration",async t=>{
 const h=await harness(t,{OMP_LAB_INSTANCE:"workstation-windows"});
 h.emit("agent_start");
 for(const tokensMissing of [true,false]){
  h.emit("message_end",{message:{role:"assistant",model:"my-model",provider:"local",content:"example",usage:{tokensMissing,input:10,output:5,cacheRead:2,cacheWrite:1,totalTokens:21,orchestration:{input:3},cost:{total:0.01}}}});
 }
 h.emit("agent_end");await h.emit("session_shutdown");
 const metrics=h.metrics();
 assert.equal(metrics.filter(v=>v.name==='omp.llm.responses').length,2);
 assert.equal(metrics.filter(v=>v.name==='omp.tokens.missing').length,1);
 assert.equal(metrics.filter(v=>v.name==='omp.cost.missing').length,1);
 assert.equal(metrics.filter(v=>v.name==='omp.cost.estimated_usd').length,1);
 const total=metrics.find(v=>v.name==="omp.tokens.total");
 assert.equal(total.sum.aggregationTemporality,1);assert.equal(total.sum.dataPoints[0].asDouble,21);
 assert.doesNotMatch(JSON.stringify(metrics),/example|session.id|password/);
 assert.equal(h.spans()[0].a["llm.token_count.total"],undefined);assert.equal(h.spans()[1].a["llm.token_count.total"],"21");
});
test("metric partial rejection is counted separately", async t=>{
 const h=await harness(t,{},()=>Response.json({partialSuccess:{rejectedDataPoints:"1"}}));
 assert.match(await h.probe(),/CHECK/);assert.match(await h.state(),/metricDrops=1/);
});

test("classifies timeout without retry or claiming loss and filters exception contents",async t=>{
 const h=await harness(t,{},(_url,opt)=>{
  assert.equal(opt.keepalive,false);
  throw new DOMException("PRIVATE_MARKER","TimeoutError");
 });
 await h.probe();const msg=await h.state();
 assert.equal(h.posts.length,2);
 assert.match(msg,/unconfirmedSpans=1 unconfirmedMetrics=1/);
 assert.match(msg,/request-timeout/);assert.doesNotMatch(msg,/PRIVATE_MARKER/);
});
test("judges metrics and trace acks independently", async t=>{
 const h=await harness(t,{},url=>url.pathname.endsWith('traces')?new Response("",{status:403}):Response.json({}));
 await h.probe();const msg=await h.state();
 assert.match(msg,/spans=0 metrics=1 queued=0 dropped=1 metricDrops=0/);
 assert.match(msg,/HTTP-403/);assert.match(msg,/unconfirmedSpans=0 unconfirmedMetrics=0/);
});
test("WSL pattern, partial storage with unknown acknowledgment",async t=>{
 let acknowledged=0,uncertain=0,check=true;
 const h=await harness(t,{},(url,opt)=>{
   if(check) return Response.json({});
   if(url.pathname.endsWith('metrics')){
     const metrics=JSON.parse(opt.body).resourceMetrics[0].scopeMetrics[0].metrics;
     const points=metrics.reduce((count,m)=>count+(m.gauge??m.sum).dataPoints.length,0);
     if(metrics.some(m=>m.name==='omp.tools')){acknowledged+=points;return Response.json({});}
     uncertain+=points;
   }
   throw Object.assign(new Error("not logged"),{code:"ECONNRESET"});
 });
 await h.cmd("test","validate");const [sample]=h.spans();h.posts.length=0;check=false;
 h.emit("before_agent_start",{systemPrompt:["x".repeat(145000)]});h.emit("agent_start");
 for(let j=0;j<2;j++){
   h.emit("turn_start");h.emit("message_end",{message:{role:"assistant",content:"ok",usage:{input:51,output:15,cacheRead:15570,cacheWrite:0,cost:{total:0.007236}}}});
   if(j===0){h.emit("tool_execution_start",{toolCallId:"1"});h.emit("tool_execution_end",{toolCallId:"1"});}
   h.emit("turn_end");
 }
 h.emit("agent_end");
 const msg=await h.state();
 assert.ok(acknowledged>0&&uncertain>0);
 assert.ok(msg.includes(`spans=1 metrics=${1+acknowledged} queued=0`));
 assert.ok(msg.includes(`unconfirmedSpans=6 unconfirmedMetrics=${uncertain} pending=0`));assert.match(msg,/request-ECONNRESET/);
 assert.match(msg,/fields=omp.system_prompt/);
 const validation=h.metrics().find(metric=>metric.name==='omp.llm.responses').sum.dataPoints[0].attributes;
 assert.equal(validation.find(a=>a.key==="step9.run_id").value.stringValue,sample.traceId);
 assert.equal(validation.find(a=>a.key==="step9.trace_id").value.stringValue,h.spans()[0].traceId);
});
test("normal launches do not send validation labels",async t=>{
 const h=await harness(t,{OMP_LAB_PROBE_ID:""});
 h.emit('agent_start');h.emit("message_end",{message:{role:'assistant',content:'ok'}});h.emit("agent_end");await h.state();
 assert.doesNotMatch(JSON.stringify(h.posts),/step9[.]/);
});
test("malformed HTTP 200 and upstream errors stay uncertain",async t=>{
 const h=await harness(t,{},url=>url.pathname.endsWith("metrics")?new Response("PRIVATE_MARKER",{status:502}):new Response("PRIVATE_MARKER",{headers:{"content-type":"application/json"}}));
 await h.probe();const msg=await h.state();
 assert.match(msg,/HTTP-502/);assert.match(msg,/HTTP-200-body-invalid-json/);
 assert.doesNotMatch(msg,/PRIVATE_MARKER/);assert.match(msg,/unconfirmedSpans=1 unconfirmedMetrics=1/);
});
test("outside approved launch no key or export",async t=>{
 const h=await harness(t,{approved:false});await h.cmd("on");await h.probe();
 h.emit("agent_start");h.emit("agent_end");await h.state();
 assert.equal(h.reads(),0);assert.equal(h.posts.length,0);
});
test("bad key blocks capture",async t=>{
 const h=await harness(t,{key:"bad"});assert.match(await h.state(),/off/);await h.probe();assert.equal(h.posts.length,0);
});
test("pause discards unsent work, remains off through branch, re-enable on request",async t=>{
 const h=await harness(t);h.emit("agent_start");h.emit("turn_start");h.emit("turn_end");
 await h.cmd("off");h.emit("agent_end");await h.emit("session_branch");await h.state();
 assert.equal(h.posts.length,0);await h.cmd("on");await h.probe();assert.equal(h.posts.length,2);
});
test("system hash and original units survive cap and UTF8 wire budget",async t=>{
 const h=await harness(t);
 for (const str of ["x".repeat(54000),"😎".repeat(90000),"\u0000".repeat(130000)]){
  h.emit("before_agent_start",{systemPrompt:str});h.emit("agent_start");h.emit("agent_end");await h.state();
  const a=h.spans().at(-1).a;
  assert.equal(a["omp.system_prompt_sha256"],createHash("sha256").update(str).digest("hex"));
  assert.equal(+a["omp.original_units.omp.system_prompt"],str.length);
  assert.ok(a["omp.system_prompt"].length<=131072);
  if(str.startsWith("x"))assert.equal(a["omp.truncated"],undefined);
  else assert.equal(a["omp.clipped.omp.system_prompt"],true);
 }
 assert.ok(h.posts.every(p=>Buffer.byteLength(p.body)<513000));
});
test("two agent runs match Windows usage and keep separate trace IDs",async t=>{
 const h=await harness(t,{instance:"workstation-windows"});await h.cmd("test","validate");
 for(const group of [[[22320,.179456],[22357,.0099396]],[[22424,.0100956]]]){
  h.emit("agent_start");
  for(const [totalTokens,total] of group){
    h.emit("turn_start");h.emit("message_start",{message:{role:"assistant"}});
    h.emit("message_end",{message:{role:"assistant",usage:{input:1,output:2,cacheRead:3,cacheWrite:0,totalTokens,cost:{total}}}});
    if(totalTokens===22320){h.emit("tool_execution_start",{toolCallId:1});h.emit("tool_execution_end",{toolCallId:1});}
    h.emit("turn_end");
  }
  h.emit("agent_end");
 }
 assert.match(await h.state(),/spans=10 metrics=\d+.*unconfirmedMetrics=0/);
 assert.equal(metricPoints(h.metrics(),'omp.llm.responses').length,3);
 assert.equal(metricPoints(h.metrics(),'omp.runs').length,2);
 assert.equal(metricPoints(h.metrics(),'omp.sessions').length,1);
 assert.match(await h.cmd("usage"),/tokens=67101 usd=0.199491200/);
 const roots=h.spans().filter(s=>operation(s)==='agent.run');
 assert.equal(roots.length,2);assert.equal(roots[0].a["session.id"],roots[1].a["session.id"]);
 assert.notEqual(roots[0].traceId,roots[1].traceId);
 const msg=await h.cmd('session');for(const r of roots)assert.ok(msg.includes(r.traceId));
 await h.emit("session_switch");assert.match(await h.cmd("usage"),/responses=0/);
});

function exactResources(posts,instance){
  const signals=new Set();
  for(const post of posts){
    const body=JSON.parse(post.body);
    const key=post.url.endsWith('/metrics')?'resourceMetrics':'resourceSpans';
    signals.add(key);
    const attrs=body[key][0].resource.attributes;
    assert.equal(attrs.length,8);
    const labels=Object.fromEntries(attrs.map(a=>[a.key,a.value.stringValue]));
    assert.deepEqual(labels,{'service.name':'omp','service.instance.id':instance,'openinference.project.name':'validation','user.id':'operator','host.name':'workstation','omp.runtime':instance.endsWith('wsl')?platform:'windows','omp.extension.version':pkg.version,'omp.config.revision':'example-1'});
  }
  assert.equal(signals.size,2);
}
for(const instance of ['workstation-wsl','workstation-windows']){
  test(instance+' exact resource labels on both probe payloads after async activation',async t=>{
    const h=await harness(t,{instance});await h.cmd("test","validate");exactResources(h.posts,instance);
  });
  test(instance+' exact resource labels for real run after pause/resume',async t=>{
    const h=await harness(t,{instance});
    await h.cmd('off');await h.cmd('on');
    h.emit('before_agent_start',{prompt:'marker '+token,systemPrompt:'x'.repeat(49000)});
    h.emit('agent_start');h.emit('turn_start');
    h.emit('message_end',{message:{role:'assistant',content:'protected '+token,usage:{totalTokens:15},provider:"omniroute",model:"example/model"}});
    h.emit('turn_end');h.emit('agent_end');await h.state();
    exactResources(h.posts,instance);
    assert.equal(h.spans().find(s=>operation(s)==='agent.run').a['input.value'],'marker '+token);
    assert.equal(h.spans().find(s=>operation(s)==='agent.run').a['omp.system_prompt'].length,49000);
  });
}
test("unsafe client cannot inject a resource label",async t=>{
 const h=await harness(t,{instance:'../unsafe-client'});
 assert.equal(h.reads(),0);assert.equal(h.posts.length,0);assert.deepEqual(Object.keys(h.events),[]);
});
test('resume keeps the exact OMP session ID, and a branch uses the new OMP ID',async t=>{
 const h=await harness(t);
 h.emit('agent_start');h.emit('agent_end');await h.emit('session_switch');
 h.emit('agent_start');h.emit('agent_end');
 const branchId='0b3dfeff-620a-40dc-bc79-31b4a2e00abc';
 h.ctx.sessionManager={getSessionId:()=>branchId};
 await h.emit('session_branch');h.emit('agent_start');h.emit('agent_end');await h.state();
 const rootIds=h.spans().filter(s=>operation(s)==='agent.run').map(s=>[s.a['session.id'],s.a['gen_ai.conversation.id']]);
 assert.deepEqual(rootIds,[[sessionId,sessionId],[sessionId,sessionId],[branchId,branchId]]);
});
test("throttled failure notice is sanitized",async t=>{
 const h=await harness(t,{},()=>{throw Error("PRIVATE")});await h.probe();
 assert.equal(h.notices.filter(x=>x.includes('/otel status')).length,1);assert.doesNotMatch(h.notices.join(''),/PRIVATE/);
});
test("ordinary metric dimensions carry client labels without trace or session labels",async t=>{
 const h=await harness(t,{project:"development"});h.emit("agent_start");h.emit("message_end",{message:{role:"assistant",usage:{input:4,output:6,totalTokens:10}}});h.emit("agent_end");await h.state();
 const body=h.posts.find(p=>p.url.endsWith("/metrics")).body;
 assert.doesNotMatch(body,/session.id|step9[.]|trace_id/);
 const p=JSON.parse(body).resourceMetrics[0].scopeMetrics[0].metrics[0].sum.dataPoints[0];
 const a=Object.fromEntries(p.attributes.map(x=>[x.key,x.value.stringValue]));
 assert.equal(a["user.id"],"operator");assert.equal(a["omp.project"],"development");assert.equal(a["omp.runtime"],platform);
});
test("component cost series stay separate from total and unknown values stay absent",async t=>{
 const h=await harness(t);
 h.emit("agent_start");
 h.emit("message_end",{message:{role:"assistant",usage:{totalTokens:10,cost:{total:0.14,input:0.10,output:0.03,cacheRead:0.01,cacheWrite:-1}}}});
 h.emit("agent_end");await h.state();
 const values=Object.fromEntries(h.metrics().filter(m=>m.name.startsWith('omp.cost.')&&m.sum).map(m=>[m.name,m.sum.dataPoints[0].asDouble]));
 assert.equal(values["omp.cost.estimated_usd"],0.14);
 assert.equal(values["omp.cost.cache_read_usd"],0.01);
 assert.equal(values["omp.cost.cache_write_usd"],undefined);
 assert.equal(h.spans().find(s=>operation(s)==='llm.chat').a["omp.cost.input_uncached_usd"],0.1);
 assert.match(await h.cmd("usage"),/usd=0.140000000/);
});
