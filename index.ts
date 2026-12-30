// SPDX-License-Identifier: AGPL-3.0-or-later
// Capture is disabled until the active OMP profile explicitly opts in.
import type { ExtensionAPI, ExtensionContext as Ctx, ExtensionEvent } from "@oh-my-pi/pi-coding-agent";
import { realpathSync, readSync, lstatSync, fstatSync, writeFileSync, renameSync, unlinkSync, readdirSync, linkSync, openSync, closeSync, fchmodSync, constants } from "node:fs";
import { resolve, join, dirname, isAbsolute } from "node:path";
import { tmpdir } from "node:os";
import { homedir } from "node:os";
import pkg from "./package.json" with { type: "json" };
import { createHash, randomBytes } from "node:crypto";
import { Buffer } from "node:buffer";
type Fields=Record<string,unknown>;
type Manager=Ctx["sessionManager"];
type Attr = Record<string,string|number|boolean>;
type Span = {traceId:string;spanId:string;parentSpanId?:string;name:string;kind:number;startTimeUnixNano:string;endTimeUnixNano?:string;attributes?:unknown[];status?:{code:number;message?:string}};
type Observation=(event:ExtensionEvent,ctx:Ctx)=>void;
type Receipt={state:JobState;source:JobSource;notify?:boolean;at:number;settledAtMs:number;durationMs:number;exitCode?:number|null;timedOut?:boolean|null};
type FailureEvidence={timedOut?:boolean;exitCode?:number;timeoutSeconds?:number};
type Ticket={hash:string;stamp:number;at:number;result?:Receipt;failure?:FailureEvidence|null};
type RunRef=Pick<Span,"traceId"|"spanId">&{session?:string;handoffs?:Set<Ticket>;answers?:AnswerInbox};
type AnswerProof={owner:string;hash:string;at:number};
type AnswerInbox={pending:Set<AnswerProof>;closed:boolean};
type AnswerStatus="wait"|"notification"|"cancelled"|"unconfirmed";
type TaskLaunch={call:string;state:"running"|"completed"|"cancelled"|"ambiguous"};
function answerBodies(content:unknown,jobs:Fields[],notification:boolean){
 const text=notification?content:Array.isArray(content)&&content.length===1&&content[0]?.type==="text"?content[0].text:undefined;
 if(typeof text!=="string"||text.length>reportLimit*8)return;
 if(notification){
  const end="\n</system-notice>";
  if(!text.startsWith("<system-notice>\n")||!text.endsWith(end))return;
  const body=text.slice(0,-end.length);
  if(jobs.length===1){
  const prefix="<system-notice>\nBackground job "+jobs[0].jobId+" has completed.\nResume your work using the result below.\n";
  if(body.startsWith(prefix))return [body.slice(prefix.length)];
  return;
  }
  const parts=body.split("\n── Job ",jobs.length+2);
  if(parts.length!==jobs.length+1||parts[0]!=="<system-notice>\n"+jobs.length+" background jobs have completed. Resume your work using the results below.\n")return;
  return jobs.map((j,i)=>{
  const block=parts[i+1],cut=block.indexOf("\n"),head=block.slice(0,cut);
  if(cut>0&&head.startsWith(j.jobId+" ")&&/^(?:\([^\r\n]*\) )?──$/.test(head.slice(String(j.jobId).length+1)))return block.slice(cut+1);
  });
 }
 const parts=text.split(/\n### (?=[^ \n]+ \[(?:bash|task|eval|extension)\] — )/,jobs.length+2);
 if(parts.length!==jobs.length+1||!parts[0].endsWith("## Completed ("+jobs.length+")\n"))return;
 return jobs.map((j,i)=>{
  const block=parts[i+1],body=j.resultText;
  if(typeof body!=="string"||body.length>reportLimit*3||
  !block.startsWith(j.id+" [task] — completed\n"))return;
  const wrap="\n```\n"+body+"\n```";
  const start=block.indexOf(wrap);
  if(start<0||start!==block.lastIndexOf(wrap))return;
  const label=block.slice(0,start);
  if(label.indexOf("\nDelivery:")!==label.lastIndexOf("\nDelivery:")||label.includes("\nDelivery: already delivered")||
  !/\nDelivery: [^\n]+$/.test(label))return;
  return body;
 });
}
function answerMatches(text:unknown,id:string,hash:string){
 if(typeof text!=="string"||text.length>reportLimit*3)return false;
 const prefix='<task-result id="'+id+'" ',open="\n<output>\n",end="\n</output>\n";
 const start=text.indexOf("<task-result "),body=text.indexOf(open),stop=text.indexOf(end);
 if(start!==0||start!==text.lastIndexOf("<task-result ")||!text.startsWith(prefix,start)||
  body<=start||body!==text.lastIndexOf(open)||
  stop<=body||stop!==text.lastIndexOf(end)||text.indexOf("</task-result>")<stop+end.length||
  text.indexOf("</task-result>")!==text.lastIndexOf("</task-result>"))return false;
 const header=text.slice(start,body);
 return /^[^\r\n<>]*>$/.test(header.slice(1))&&header.includes(' status="completed"')&&
  readDigest(text.slice(body+open.length,stop))===hash;
}
type JobSource="async"|"wait"|"cancel"|"bash"|"proc";
type JobState="completed"|"failed"|"cancelled";
type JobContext=Pick<Ctx,"sessionManager">&Partial<Pick<Ctx,"getAsyncJobSnapshot">>;
type ReloadLink={index:number;proof:string;traceId:string;spanId:string;at:number;entryId?:string;failure?:FailureEvidence|null};
type ReloadBatch={scope:string;at:number;offset:number;tail:string;links:ReloadLink[]};
type AgentStream={
 parallel:(count:number)=>void;owns:(ctx:Ctx)=>boolean;sampleFollow:()=>void;
 advisor:Observation;handoff:(message:WorkerReply,ctx:Ctx)=>{content:WorkerReply["content"]}|undefined;
 handlers:Record<string,Observation>;identify:(ctx:Ctx)=>void;close:(status:CaptureStatus,incomplete?:boolean)=>void;
 suspend:(ctx:Ctx)=>void;
 journal:(ctx:Ctx,baseline?:boolean,ranksOnly?:boolean,batch?:ReloadBatch)=>void;pollIdle:()=>void;pollRanks:()=>void;
 discard:(reload?:boolean)=>void;recent:string[];readonly agentId?:string;readonly agentKind?:string;readonly run?:RunRef;readonly sid?:string;
 readonly usage:Record<string,number>;readonly runCount:number;readonly lastRequest?:UsageEvent;
};
function objectFields(value:unknown):Fields{
 return value!==null&&typeof value==="object"?value as Fields:{};
}
const now=()=>(BigInt(Date.now())*1000000n).toString();
const version=pkg.version;
const num=(v:unknown)=>typeof v==="number" && Number.isFinite(v) && v>=0?v:undefined;
const secretId=/(?:^|[/:._-])(?:sk[-_]|gh[pousr]_|github_pat_|AKIA|ASIA|AIza[\w-]{20}|xox[baprs]-|eyJ[A-Za-z0-9_-]{8}|[a-fA-F0-9]{32,})(?:[\w.-]*)(?:$|[/:])/i;
const label=(v:unknown)=>typeof v==="string" && /^[a-zA-Z0-9][a-zA-Z0-9_.:/-]{0,99}$/.test(v) &&
 !/^(?:[a-z]:\/)|\/\/|(?:^|[/:])\.{1,2}(?:[/:]|$)/i.test(v) && !secretId.test(v)?v:undefined;
function readText(v:any,depth=0):string {
 if(typeof v==="string")return v;
 if(Array.isArray(v))return v.slice(0,256).flatMap(x=>typeof x==="string"?[x]:x?.type==="text"&&typeof x.text==="string"?[x.text]:[]).join("\n");
 if(depth<3&&v && typeof v==="object")return readText(v.content??v.text,depth+1);
 return "";
}
function liveNotice(m:Fields,sid:string,agent:string|undefined,advice:boolean){
 if(m.display!==true||m.excludeFromContext||m.attribution!=="agent"||
  !Number.isSafeInteger(m.timestamp)||!num(m.timestamp))return;
 const d=objectFields(m.details),ids=new Set<string>(),states:unknown[]=[];
 function batch(v:unknown):v is unknown[]{
  return Array.isArray(v)&&v.length>0&&v.length<=128&&Array.from(v).every(x=>x&&typeof x==="object");
 }
 let kind:string;
 switch(m.customType){
  case "async-result":{
  const source=objectFields(objectFields(d.meta).source);
  if(source.type!=="report"||source.value!=="background job delivery"||!batch(d.jobs))return;
  for(const job of d.jobs){
  const j=objectFields(job),id=hostId(j.jobId);
  if(!id||ids.has(id)||j.ownerId!==undefined&&j.ownerId!==agent||
  j.type!=="task"&&j.type!=="bash"&&j.type!=="eval"&&j.type!=="extension"||
  j.status!=="completed"&&j.status!=="failed"&&j.status!=="cancelled")return;
  ids.add(id);
  states.push([j.type,j.status,j.ownerId,j.id===undefined||j.id===id]);
  }
  kind="async_result";break;
  }
  case "async-notify":{
  if(!batch(d.reports))return;
  for(const report of d.reports){
  const r=objectFields(report),id=hostId(r.id);
  if(!id||r.type!=="bash"&&r.type!=="service"||typeof r.pattern!=="string"||
  r.owner!==undefined&&r.owner!==sid&&r.owner!==sid+"-advisor"||
  !Array.isArray(r.lines)||r.lines.length>4096||!Array.from(r.lines).every(line=>typeof line==="string")||
  r.omitted!==undefined&&(!Number.isSafeInteger(r.omitted)||num(r.omitted)===undefined)||
  typeof r.running!=="boolean"||typeof r.stopped!=="boolean")return;
  const key=r.type+":"+id;
  if(ids.has(key))return;
  ids.add(key);
  states.push([r.running,r.stopped,r.owner]);
  }
  kind="async_notify";break;
  }
  case "advisor":{
  if(!advice||!batch(d.notes)||!d.notes.every(v=>typeof objectFields(v).note==="string"))return;
  kind="advisor";break;
  }
  case "launch-completion":{
  if(!batch(d.daemons))return;
  for(const unit of d.daemons){
  const u=objectFields(unit),key=hostId(u.key);
  if(!key||u.state!=="exited"&&u.state!=="failed"||
  u.owner!==undefined&&u.owner!==sid&&u.owner!==sid+"-advisor")return;
  ids.add(key);
  }
  kind="launch_completion";break;
  }
  default:return;
 }
 let text=m.content;
 if(Array.isArray(text)&&kind==="async_result"&&text.length<=256&&text[0]?.type==="text"&&
  Array.from(text).slice(1).every(v=>v?.type==="image"))text=text[0].text;
 if(typeof text!=="string"||!text)return;
 return {kind,text,proof:digest(JSON.stringify([kind,[...ids],states,readDigest(text)])),
  key:digest(JSON.stringify([kind,m.timestamp,[...ids],kind==="async_result"?"":digest(text)]))};
}
type WireAttribute={key:string;value:{intValue:string}|{doubleValue:number}|{boolValue:boolean}|{stringValue:string}};
function attrs(a:Attr):WireAttribute[]{
 return Object.entries(a).map(([key,v])=>({key,value:typeof v==="number"?(Number.isSafeInteger(v)?{intValue:String(v)}:{doubleValue:v}):typeof v==="boolean"?{boolValue:v}:{stringValue:v}}));
}
type Limits={system:number;input:number;output:number;args:number;result:number};
type ClientConfig={
 schema:2;revision:string;identity:{user:string;device:string};project:string;validationProject:string;
 caps:Limits;retentionDays:number;budgets:{dailyUSD:number;monthlyUSD:number};
 phoenixOrigin:string;phoenixProjects?:Record<string,string>;promptVersion?:string;spotlightContent?:boolean;advisorUsage?:boolean;delegatedAnswerHandoff?:boolean;retryUnconfirmedTraces?:boolean;
};
type Installation={windows:boolean;instance:string;settingsFile:string;home:string;controlDir?:string};
type Settings=Installation & {
 enabled:boolean;project:string;caps:Limits;identity:ClientConfig["identity"];revision:string;
 reason:string;cwd:string;source:string;config?:ClientConfig;
};
const cleanId=(v:any)=>typeof v==="string"&&/^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,62}$/.test(v)&&!secretId.test(v);
const canon=(path:string)=> (realpathSync.native??realpathSync)(path);
function must(ok:unknown){if(!ok)throw Error("Invalid telemetry settings");}
function shape(o:any,keys:string[],optional:string[]=[]){
 must(o && typeof o==="object" && !Array.isArray(o) && keys.every(k=>Object.hasOwn(o,k))
  && Object.keys(o).every(k=>keys.includes(k)||optional.includes(k)));
}
function keyPath(path:string,win:boolean){
 const s=win?path.replaceAll("\\","/"):path;
 return (win||/^\/mnt\/[a-z](\/|$)/i.test(s)?s.toLowerCase():s).replace(/\/+$/,"")||"/";
}
function statOrMissing(path:string){
 try{return lstatSync(path);}catch(e:any){if(e?.code==="ENOENT"||e?.code==="ENOTDIR")return;throw e;}
}
export function parseSettings(source:string):ClientConfig {
 must(Buffer.byteLength(source)<=65536);
 const cfg:ClientConfig=JSON.parse(source.replace(/^\uFEFF/,""));
 const flags=["spotlightContent","advisorUsage","delegatedAnswerHandoff","retryUnconfirmedTraces"] as const;
 shape(cfg,["schema","revision","identity","project","validationProject","caps","retentionDays","budgets","phoenixOrigin"],
  ["promptVersion","phoenixProjects",...flags]);
 for(const key of flags){
  if(cfg[key]!==undefined)must(typeof cfg[key]==="boolean");
  else if(key!=="retryUnconfirmedTraces")cfg[key]=true;
 }
 must(cfg.schema===2&&cleanId(cfg.revision)&&cleanId(cfg.project)&&cleanId(cfg.validationProject)&&cfg.project!==cfg.validationProject);
 shape(cfg.identity,["user","device"]);
 must(cleanId(cfg.identity.user)&&cleanId(cfg.identity.device));
 shape(cfg.caps,["system","input","output","args","result"]);
 must(Object.values(cfg.caps).every(n=>Number.isInteger(n)&&n>=256&&n<=1048576));
 must(Number.isInteger(cfg.retentionDays)&&cfg.retentionDays>=1&&cfg.retentionDays<=365);
 shape(cfg.budgets,["dailyUSD","monthlyUSD"]);
 must(Object.values(cfg.budgets).every(n=>num(n)!==undefined));
 if(cfg.promptVersion!==undefined)must(cleanId(cfg.promptVersion));
 must(typeof cfg.phoenixOrigin==="string"&&/^https:\/\/(?:[a-zA-Z0-9.-]+|\[[a-fA-F0-9:]+\])(?::\d{1,5})?\/?$/.test(cfg.phoenixOrigin));
 cfg.phoenixOrigin=new URL(cfg.phoenixOrigin).origin;
 if(cfg.phoenixProjects!==undefined){
  shape(cfg.phoenixProjects,[],Object.keys(cfg.phoenixProjects??{}));
  must(Object.entries(cfg.phoenixProjects).every(([k,v])=>cleanId(k)&&typeof v==="string"&&/^(?:[1-9][0-9]{0,9}|UHJvamVjdD[A-Za-z0-9_-]{2,32}={0,2})$/.test(v)));
 }
 return cfg;
}
function emergency(base:Installation){return join(dirname(base.settingsFile),"DISABLED");}
function readSmall(path:string,max=65536,singleLink=false,uid?:number){
 const st=statOrMissing(path);
 if(!st)return;
 if(!st.isFile()||st.size>max)throw Error();
 const fd=openSync(path,constants.O_RDONLY|(constants.O_NOFOLLOW??0)|(constants.O_NONBLOCK??0));
 try{
  const opened=fstatSync(fd);
  if(!opened.isFile()||opened.dev!==st.dev||opened.ino!==st.ino||opened.size>max||(singleLink&&opened.nlink!==1))throw Error();
  if(uid!==undefined&&opened.uid!==uid)throw Error();
  const bytes=Buffer.allocUnsafe(opened.size+1);
  let offset=0;
  while(offset<bytes.length){
  const n=readSync(fd,bytes,offset,bytes.length-offset,null);
  if(!n)break;
  offset+=n;
  }
  if(offset!==opened.size)throw Error();
  return new TextDecoder("utf-8",{fatal:true,ignoreBOM:true}).decode(bytes.subarray(0,offset));
 }finally{closeSync(fd);}
}
function directory(path:string){
 if(!isAbsolute(path)||!lstatSync(path).isDirectory()||keyPath(resolve(path),process.platform==="win32")!==keyPath(canon(path),process.platform==="win32"))throw Error();
 return path;
}
function readSource(base:Installation){
 directory(dirname(base.settingsFile));
 const source=readSmall(base.settingsFile);
 if(source===undefined)throw Error();
 return source;
}
function control(base:Installation,source:string){
 if(base.controlDir===undefined)return "not configured";
 try{
  const dir=directory(base.controlDir);
  if(statOrMissing(join(dir,"DISABLED")))return "central stop";
  const shared=readSmall(join(dir,"settings.json"));
  if(shared===undefined&&statOrMissing(join(dir,"policy.json")))return "legacy central settings are unsupported";
  if(shared!==undefined&&shared!==source)return "central settings differ • synchronize and restart";
  return "ready";
 }catch{return "central control unavailable";}
}
const approvedControl=["ready","not configured"];
function validationDirectory(root:string,base:Installation){
 const key=keyPath(root,base.windows);
 const validation=keyPath(join(base.home,"otel-admin","omp-validation"),base.windows);
 return key===validation||key.startsWith(validation+"/");
}
export function resolveSettings(base:Installation,cwd:string,source=readSource(base)):Settings {
 const config=parseSettings(source), root=canon(cwd),test=validationDirectory(root,base);
 const cfg:Settings={...base,source,config,cwd:root,enabled:true,reason:test?"validation":"default",
  project:test?config.validationProject:config.project,caps:config.caps,identity:config.identity,revision:config.revision};
 const why=stopReason(cfg);
 if(why){cfg.reason=why;cfg.enabled=false;}
 return cfg;
}
function connection(dir:string){
 const root=directory(dir);
 const stat=lstatSync(root);
 if(process.platform!=="win32")must(stat.uid===process.getuid?.()&&!(stat.mode&0o077));
 const file=join(root,"connection.json");
 must(privateState(file));
 const raw=readSmall(file,8192,true);
 must(raw!==undefined);
 const value=JSON.parse(raw!.replace(/^\uFEFF/,""));
 shape(value,["capture","endpoint","instance","token"],["controlDir"]);
 must(value.capture==="full"&&cleanId(value.instance));
 must(typeof value.token==="string"&&/^[0-9a-f]{64}$/.test(value.token));
 must(typeof value.endpoint==="string"&&/^https:\/\/[a-zA-Z0-9.-]+(:[0-9]{1,5})?$/.test(value.endpoint));
 const url=new URL(value.endpoint);
 must(url.origin===value.endpoint&&!url.hostname.endsWith(".invalid"));
 if(value.controlDir!==undefined)directory(value.controlDir);
 return {instance:value.instance as string,origin:url.origin,key:value.token as string,
  controlDir:value.controlDir as string|undefined,stamp:createHash("sha256").update(raw!).digest("hex")};
}
function approved(ctx:Ctx,_cfg:Settings){
 return !!ctx?.agent?.kind&&!!ctx.cwd&&isAbsolute(ctx.cwd)&&process.env.NODE_TLS_REJECT_UNAUTHORIZED!=="0";
}
function stopReason(base:Installation & {source:string}){
 const central=control(base,base.source);
 if(!approvedControl.includes(central))return central;
 if(!base.settingsFile)return;
 if(statOrMissing(emergency(base)))return "persistent disable";
 if(statOrMissing(join(dirname(base.settingsFile),"transaction.json")))return "unfinished settings update";
}
function denial(cfg:Settings){
 try{
  const why=stopReason(cfg);
  if(why)return why;
  if(cfg.enabled===false)return cfg.reason;
  if(cfg.settingsFile&&readSource(cfg)!==cfg.source)return "installed settings changed • restart OMP";
 }catch{return "installed settings unavailable";}
}
const day=86400000, usageMaxBytes=16*1024*1024, usageMaxRows=50000;
const hexId=(v:unknown):v is string=>typeof v==="string"&&/^[0-9a-f]{32}$/.test(v)&&!/^0+$/.test(v);
function hostId(value:unknown){
 if(typeof value!=="string"||!/^[a-zA-Z0-9][a-zA-Z0-9_.:/@+~-]{0,255}$/.test(value)||
  /\/\/|(?:^|[/:])\.{1,2}(?:[/:]|$)|^(?:sk[-_]|gh[pousr]_|github_pat_|AKIA|ASIA|AIza|xox[baprs]-)/i.test(value))return;
 return value;
}
function toolId(value:unknown){
 if(typeof value!=="string")return;
 const parts=value.split("|");
 if(parts.length<=2&&parts.every(part=>hostId(part)))return value;
}
type WorkerReply=Extract<ExtensionEvent,{type:"assistant_message"}>["message"];
type ReportMark={timestamp:number;hash:string;manager:WeakRef<JobContext["sessionManager"]>};
type HandoffPlan={trigger:"match_and_result"|"result";status:"preserved"|"already_present"|"disabled"|"over_limit";prior:string;timestamp:number;hash:string;offset:number};
const reportLimit=32768;
function plainReport(m:Fields){
 if(m.role!=="assistant"||m.stopReason!=="stop"||!Array.isArray(m.content)||m.content.length>32)return;
 let text:string|undefined;
 for(const block of m.content){
  if(block?.type==="thinking")continue;
  if(block?.type!=="text"||text!==undefined||typeof block.text!=="string")return;
  text=block.text;
 }
 if(!text||text.length>reportLimit||!text.trim()||/^\s*(?:[\[{]|\x60{3}(?:json|yaml)\b)/i.test(text))return;
 return text;
}
function bashId(job:Fields,owner:string|undefined){
 if(job.ownerId!==undefined&&job.ownerId!==owner)return;
 const id=hostId(job.jobId);
 if(id&&job.type==="bash"&&(job.id===undefined||job.id===id))return id;
}
function containsReport(text:string,prior:string){
 const word=/[\p{L}\p{N}_]/u;
 for(let i=text.indexOf(prior);i>=0;i=text.indexOf(prior,i+1)){
  const end=i+prior.length;
  if(i&&word.test(text[i-1])&&word.test(prior[0]))continue;
  if(end<text.length&&word.test(text[end])&&word.test(prior[prior.length-1]))continue;
  return true;
 }
 return false;
}
function earlierReport(manager:JobContext["sessionManager"],previous:ReportMark,owner:string,sid:string,seen:string[]){
 function proof(e:{timestamp:string}){
  return liveNotice({...e,timestamp:Date.parse(e.timestamp)},sid,owner,false)?.proof;
 }
 let matchPending=false;
 if(manager!==previous.manager.deref())return;
 let id=hostId(manager.getLeafId()),prior:{id:string;text:string}|undefined;
 const jobs=new Map<string,{status:string;call?:string}>();
 for(let i=0;id&&i<48;i++){
  const e=manager.getEntry(id);
  if(!e||e.id!==id)return;
  id=hostId(e.parentId);
  if(e.type==="model_usage"||e.type==="custom"&&["spotlight:shape","spotlight:find"].includes(e.customType))continue;
  if(e.type==="custom"&&e.customType==="date-cwd-reminder"){
  const d=objectFields(e.data);
  if((d.placement==="prefix"||d.placement==="control")&&
  [d.conversation,d.turn,d.reminder].every(v=>typeof v==="string"&&v))continue;
  return;
  }
  if(e.type==="custom_message"&&e.customType==="async-result"&&!prior&&!jobs.size){
  if(seen.length>2||seen.length&&proof(e)!==seen.at(-1))return;
  matchPending=seen.length===2;
  const batch=objectFields(e.details).jobs;
  if(!Array.isArray(batch)||!batch.length||batch.length>8)return;
  for(const row of batch){
  const key=bashId(objectFields(row),owner);
  if(!key||jobs.has(key)||(row.status!=="completed"&&row.status!=="failed"))return;
  jobs.set(key,{status:row.status});
  }
  continue;
  }
  if(!jobs.size)return;
  if(matchPending){
  if(e.type!=="custom_message"||e.customType!=="async-notify"||proof(e)!==seen[0])return;
  const reports=objectFields(e.details).reports;
  if(!Array.isArray(reports)||reports.some(r=>r.type!=="bash"||r.running||
  r.owner!==undefined&&r.owner!==sid||!jobs.has(r.id)))return;
  matchPending=false;
  continue;
  }
  if(e.type==="custom"&&e.customType==="job_result"){
  const data=objectFields(e.data),result=objectFields(data.result),job=objectFields(objectFields(result.details).async);
  const match=jobs.get(bashId(job,owner)??""),call=toolId(data.toolCallId);
  if(!match||match.call||!call||data.toolName!=="bash"||job.state!==match.status||!Array.isArray(result.content))return;
  match.call=call;
  continue;
  }
  if(e.type!=="message")return;
  const m=e.message;
  if(!prior){
  const text=plainReport(objectFields(m));
  if(!text||m.timestamp!==previous.timestamp||readDigest(text)!==previous.hash)return;
  prior={id:e.id,text};
  continue;
  }
  if(m.role!=="toolResult"||m.toolName!=="bash"||m.isError)return;
  const job=objectFields(objectFields(m.details).async),key=bashId(job,owner);
  const call=key&&jobs.get(key)?.call;
  if(!key||!call||call!==m.toolCallId||job.state!=="running")return;
  jobs.delete(key);
  if(!jobs.size)return prior;
 }
}
function attributesForIds(ids:Record<string,string|undefined>):Attr{
 const result:Attr={};
 for(const [key,value] of Object.entries(ids))if(value!==undefined)result[key]=value;
 return result;
}
const nonzeroExit=(code:unknown):code is number=>typeof code==="number"&&Number.isSafeInteger(code)&&code>0&&code<=255;
function evalExit(details:Fields){
 const cells=details.cells;
 if(details.isError!==true||details.async!==undefined||details.aborted||details.cancelled||
  details.language!=="js"&&details.language!=="python"||
  !Array.isArray(cells)||cells.length!==1)return;
 const cell=objectFields(cells[0]),exit=cell.exitCode;
 if(cell.status==="error"&&!cell.aborted&&!cell.cancelled&&nonzeroExit(exit))return {language:details.language,exit};
}
function intercepted(a:Attr,result:Fields){
 const input=a["input.value"],parts=result.content;
 if(a["omp.truncated"]||typeof input!=="string"||!input.startsWith("{")||
  result.isError===false||!Array.isArray(parts)||parts.length!==1||parts[0]?.type!=="text")return;
 const text=parts[0].text,cmd=JSON.parse(input).command;
 if(typeof cmd!=="string"||!cmd.trim()||typeof text!=="string")return;
 const prefix='Tool "bash" is blocked by tool policy.\nReason: Use the \x60',suffix="\n\nOriginal command: "+cmd;
 if(!text.startsWith(prefix)||!text.endsWith(suffix)||text.length>prefix.length+suffix.length+256)return;
 const reason=text.slice(prefix.length,-suffix.length);
 const edit=". It provides diff preview and fuzzy matching.";
 for(const [tool,rule] of [
  ["read","cat/head/tail. It provides better context and handles binary files."],
  ["grep","grep/rg. It respects .gitignore and provides structured output."],
  ["glob","find/fd. It respects .gitignore and is faster for glob patterns."],
  ["edit","sed -i"+edit],["edit","perl -i"+edit],["edit","awk -i inplace"+edit],
  ["write","echo/cat redirection. It handles encoding and provides confirmation. \x60write\x60 replaces the whole file; to append to an existing file, use \x60edit\x60 to insert after its last line."]
 ])if(reason===tool+"\x60 tool instead of "+rule)return tool;
}
function foregroundFailure(raw:unknown){
 const d=objectFields(raw),code=d.exitCode,j=objectFields(d.async);
 const evidence=(bucket:string,cause="unknown")=>({"omp.bash.evidence":bucket,"omp.tool.failure_cause":cause});
 if(raw!=null&&(typeof raw!=="object"||Array.isArray(raw)))return evidence("unsupported");
 if(!Object.keys(d).length)return evidence("missing","missing_details");
 if(code!==undefined&&code!==0&&!nonzeroExit(code)||
  d.timedOut!==undefined&&typeof d.timedOut!=="boolean"||
  d.timeoutDisabled!==undefined&&typeof d.timeoutDisabled!=="boolean"||
  d.async!==undefined&&(j.type!=="bash"||typeof j.state!=="string"||!["completed","failed","running","cancelled"].includes(j.state)))
  return evidence("unsupported");
 const cancelled=j.state==="cancelled",timeout=d.timedOut===true;
 if(j.state==="running"||j.state==="completed"||timeout&&d.timeoutDisabled===true||cancelled&&(timeout||nonzeroExit(code)))
  return evidence("contradictory");
 if(timeout||nonzeroExit(code)||cancelled)return evidence("reported",timeout?"timeout":cancelled?"cancelled":"nonzero_exit");
 return evidence(["exitCode","timedOut","async","wallTimeMs","wallTimeNoticeEmitted","timeoutSeconds","timeoutDisabled",
  "requestedTimeoutSeconds","meta","service","trace","outputIncomplete","backgroundJobs","spotlight"].some(k=>k in d)?
  "insufficient":"unsupported");
}
function cachePrice(usage:unknown,model:unknown){
 const u=objectFields(usage),cost=objectFields(u.cost),card=objectFields(model),rates=objectFields(card.cost);
 const keys=["input","output","cacheRead","cacheWrite"];
 const total=num(cost.total),input=num(u.input);
 const same=(a:number,b:number)=>a===b||Math.abs(a-b)<=Math.max(a,b)*1e-8;
 if(total===undefined||!input||!keys.every(k=>Number.isSafeInteger(num(u[k]))&&num(cost[k])!==undefined&&
  (u[k]!==0||cost[k]===0))||!same(total,keys.reduce((s,k)=>s+Number(cost[k]),0)))return "unknown";
 const direct=!rates.timeBased&&!rates.longContext&&keys.every(k=>num(rates[k])!==undefined&&
  same(Number(rates[k])*Number(u[k])/1e6,Number(cost[k])));
 if(!total)return direct&&card.pricingStatus==="free"&&keys.every(k=>rates[k]===0)?"free":"unknown";
 if(!cost.input)return "unknown";
 if(cost.output||cost.cacheRead||cost.cacheWrite)return "components";
 return direct?"model":"input_only";
}
const priceEvidence=(value:unknown)=>num(value)===undefined?"missing":value===0?"ambiguous_zero":"positive";
const journalKinds:Record<string,true>={model_usage:true,"spotlight:shape":true,"spotlight:find":true,"shake-delta-v1":true,
 tool_approval_requested:true,tool_approval_resolved:true,model_change:true,thinking_level_change:true};
const rawCut=(sp:Fields)=>sp.tool==="read"&&Array.isArray(sp.steps)&&sp.steps.length===1&&sp.steps[0]==="raw-truncated";
function inputBand(n:number|undefined){
 return n===undefined||!Number.isSafeInteger(n)?"unknown":n<=1024?"small":n<=4096?"medium":n<=16384?"large":"very_large";
}
function spotlightResult(sp:Fields){
 const plain=num(sp.plainTokens),out=num(sp.outTokens);
 if(plain===undefined||out===undefined)return;
 const outcome=sp.holdout===true?"held_out":sp.gated===true?"gated":
  (typeof sp.savedTokens==="number"&&Number.isFinite(sp.savedTokens)&&sp.savedTokens!==0||
  !!objectFields(sp.original).url&&sp.cappedTokens===undefined)?"applied":"unchanged";
 const delivered=outcome==="applied"?out:plain,saved=plain-delivered;
 const dims={"omp.spotlight.outcome":outcome,"omp.spotlight.arm":rawCut(sp)?"raw":sp.scoreFree===true?"score_free":"spotlight"};
 const steps=Array.isArray(sp.steps)?sp.steps.slice(0,8).map(label).filter(Boolean).join(","):"";
 const span:Attr={...dims,"omp.spotlight.plain_tokens":plain,"omp.spotlight.out_tokens":out,
  "omp.spotlight.delivered_tokens":delivered,"omp.spotlight.saved_tokens":saved};
 if(outcome==="held_out"||outcome==="gated")span["omp.spotlight.potential_tokens"]=plain-out;
 for(const field of ["inChars","outChars","plainChars","cappedTokens"]){
  const v=num(sp[field]);if(v!==undefined)span["omp.spotlight."+field]=v;
 }
 const read=num(sp.inTokens);
 if(read!==undefined)span["omp.spotlight.in_tokens"]=read;
 if(steps)span["omp.spotlight.steps"]=steps;
 return {dims,span,outcome,metrics:{"omp.spotlight.results":1,"omp.spotlight.plain_tokens":plain,
  "omp.spotlight.delivered_tokens":delivered,"omp.spotlight.source_tokens":read,
  "omp.spotlight.paired_plain_tokens":plain,"omp.spotlight.capped":num(sp.cappedTokens)===undefined?undefined:1,
  "omp.spotlight.out_tokens":outcome==="unchanged"?undefined:out}};
}
type SpillSession={
 file:string;sid:string;agent:string;depth:number;dir:string;scope:string;owner:string;project:string;
 activeRun?:RunRef;
 local:NonNullable<Ctx["localProtocolOptions"]>;
 members:Map<string,SpillSession>;parent?:SpillSession;
};
type SpillRegistry=WeakMap<object,Map<string,SpillSession>>;
const spillProtocol="v1",spillReaders=[spillProtocol,"3.0.11","3.0.10","3.0.9","3.0.8"];
function sharedRegistry<T>(key:string,create:boolean):WeakMap<object,T>|undefined{
 const slot=Symbol.for("@actu4l-human/omp-observability/"+key);
 const d=Object.getOwnPropertyDescriptor(globalThis,slot);
 if(!d){
  if(!create)return;
  const registry=Object.freeze(new WeakMap<object,T>());
  Object.defineProperty(globalThis,slot,{value:registry});
  return registry;
 }
 if(d.configurable||d.writable||d.enumerable||!(d.value instanceof WeakMap)||
  Object.getPrototypeOf(d.value)!==WeakMap.prototype||!Object.isFrozen(d.value)||Reflect.ownKeys(d.value).length)return;
 return d.value as WeakMap<object,T>;
}
function spillRegistry(protocol=spillProtocol):SpillRegistry|undefined{
 return sharedRegistry("spills/"+protocol,protocol===spillProtocol);
}
function spillMembers(artifacts:object){
 let members:Map<string,SpillSession>|undefined;
 for(const protocol of spillReaders){
  const current=spillRegistry(protocol)?.get(artifacts);
  if(!current?.size)continue;
  if(members||!(current instanceof Map))return;
  members=current;
 }
 return members;
}
function liveBranch(session:SpillSession){
 let current=session;
 while(current.members===session.members&&current.members.get(current.file)===current&&
  current.local===session.local&&current.owner===session.owner&&current.scope===session.scope&&
  current.project===session.project&&current.dir===session.dir){
  if(!current.parent)return current.depth===0&&current.sid===session.owner&&current.file===current.dir+".jsonl";
  if(!Number.isSafeInteger(current.depth)||current.depth<1||current.parent.depth!==current.depth-1)return false;
  current=current.parent;
 }
 return false;
}
function spillLink(ctx:Ctx,scope:string){
 try{
  const m=ctx.sessionManager,local=ctx.localProtocolOptions,agent=hostId(ctx.agent?.id),depth=ctx.agent?.depth;
  const sid=hostId(m.getSessionId());
  if(!sid||!agent||!Number.isSafeInteger(depth)||!local)return;
  const file=m.getSessionFile?.(),dir=m.getArtifactsDir?.(),owner=hostId(local.getSessionId?.());
  if(!owner||!file||!dir||local.getArtifactsDir?.()!==dir)return;
  const artifacts=m.getArtifactManager?.();
  if(!artifacts||artifacts.sessionDir!==dir)return;
  const spillSessions=spillRegistry();if(!spillSessions)return;
  let members=spillMembers(artifacts),parent:SpillSession|undefined;
  if(ctx.agent.kind==="main"&&depth===0&&owner===sid&&file===dir+".jsonl"){
  members=new Map<string,SpillSession>();
  }else{
  const header=m.getHeader?.(),ref=header?.parentSession;
  if(ctx.agent.kind!=="sub"||header?.forkTrigger!=="task"||!ref||!members||owner===sid)return;
  parent=members.get(ref);
  if(!parent||parent.members!==members||parent.file!==ref||parent.owner!==owner||parent.agent!==ctx.agent.parentId||parent.depth+1!==depth||parent.sid===sid||
  parent.local!==local||parent.dir!==dir||parent.scope!==scope||members.has(file)||!liveBranch(parent))return;
  }
  return {artifacts,spillSessions,proof:{file,sid,agent,depth,dir,scope,owner,local,members,parent}};
 }catch{return;}
}
function linkSpills(ctx:Ctx,sid:string|undefined,scope:string,project:string):SpillSession|undefined{
 const link=spillLink(ctx,scope);
 if(!link||link.proof.sid!==sid)return;
 const {proof,spillSessions,artifacts}=link;
 if(proof.parent&&proof.parent.project!==project)return;
 const session={...proof,project};
 if(!proof.parent)spillSessions.set(artifacts,session.members);
 session.members.set(session.file,session);
 return session;
}
function unlinkSpills(session?:SpillSession){
 if(session&&session.members.get(session.file)===session)session.members.delete(session.file);
}
function delegatedRoot(ctx:Ctx,session:SpillSession|undefined,sid:string,dir:string,owner:unknown,root:string){
 const m=ctx.sessionManager,artifacts=m.getArtifactManager?.();
 if(!session?.parent||session.owner!==owner||session.sid!==sid||session.dir!==dir||session.local!==ctx.localProtocolOptions||
  !artifacts||artifacts.dir!==root||artifacts.sessionDir!==dir||spillMembers(artifacts)!==session.members||
  ctx.agent.kind!=="sub"||ctx.agent.id!==session.agent||ctx.agent.depth!==session.depth||
  ctx.agent.parentId!==session.parent.agent||m.getSessionFile?.()!==session.file||
  m.getHeader?.()?.parentSession!==session.parent.file||m.getHeader?.()?.forkTrigger!=="task")return false;
 return liveBranch(session);
}
type SpillResult={text?:string;reason?:"no_reference"|"invalid_reference"|"session_mismatch"|"unverified_delegation"|"artifact_unavailable"};
function comparisonOwner(ctx:Ctx,sid:string|undefined,session?:SpillSession):{
 dir:string;root:string;short:boolean
}|{reason:NonNullable<SpillResult["reason"]>}{
 try{
  const manager=ctx.sessionManager,local=ctx.localProtocolOptions;
  if(!sid||manager.getSessionId()!==sid)return {reason:"session_mismatch"};
  const dir=manager.getArtifactsDir?.()??local?.getArtifactsDir?.();
  if(!dir||local?.getArtifactsDir&&local.getArtifactsDir()!==dir)return {reason:"session_mismatch"};
  const owner=local?.getSessionId?hostId(local.getSessionId()):sid;
  if(!owner)return {reason:"session_mismatch"};
  const delegated=owner!==sid||!!session?.parent||
  (ctx.agent?.kind==="sub"&&manager.getSessionFile?.()!==dir+".jsonl");
  const candidate=join(dir,"local"),short=process.platform==="win32"&&candidate.length>=180;
  const root=short?join(tmpdir(),"omp-local",owner.replace(/[^a-zA-Z0-9_.-]/g,"_")):candidate;
  if(delegated&&!delegatedRoot(ctx,session,sid,dir,owner,root))return {reason:"unverified_delegation"};
  return {dir,root,short};
 }catch{return {reason:"artifact_unavailable"};}
}
function spotlightSpill(ctx:Ctx,sid:string|undefined,url:unknown,session?:SpillSession):SpillResult{
 if(url==null)return {reason:"no_reference"};
 if(typeof url!=="string"||!/^local:\/\/(?:0|[1-9]\d{0,9})\.log$/.test(url))return {reason:"invalid_reference"};
 const scope=comparisonOwner(ctx,sid,session);
 if("reason" in scope)return scope;
 try{
  const {dir,short,root}=scope;
  directory(dir);
  if(short)directory(join(tmpdir(),"omp-local"));
  const path=join(directory(root),url.slice(8));
  const text=readSmall(path,4*1024*1024,true,process.getuid?.());
  return text===undefined?{reason:"artifact_unavailable"}:{text};
 }catch{return {reason:"artifact_unavailable"};}
}
function readIdentity(cwd:string,path:string,selector=false){
 const file=selector?path.replace(/(?::raw)?(?::L?\d+(?:(?:\.\.|[-+])L?\d*)?)?(?::raw)?$/i,""):path;
 return digest(!file||file.replace(/^[a-z]:[\\/]/i,"").includes(":")||/[;,\r\n]/.test(file)?path:resolve(cwd,file));
}
type Bounds={first:number;last:number};
function readBounds(details:Fields,sp:Fields):Bounds|undefined{
 const display=objectFields(details.displayContent),rows=display.lineNumbers;
 const page=objectFields(objectFields(objectFields(details.meta).truncation).shownRange);
 const original=objectFields(sp.original),lines=num(original.lines);
 if(original.windows!==undefined||details.displayReadTargets!==undefined)return;
 let result:Bounds|undefined;
 function agree(first:unknown,last:unknown){
  if(typeof first!=="number"||typeof last!=="number"||!Number.isSafeInteger(first)||first<1||
  !Number.isSafeInteger(last)||last<first||result&&(result.first!==first||result.last!==last))return false;
  result={first,last};return true;
 }
 if(rows!==undefined&&(!Array.isArray(rows)||!rows.length||rows.length>5000||
  !agree(display.startLine,rows.at(-1))||rows.some((n,i)=>n!==rows[0]+i)||rows[0]!==display.startLine))return;
 if((page.start!==undefined||page.end!==undefined)&&!agree(page.start,page.end))return;
 if(original.start!==undefined&&lines!==undefined&&!agree(original.start,Number(original.start)+lines-1))return;
 return result;
}
type RawTarget={file:string;selector:string;first:number;last?:number;skill?:boolean;local?:boolean;snapshot?:string;
 joined?:number;priorRows?:number;ranges?:Bounds[];canonical?:string;folded?:boolean;inputMismatch?:boolean};
function rawReadTarget(path:string):RawTarget|undefined{
 const input=path.trim();
 if(input.includes(",")){
  const list=/^([^;,\r\n]+?):((?:raw:)?L?\d[^;\r\n]*)$/i.exec(input);
  if(!list||list[2].length>1024||list[1].replace(/^[a-z]:[\\/]/i,"").includes(":"))return;
  const [,file,selector]=list,ranges:Bounds[]=[];
  const chunks:string[]=[];
  const folded=/,:|\d:\d/.test(selector);
  let listText=selector,canonical="";
  if(folded){
  const pre=/^raw:/i.test(selector),post=/:raw$/i.test(selector);
  if(pre===post)return;
  listText=selector.slice(pre?4:0,post?-4:undefined).replace(/,:/g,",")
  .replace(/(^|,)(\d+):(?=\d+(?:,|$))/g,"$1$2-");
  if(listText.includes(":"))return;
  canonical=pre?selector.slice(0,4)+listText:listText+selector.slice(-4);
  }
  let end=0,joined=0,priorRows=0,raw=folded;
  for(const span of listText.split(",")){
  const pair=/^(raw:)?(L?([1-9]\d{0,8})(?:(\.\.|[-+])L?([1-9]\d{0,8}))?)(:raw)?$/i.exec(span);
  if(!pair||pair[1]&&pair[6])return;
  const first=Number(pair[3]),rhs=Number(pair[5]);
  const last=!pair[4]?first:pair[4]==="+"?first+rhs-1:rhs;
  if(first<=end+(end?1:0)||last<first)return;
  raw||=!!(pair[1]||pair[6]);
  chunks.push(pair[2]);
  priorRows=joined;
  end=last;joined+=last-first+1;
  if(joined>3000)return;
  ranges.push({first,last});
  }
  if(!raw||ranges.length<2)return;
  canonical||=chunks.join(",")+":raw";
  return {file,selector,first:1,joined,priorRows,ranges,canonical,folded};
 }
 const m=/^([^;,\r\n]+?)(?::raw(?::([L\d.+-]+))?|:([L\d.+-]+):raw)$/i.exec(input);
 if(!m)return;
 const file=m[1],selector=input.slice(file.length+1),range=m[2]??m[3];
 const skill=/^skill:\/\/[a-zA-Z0-9_@-][\w.@-]*(?:\/[\w.@-]+)*$/.test(file)&&!/(?:^|\/)\.{1,2}(?:\/|$)/.test(file);
 const local=/^local:\/\/[a-zA-Z0-9_-]{1,180}\.md$/.test(file);
 if(!skill&&!local&&file.replace(/^[a-z]:[\\/]/i,"").includes(":"))return;
 if(!range)return {file,selector,first:1,skill,local};
 const bounds=/^L?(\d+)(\.\.|[-+])(?:L?(\d+))?$/i.exec(range);
 if(!bounds)return;
 const first=Number(bounds[1]),count=bounds[2]==="+";
 if(!Number.isSafeInteger(first)||!first||count&&!bounds[3])return;
 const last=bounds[3]===undefined?undefined:Number(bounds[3])+(count?first-1:0);
 if(last!==undefined&&(!Number.isSafeInteger(last)||last<=first))return;
 return {file,selector,first,last,skill,local};
}
function noteProof(d:Fields,file:string,root?:string){
 const src=objectFields(objectFields(d.meta).source),dc=objectFields(d.displayContent);
 if(!root||src.type!=="internal"||src.value!==file||d.resolvedPath!==join(root,file.slice(8))||
  d.raw!==true||d.rowPrefixes!==false||typeof dc.text!=="string"||dc.text.length>4*1024*1024||
  !Number.isSafeInteger(dc.startLine)||!Number.isSafeInteger(d.totalLines))return;
 return readDigest(d.resolvedPath+"\0"+dc.startLine+":"+d.totalLines+"\0"+dc.text);
}
type RawWindow={text?:string;candidate?:string;missing?:"raw_ranges_unavailable";ranges?:Bounds[]};
function plainJoined(sp:Fields){
 return sp.tool==="read"&&Array.isArray(sp.steps)&&sp.steps.length===1&&sp.steps[0]==="none"&&
  sp.savedTokens===0&&Number.isSafeInteger(sp.inTokens)&&sp.inTokens===sp.plainTokens&&sp.plainTokens===sp.outTokens&&
  sp.inChars===sp.plainChars&&sp.inChars===sp.outChars&&sp.original===undefined&&
  !sp.holdout&&!sp.gated&&sp.request===undefined&&sp.cappedChars===undefined&&sp.cappedTokens===undefined;
}
function joinedProof(d:Fields,sp:Fields){
 const meta=objectFields(d.meta),src=objectFields(meta.source),o=objectFields(sp.original),target=objectFields(d.readTarget);
 if((!rawCut(sp)&&!plainJoined(sp))||d.raw!==true||d.rowPrefixes!==false||d.displayContent!==undefined||
  d.displayReadTargets!==undefined||meta.truncation!==undefined||src.type!=="path"||
  typeof src.value!=="string"||src.value.length>4096||!isAbsolute(src.value)||
  d.resolvedPath!==undefined&&d.resolvedPath!==src.value||
  d.readTarget!==undefined&&[target.path,target.sel].some(v=>typeof v!=="string"||v.length>4096)||
  sp.original!==undefined&&(typeof o.url!=="string"||o.url.length>32||
  o.shapedUrl!==undefined&&(typeof o.shapedUrl!=="string"||o.shapedUrl.length>32))||
  ![sp.inChars,sp.outChars,sp.plainChars].every(Number.isSafeInteger))return;
 return readDigest(JSON.stringify([src.value,target.path,target.sel,o.url,o.shapedUrl,
  sp.inChars,sp.outChars,sp.plainChars,sp.holdout===true,plainJoined(sp)?sp.inTokens:null]));
}
function joinedHead(target:RawTarget,sp:Fields,visible:string){
 const input=num(sp.inChars),at=visible.lastIndexOf("\n");
 if(!target.joined||!input||!Number.isSafeInteger(input)||input<=12000||input>4*1024*1024||
  visible.length!==sp.outChars||visible.length>=input||at<1||sp.request!==undefined)return false;
 const tail=visible.slice(at+1);
 const m=/^\[:raw truncated at 12000 chars: lines 1-([1-9]\d{0,3}) of 1-([1-9]\d{0,3}) shown verbatim\. Read on with (.+):([1-9]\d{0,3})-([1-9]\d{0,3}):raw\.\]$/.exec(tail);
 if(!m||m[3]!==target.file)return false;
 const shown=Number(m[1]),total=Number(m[2]),next=Number(m[4]),last=Number(m[5]);
 return total>Number(target.priorRows)&&total<=target.joined+1&&shown+1===next&&next<=last&&last<=total&&
  (at<=12000||shown===1)&&visible.slice(0,at).split("\n",shown+1).length===shown;
}
function intersects(a:Bounds[],b:Bounds[]){
 for(let i=0,j=0;i<a.length&&j<b.length;){
  if(a[i].last<b[j].first)i++;
  else if(b[j].last<a[i].first)j++;
  else return true;
 }
 return false;
}
const hostFormats:Record<string,string>={"19.8.6":"base","19.8.7":"base","19.8.8":"base","19.8.9":"base","19.8.10":"simple","19.8.11":"legacy","19.8.12":"legacy","19.8.13":"target","19.8.14":"target","19.8.15":"target","19.8.16":"target"};
function hostFormat(host?:string){
 return host&&Object.hasOwn(hostFormats,host)?hostFormats[host]:undefined;
}
function rawReadWindow(details:Fields,sp:Fields,visible:string,target:RawTarget,
 cwd:string,host?:string,proof?:ReadProof,retained?:string,root?:string):RawWindow|undefined{
 const intact=target.joined&&plainJoined(sp);
 if((!rawCut(sp)&&!intact)||sp.original!=null&&!retained||sp.cappedTokens!==undefined||sp.gated===true||
  details.raw!==true||details.rowPrefixes!==false||details.displayReadTargets!==undefined)return;
 const held=sp.holdout===true,meta=objectFields(details.meta),source=objectFields(meta.source);
 const actual=objectFields(details.readTarget);
 const split=actual.path===target.file&&actual.sel===(target.canonical??target.selector);
 const fileProof=source.type==="path"&&typeof source.value==="string"&&isAbsolute(source.value)&&
  resolve(source.value)===resolve(cwd,target.file);
 const display=objectFields(details.displayContent),rows=display.lineNumbers;
 const joined=target.joined,whole=target.skill||!!joined;
 const format=hostFormat(host),early=format==="legacy",recent=format==="target";
 if(target.local&&(target.inputMismatch||!target.snapshot||target.snapshot!==noteProof(details,target.file,root)||
  !proof||proof.exact!==readDigest(visible)))return;
 if((whole||target.local)&&(!(early||recent)||meta.truncation!==undefined||sp.plainChars!==sp.inChars||sp.cappedChars!==undefined))return;
 if(joined){
  if(target.inputMismatch||(early?target.folded||details.readTarget!==undefined:!split)||!fileProof||
  !proof||proof.exact!==readDigest(visible))return;
  if(intact)return recent&&visible.length===sp.inChars&&visible.length<=12000&&!visible.includes("\r")&&
  visible.split("\n",joined+2).length===joined+Number(visible.endsWith("\n"))?{ranges:target.ranges}:undefined;
  if(!held&&!retained)return {missing:"raw_ranges_unavailable",
  ranges:proof.expected===sp.outChars&&joinedHead(target,sp,visible)?[]:undefined};
 }
 const text=joined?retained??visible:display.text,first=joined?1:num(display.startLine);
 const count=joined??(Array.isArray(rows)?rows.length:0);
 if(typeof text!=="string"||text.length<=12000||text.length!==sp.inChars||first!==target.first||
  count<2||count>3000||!Number.isSafeInteger(first+count)||
  (target.last!==undefined&&first+count-1>target.last)||
  text.length>4*1024*1024||Buffer.byteLength(text)>4*1024*1024)return;
 if(target.skill||target.local){
  const total=num(details.totalLines);
  if(source.type!=="internal"||source.value!==target.file||details.readTarget!==undefined||
  typeof details.resolvedPath!=="string"||!isAbsolute(details.resolvedPath)||!total||!Number.isSafeInteger(total)||
  first+count-1!==Math.min(total,target.last??total))return;
 }
 if(!joined){
  if(!Array.isArray(rows))return;
  for(let i=0;i<count;i++)if(rows[i]!==first+i)return;
 }
 if(text.length!==sp.plainChars){
  const size=held?text.length:num(sp.outChars);
  const page=size&&readPaging(details,sp,visible,size);
  if(!page||page.first!==first||page.last!==first+count-1)return;
  visible=visible.slice(0,size);
 }
 const start=whole?1:first,lf=text.endsWith("\n"),terminal=lf&&!whole?"\n":"";
 const lines=text.slice(0,text.length-terminal.length).split("\n",count+2);
 const expected=count+(lf&&whole?1:0);
 if(lines.length!==expected){
  const size=num(details.fileSize);
  if(!joined||!held&&!retained||!target.priorRows||lines.length-Number(lf)<=target.priorRows||
  lines.length>=expected||!size||!Number.isSafeInteger(size)||size<Buffer.byteLength(text))return;
 }
 if(held?visible!==text:visible.length!==sp.outChars||visible.length>=text.length)return;
 function pageEnd(from:number){
  let end=from+1,size=lines[from].length;
  while(end<lines.length&&size+1+lines[end].length<=12000)size+=1+lines[end++].length;
  return end;
 }
 const shown=pageEnd(0);
 if(shown>=lines.length)return;
 const head=lines.slice(0,shown).join("\n")+"\n[:raw truncated at 12000 chars: lines "+
  start+"-"+(start+shown-1)+" of "+start+"-"+(start+lines.length-1)+" shown verbatim. Read on with ";
 const tail=":"+(start+shown)+"-"+(start+pageEnd(shown)-1)+":raw.]"+terminal;
 const candidate=head+target.file+tail;
 let ranges:Bounds[]|undefined;
 if(joined&&target.ranges&&target.priorRows){
  const n=lines.length-Number(lf)-target.priorRows;
  const last=target.ranges.at(-1)!;
  ranges=[...target.ranges.slice(0,-1),{first:last.first,last:last.first+n-1}];
  if(retained){
  const o=objectFields(sp.original),map=o.map,kept=o.kept;
  if(o.windows!==undefined||o.path!==undefined||o.start!==1||o.lines!==lines.length||
  map!==undefined&&(!Array.isArray(map)||map.length!==shown+1||map.at(-1)!==null||
  map.some((v,i)=>i<shown&&v!==i+1))||
  kept!==undefined&&(!Array.isArray(kept)||kept.length!==1||!Array.isArray(kept[0])||
  kept[0].length!==2||kept[0][0]!==1||kept[0][1]!==shown))return;
  }
 }
 if(!held)return visible===candidate?{text,ranges}:undefined;
 if(retained)return {text,candidate,ranges};
 const input=num(sp.inTokens),plain=num(sp.plainTokens),out=num(sp.outTokens);
 const qualified=target.skill||target.local||fileProof&&(format==="simple"||early||recent&&split);
 if(qualified&&sp.original===undefined&&sp.request===undefined&&
  sp.cappedChars===undefined&&candidate.length===sp.outChars&&candidate.length<text.length&&
  input&&plain&&out&&[input,plain,out].every(Number.isSafeInteger)&&input-out>=100&&
  plain-out>=100&&plain-out===sp.savedTokens&&(sp.plainChars!==text.length||plain===input))return {text,candidate,ranges};
 return {text};
}

function mappedBashBody(sp:Fields,raw:string|undefined,visible:string,proof:ReadProof,exit:unknown){
 const o=objectFields(sp.original),map=o.map,kept=o.kept,n=num(o.lines),end=num(sp.outChars);
 if(!raw||!proof||!end||end!==proof.expected||proof.exact!==readDigest(visible)||
  sp.holdout||sp.gated||sp.cappedTokens!==undefined||sp.inChars!==raw.length||o.windows!==undefined||
  !n||n>5000||o.start!==1||!Array.isArray(map)||map.length<3||map.length>5002||
  !Array.isArray(kept)||!kept.length||kept.length>n||
  !Array.isArray(sp.steps)||!sp.steps.length||sp.steps.length>3||
  sp.steps.some(k=>k!=="lines"&&k!=="window"&&k!=="seen"))return false;
 const body=visible.slice(0,end).split("\n",map.length+1),rows=raw.split("\n",n+1);
 if(rows.length!==n||body.length!==map.length||map[0]!==null||map.at(-1)!==null||
  proof.failedExit!==(nonzeroExit(exit)?exit:undefined)||
  body[0]!=="[exit code "+(nonzeroExit(exit)?exit:0)+"]"||body.at(-1)!=="[cut: "+o.url+"]")return false;
 let next=1,range=0;
 for(let i=1;i<map.length-1;i++){
  const x=map[i],line=body[i],pair=kept[range];
  if(Array.isArray(x)){
  if(x.length!==2||x[0]!==next||!Number.isSafeInteger(x[1])||x[1]<next||x[1]>n||
  pair&&pair[0]<=x[1])return false;
  const gap=next+"-"+x[1];
  if(line!=="… ["+gap+"]"&&line!=="↺ :"+gap)return false;
  next=x[1]+1;continue;
  }
  if(x!==next||x>n||!Array.isArray(pair)||pair.length!==2||!pair.every(Number.isSafeInteger)||
  x<pair[0]||x>pair[1]||pair[0]<1||pair[1]>n||x===pair[0]&&range&&kept[range-1][1]>=x-1)return false;
  const src=rows[x-1];
  if(line!==src&&(src.length<=400||!sp.steps.includes("lines")||
  line!==src.slice(0,280)+" …[+"+(src.length-280).toLocaleString("en-US")+" chars: line "+x+"]"))return false;
  if(x===pair[1])range++;
  next++;
 }
 return next===n+1&&range===kept.length;
}

const deadlineFormats=[
 [/^(0|[1-9]\d{0,2})ms$/,1,1],
 [/^([1-9]|[1-5]\d)\.(\d)s$/,1000,100],
 [/^([1-9]|[1-5]\d)m(?:([1-9]|[1-5]\d)s)?$/,60000,1000],
 [/^([1-9]|1\d|2[0-3])h(?:([1-9]|[1-5]\d)m)?$/,3600000,60000],
 [/^([1-9]\d{0,5})d(?:([1-9]|1\d|2[0-3])h)?$/,86400000,3600000]
] as const;
function deadlineLabel(at:unknown,text:string){
 if(typeof at!=="number"||!num(at)||at>Number.MAX_SAFE_INTEGER)return;
 const label=text.split("; ",1)[0],prefix="deadline in ";
 if(!label.startsWith(prefix)||label.length>prefix.length+10)return;
 for(const [pattern,scale,precision] of deadlineFormats){
  const m=pattern.exec(label.slice(prefix.length));
  if(!m)continue;
  const shown=Number(m[1])*scale+Number(m[2]||0)*precision;
  const delta=at-Date.now()-shown;
  return delta>=-5050&&delta<precision?label:undefined;
 }
}
function jobNotice(jobs:unknown,tail:string){
 if(!Array.isArray(jobs)||!jobs.length||jobs.length>8)return;
 const lines=tail.split("\n");
 if(lines.length!==jobs.length+2||lines.shift()!=="Still running:"||
  !["Killed at session end unless registered.","Won't hold your final answer open."].includes(lines.pop()!))return;
 let timed=false;
 for(const [i,job] of jobs.entries()){
  const {id,label,pid,streams,deadlineAt}=objectFields(job);
  if(!hostId(id)||typeof label!=="string"||!label||label.length>512||/[\r\n]/.test(label)||
  pid!==undefined&&(!Number.isSafeInteger(pid)||!num(pid)))return;
  const base="\x60proc://"+id;
  const line="- "+base+"\x60 — "+label+(pid?" (pid "+pid+")":"")+"; ";
  const output=streams?"; output: "+base+"/streams\x60":"";
  let deadline="no deadline";
  if(deadlineAt!==undefined){
  const value=deadlineLabel(deadlineAt,lines[i].slice(line.length));
  if(!value)return;
  deadline=value;timed=true;
  }
  if(lines[i]!==line+deadline+output)return;
 }
 return timed?"running_deadline":"running_jobs";
}
function conflictPreviews(raw:string,start:number,tail:string,n:number){
 const rows=raw.replace(/\r\n/g,"\n").split("\n");
 const blocks=[...tail.matchAll(/\n\n──── #([1-9]\d*)  L([1-9]\d*)-([1-9]\d*) ────\n<<< ours\n/g)];
 if(blocks.length!==n||new Set(blocks.map(m=>m[1])).size!==n)return false;
 const show=(lines:string[])=>lines.length>6?lines.slice(0,6).join("\n")+"\n… ("+(lines.length-6)+
  " more line"+(lines.length===7?"":"s")+")":lines.length?lines.join("\n"):"(empty)";
 const equal=(a:string[],b:string[])=>a.length===b.length&&a.every((line,i)=>line===b[i]);
 let prior=-1,oursLabel="",theirsLabel="",baseLabel="",hasBase=false;
 for(const [i,block] of blocks.entries()){
  const lo=Number(block[2])-start,hi=Number(block[3])-start;
  if(lo<=prior||hi>=rows.length||hi-lo<2)return false;
  prior=hi;
  const begin=/^<{7}(?: (.*))?$/.exec(rows[lo]),end=/^>{7}(?: (.*))?$/.exec(rows[hi]);
  if(!begin||!end)return false;
  oursLabel||=begin[1]?.trim()||"";theirsLabel||=end[1]?.trim()||"";
  const lines=rows.slice(lo+1,hi),split=lines.indexOf("=======");
  const base=lines.findIndex(x=>/^\|{7}(?: |$)/.test(x));
  if(split<0||lines.lastIndexOf("=======")!==split||base>split)return false;
  const ours=lines.slice(0,base<0?split:base),theirs=lines.slice(split+1);
  let preview=show(ours);
  if(base>=0){
  hasBase=true;baseLabel||=lines[base].slice(7).trim();
  const before=lines.slice(base+1,split);
  preview+="\n=== base"+(equal(before,ours)?" ≡ ours":equal(before,theirs)?" ≡ theirs":"\n"+show(before));
  }
  preview+="\n>>> theirs"+(equal(theirs,ours)?" ≡ ours":"\n"+show(theirs));
  if(tail.slice(block.index!+block[0].length,blocks[i+1]?.index)!==preview)return false;
 }
 const labels=(oursLabel?"- ours = "+oursLabel+"\n":"")+(theirsLabel?"- theirs = "+theirsLabel+"\n":"")+
  (hasBase?"- base = "+(baseLabel||"(no label)")+"\n":"");
 return tail.slice(tail.indexOf("\n",1)+1).startsWith(labels+"NOTICE: Inspect a block by reading \x60conflict://<N>\x60");
}
function conflictWindow(details:Fields,sp:Fields,raw:string|undefined,visible:string){
 const n=num(details.conflictCount),a=objectFields(sp.original),d=objectFields(details.displayContent);
 const size=num(sp.outChars),input=num(sp.inChars),map=a.map;
 if(!n||!Number.isSafeInteger(n)||n>32||!raw||d.text!==raw||details.rowPrefixes!==false||details.raw||
  !size||!input||!Number.isSafeInteger(size)||!Number.isSafeInteger(input)||input<=raw.length||size>visible.length||sp.holdout||!Array.isArray(map)||
  !Array.isArray(d.lineNumbers)||!readBounds(details,sp)||a.start!==d.startLine||a.lines!==d.lineNumbers.length||
  raw.split("\n",5001).length!==a.lines)return;
 const at=size-(input-raw.length),tail=visible.slice(at,size),body=visible.slice(0,at);
 if(at<1||!tail.startsWith("\n⚠ "+n+" unresolved conflict"+(n===1?"":"s")+" detected\n")||
  !conflictPreviews(raw,Number(a.start),tail,n))return;
 const offset=body.split("\n").length;
 return map.length===offset+tail.split("\n").length-1&&map.slice(offset).every(x=>x===null);
}
function deliveryNotice(cwd:string,name:string,details:Fields,sp:Fields,visible:string,raw?:string,failed=false){
 const size=num(sp.holdout===true?sp.plainChars:sp.outChars);
 if(name!==sp.tool||!size||!Number.isSafeInteger(size)||size>=visible.length||visible.length-size>4096)return;
 const tail=visible.slice(size);
 if(name==="bash"){
  const ms=num(details.wallTimeMs),requested=num(details.requestedTimeoutSeconds),timeout=num(details.timeoutSeconds);
  const exit=details.exitCode;
  if(details.outputIncomplete===true||details.timedOut===true||failed!==nonzeroExit(exit)||
  (exit!=null&&exit!==0&&!nonzeroExit(exit)))return;
  const notes:string[]=[];
  if(details.wallTimeNoticeEmitted===true){
  if(ms===undefined||ms<1000)return;
  notes.push("[took "+(ms/1000).toFixed(2)+"s]");
  }else if(ms!==undefined&&ms>=1000)return;
  const clamped=requested!==undefined&&timeout!==undefined&&requested!==timeout;
  if(clamped){
  if(!timeout||details.timeoutDisabled===true||!Number.isSafeInteger(timeout)||!Number.isSafeInteger(requested))return;
  notes.push("[timeout clamped: "+requested+"s → "+timeout+"s]");
  }
  const prefix=notes.length?"\n\n"+notes.join("\n")+"\n":"\n\n";
  if(failed&&details.backgroundJobs===undefined&&details.async===undefined&&
  tail===prefix+"[ended by exit/errexit]\n[next call: set -e off]")return "shell_compound";
  if(!failed&&tail.startsWith(prefix)){
  const rest=tail.slice(prefix.length).split("\n");
  let kind:string|undefined;
  if(rest[0]==="[ended by exit/errexit]"){rest.shift();kind="shell_compound";}
  if(cwd&&!/[\r\n]/.test(cwd)&&["cwd → "+cwd,"cwd → "+cwd+", set -e off","set -e off"]
  .some(x=>rest[0]==="[next call: "+x+"]")){
  rest.shift();kind=kind?"shell_compound":"shell_reset";
  }
  if(rest[0]==="[shell busy; state not kept]"){
  rest.shift();kind=kind?"shell_compound":"shell_busy";
  }
  if(details.backgroundJobs!==undefined){
  if(rest.at(-1)==="[jobs invisible to later bash calls' wait, jobs and %N]"){rest.pop();kind="shell_compound";}
  const job=jobNotice(details.backgroundJobs,rest.join("\n"));
  return job&&kind?"shell_compound":job;
  }
  if(!rest.length)return kind;
  }
  let suffix=notes.length?"\n\n"+notes.join("\n"):"";
  if(failed){
  if(visible.startsWith("[exit code "))return;
  suffix+="\n\n[exit code "+exit+"]";
  }
  if(tail===suffix)return failed?"exit":clamped?"timeout_clamp":"wall_time";
 }
 if(name==="read"&&sp.holdout!==true){
  const page=readPaging(details,sp,visible,size,raw);
  if(page)return page.artifact?"artifact_paging":"paging";
 }
}
function readPaging(details:Fields,sp:Fields,visible:string,size:number,raw?:string){
 if(!Number.isSafeInteger(size)||size>=visible.length||visible.length-size>512)return;
 const tail=visible.slice(size),input=num(sp.inChars);
 const page=readPage(details,sp,raw);
 if(!page||!input||tail!=="\n\n["+page.text+"]")return;
 if(sp.plainChars===input+tail.length)return page;
 if(page.byteArtifact)return;
 const display=objectFields(details.displayContent),original=objectFields(sp.original),rows=display.lineNumbers;
 const plain=num(sp.plainChars);
 if(raw&&raw.length===input&&raw===display.text&&plain&&plain<input&&Number.isSafeInteger(plain)&&
  details.totalLines===page.total&&details.rowPrefixes===false&&!details.raw&&!details.displayReadTargets&&
  original.start===page.first&&display.startLine===page.first&&Array.isArray(rows)&&rows.length<=20000&&
  rows.length===page.last-page.first+1&&rows.length===original.lines&&raw.split("\n",rows.length+1).length===rows.length){
  for(let i=0;i<rows.length;i++)if(rows[i]!==page.first+i)return;
  return page;
 }
}
function byteLabel(value:unknown){
 let n=num(value);
 if(!n||!Number.isSafeInteger(n))return;
 if(n<1024)return n+"B";
 for(const unit of ["KB","MB","GB"]){
  n/=1024;
  if(Number(n.toFixed(1))<1024||unit==="GB")return n.toFixed(1)+unit;
 }
}
function urlBytePage(details:Fields,sp:Fields|undefined,raw:string|undefined,
 first:number,last:number,bytes:number,totalBytes:number){
 const url=objectFields(objectFields(details.meta).source).value,original=objectFields(sp?.original);
 return details.kind==="url"&&details.truncated===true&&typeof url==="string"&&url===details.finalUrl&&
  /^https?:\/\/[^\s/]/i.test(url)&&first===1&&last<300&&bytes<=50*1024&&totalBytes>50*1024&&
  original.start===first&&original.lines===last&&!!raw&&raw.length===sp?.inChars&&raw.length<=bytes&&
  Buffer.byteLength(raw)===bytes&&raw.split("\n",last+1).length===last;
}
function readPage(details:Fields,sp?:Fields,raw?:string){
 const meta=objectFields(details.meta),t=objectFields(meta.truncation),range=objectFields(t.shownRange);
 const first=num(range.start),last=num(range.end),total=num(t.totalLines);
 if(t.direction!=="head"||t.partialLine||t.artifactElidedBytes!=null||
  !first||!last||!total||![first,last,total].every(Number.isSafeInteger)||
  first>last||last>=total||t.nextOffset!==last+1||t.outputLines!==last-first+1)return;
 let limit="";
 if(t.truncatedBy==="bytes"){
  const bytes=num(t.outputBytes),budget=num(t.maxBytes??t.outputBytes),source=num(t.totalBytes);
  const label=byteLabel(budget);
  if(!label||!bytes||!budget||!source||![bytes,source].every(Number.isSafeInteger)||bytes>budget||bytes>=source)return;
  if(t.artifactId!=null){
  if(source<=budget||t.elidedBytes!=null||t.elidedLines!=null||meta.artifactError!=null)return;
  if(t.maxBytes!==budget&&(t.maxBytes!==undefined||!urlBytePage(details,sp,raw,first,last,bytes,source)))return;
  }
  limit=" ("+label+" limit)";
 }else if(t.truncatedBy!=="lines")return;
 const artifact=t.artifactId;
 if(artifact!=null&&(typeof artifact!=="string"||!/^(0|[1-9]\d{0,9})$/.test(artifact)||
  objectFields(meta.source).type!=="url"))return;
 return {first,last,total,artifact,byteArtifact:artifact!=null&&t.truncatedBy==="bytes",text:"Showing lines "+first+"-"+last+" of "+total+limit+". Use :"+(last+1)+"- to continue"+
  (artifact?". Read local://"+artifact+".log for full output":"")};
}
function columnNotice(name:string,details:Fields,sp:Fields,visible:string,raw?:string){
 if(!raw||name!==sp.tool||(name!=="read"&&name!=="eval")||sp.gated===true||sp.cappedTokens!==undefined)return;
 const meta=objectFields(details.meta),c=objectFields(objectFields(meta.limits).columnTruncated);
 const width=num(c.maxColumn),range=objectFields(c.lines),first=num(range.first),last=num(range.last);
 const window=objectFields(details.displayContent),original=objectFields(sp.original);
 const input=num(sp.inChars),plain=num(sp.plainChars),text=window.text,held=sp.holdout===true;
 const size=held&&typeof text==="string"?text.length:num(sp.outChars);
 if(!width||!first||!last||!input||!plain||!size||![width,first,last,input,plain,size].every(Number.isSafeInteger)||
  first>last||c.artifactElidedBytes!=null||
  visible.length<=size||visible.length-size>512)return;
 let base:string,cap="whole";
 const page=meta.truncation!=null?readPage(details):undefined;
 if(meta.truncation!=null&&(!page||page.byteArtifact))return;
 const whole=name==="read"&&plain<input&&original.start===1&&original.lines===details.totalLines;
 if(!whole&&plain!==input+visible.length-size)return;
 if(name==="eval"){
  if(page||c.unit!=="bytes"||c.rawByteCap!=null||sp.holdout===true||raw.length!==input||c.selectorBase!=null||
  typeof c.artifactId!=="string"||!/^(0|[1-9]\d{0,9})$/.test(c.artifactId))return;
  base="local://"+c.artifactId+".log";
 }else{
  if((c.unit??"chars")!=="chars"||c.artifactId!=null||typeof c.selectorBase!=="string"||
  c.selectorBase.length>4096||/[\r\n]/.test(c.selectorBase)||details.rowPrefixes!==false||
  details.raw===true||details.displayReadTargets!==undefined)return;
  base=c.selectorBase;
  const start=num(window.startLine),rows=window.lineNumbers,count=num(original.lines);
  if(!start||!Number.isSafeInteger(start)||start!==original.start||!Array.isArray(rows)||!rows.length||
  !count||!Number.isSafeInteger(count)||count>20000||typeof text!=="string"||
  (page&&(page.first!==start||page.last!==start+rows.length-1))||
  (held&&(visible.length!==plain||!visible.startsWith(text))))return;
  if(whole&&held){
  if(!page||page.total!==count||rows.length>=count)return;
  }else if(rows.length!==count||text.length!==input||(whole&&page))return;
  const lines=raw.split("\n",count+1);
  if(lines.length!==count||first<start||last>=start+rows.length)return;
  if(c.rawByteCap!=null){
  const bytes=num(c.rawByteCap),label=byteLabel(bytes);
  if(!bytes||!label||Buffer.byteLength(lines[first-start])<=bytes)return;
  cap="uncut, byte-capped at "+label;
  }
  let low:number|undefined,high:number|undefined;
  for(let i=0;i<lines.length;i++){
  if(i<rows.length&&rows[i]!==start+i)return;
  if(lines[i].length>width){
  if(i<rows.length){low??=start+i;high=start+i;}
  lines[i]=lines[i].slice(0,width)+"…";
  }
  }
  if(first!==low||last!==high||lines.join("\n").length!==input||text!==lines.slice(0,rows.length).join("\n"))return;
 }
 const prefix=page?page.text+". ":"";
 const rest=last===first?"":"; cut lines run to line "+last+", each read the same way";
 const notice="Some lines truncated to "+width+" "+(c.unit??"chars")+". Use "+base+":raw:"+first+"-"+first+
  " to read line "+first+" "+cap+rest;
 if(visible.slice(size)==="\n\n["+prefix+notice+"]")return page?"paging_columns":"columns";
}
const readDigest=(s:string)=>createHash("sha256").update(s,"utf16le").digest("hex");
function normalizeBreaks(text:string){
 let i=text.length;
 while(i&&(text[i-1]==="\r"||text[i-1]==="\n"))i--;
 return text.slice(0,i).replaceAll("\r\n","\n");
}
function controlCuts(text:string,end?:number){
 if(!end||!Number.isSafeInteger(end)||end>text.length||!/[\r\x1b]/.test(text))return;
 const cuts:{at:number;code:string}[]=[];
 for(const m of text.matchAll(/\r|\x1b\[[\d;]{0,32}m/g)){
  if(m.index+m[0].length>end||cuts.length>=256)return;
  cuts.push({at:m.index,code:m[0]});
 }
 return cuts.length?cuts:undefined;
}
function formattedRead(proof:ReadProof,visible:string,source:unknown){
 if(!proof?.cuts||!visible||visible.length>=proof.units||typeof source!=="string"||source.length>4194304||
  /[\x00-\x08\x0b-\x1f\x7f-\x9f]/.test(visible))return;
 let offset=0,prior=0,cursor=0,body="";
 for(const {at,code} of proof.cuts){
  const match=source.indexOf(code,cursor);
  if(match<0||at-offset>visible.length)return;
  cursor=match+code.length;
  body+=visible.slice(prior,at-offset)+code;
  prior=at-offset;offset+=code.length;
 }
 if(visible.length+offset!==proof.units)return;
 body+=visible.slice(prior);
 if(readDigest(body)===proof.exact)return body;
}
function readProof(text:string,expected?:number,controls=false,failedExit?:number){
 if(!text||text.length>262144)return;
 let end=text.length;
 while(end&&(text[end-1]==="\r"||text[end-1]==="\n"))end--;
 const final=end<text.length,body=text.slice(0,end),crlf=body.includes("\r\n");
 const prefix=new Map<number,string>();
 for(const loss of [1,2,5,8,16,32])if(loss<text.length)prefix.set(text.length-loss,readDigest(text.slice(0,-loss)));
 if(expected&&Number.isSafeInteger(expected)&&expected<text.length){
  for(const loss of [2,5])if(expected>loss)prefix.set(expected-loss,readDigest(text.slice(0,expected-loss)));
 }
 return {units:text.length,expected,failedExit,cuts:controls?controlCuts(text,expected):undefined,exact:readDigest(text),normalized:readDigest(normalizeBreaks(text)),prefix,
  breaks:final?readDigest(body):undefined,lf:crlf?readDigest(text.replaceAll("\r\n","\n")):undefined,
  both:final&&crlf?readDigest(body.replaceAll("\r\n","\n")):undefined};
}
type ReadProof=ReturnType<typeof readProof>;
function shortRead(sp:Fields,details:Fields,visible:string,result:ReadProof){
 const held=sp.holdout===true,expected=num(held?sp.plainChars:sp.outChars);
 if(!expected||!Number.isSafeInteger(expected)||!visible||visible.length>=expected)return;
 if(visible.length>262144)return "unknown_short";
 const key=readDigest(visible);
 const changed=(ref:ReadProof,stage:string)=>{
  if(ref?.units!==expected)return;
  if(key===ref.breaks)return stage+"_final_breaks";
  if(key===ref.lf)return stage+"_crlf";
  if(key===ref.both)return stage+"_crlf_final";
 };
 if(result?.units===expected)return changed(result,"result")??"result_changed";
 const display=held&&objectFields(details.displayContent).text;
 if(typeof display==="string"&&display.length===expected){
  const match=changed(readProof(display),"display");
  if(match)return match;
 }
 if(Buffer.byteLength(visible)===expected)return "utf8_length_match";
 return result?.exact===key?"already_short":"unknown_short";
}
function differenceBand(n:number){
 const size=Math.abs(n);
 return size===0?"0":size===1?"1":size<=5?"2-5":size<=32?"6-32":size<=128?"33-128":size<=512?"129-512":"over_512";
}
const candidateFooter=(n:unknown)=>n==="shell_reset"||n==="shell_busy"||n==="running_deadline"||n==="shell_compound";
function deliveryEvidence(a:Attr,sp:Fields,visible:string,proof:ReadProof,raw?:string,notice?:string){
 const expected=num(sp.holdout===true||sp.gated===true?sp.plainChars:sp.outChars);
 if(raw!==undefined)a["omp.spotlight.source_units"]=raw.length;
 a["omp.spotlight.delivery_units"]=visible.length;
 const measured=expected!==undefined&&Number.isSafeInteger(expected);
 if(measured){
  a["omp.spotlight.delivery_delta"]=visible.length-expected;
  a["omp.spotlight.delivery_band"]=differenceBand(visible.length-expected);
 }
 const key=proof&&visible.length<=262144?readDigest(visible):undefined;
 const changed=proof&&key!==proof.exact;
 const footer=!!notice&&(!changed||proof?.units===expected&&measured&&readDigest(visible.slice(0,expected))===proof.exact);
 let change="unobserved";
 if(proof){
  a["omp.spotlight.result_units"]=proof.units;
  a["omp.spotlight.result_delta"]=visible.length-proof.units;
  if(changed){
  const cleaned=visible.length<=262144?readDigest(normalizeBreaks(visible)):undefined;
  change=cleaned&&cleaned===proof.normalized?"line_endings":
  key&&key===proof.prefix.get(visible.length)?"truncation":"unexplained";
  }else if(measured)change=visible.length===expected?"matched":"unexplained";
 }else if(measured&&visible.length!==expected)change="unexplained";
 if(footer)change=candidateFooter(notice)?"candidate_footer":"verified_footer";
 a["omp.spotlight.delivery_change"]=change;
 a["omp.spotlight.delivery_stage"]=proof?changed?"after_result":"at_result":"unobserved";
 return !changed||footer;
}
function captureQuality(a:Attr,bufferFull=false,diagnostic?:string):Attr{
 const outcome=a["omp.spotlight.outcome"],held=outcome==="held_out";
 if(!held&&outcome!=="applied")return {};
 const status=(key:string,length:string,missing?:string)=>{
  if(missing&&a[missing])return String(a[missing]);
  if(a["omp.clipped."+key])return "clipped";
  const text=a[key],expected=num(a["omp.spotlight."+length]);
  if(typeof text!=="string"||!text.length)return "empty";
  if(text.length!==a["omp.original_units."+key])return "clipped";
  return expected!==undefined&&expected!==text.length?"length_mismatch":"ok";
 };
 let original=status("input.value","inChars","omp.spotlight.original_missing_reason");
 let delivery=bufferFull?"buffer_full":status("output.value",held?"plainChars":"outChars");
 const notice=a["omp.spotlight.delivery_notice"];
 if(notice==="columns"||notice==="paging_columns"){
  if(original==="length_mismatch")original="ok_columns";
  if(delivery==="length_mismatch"||delivery==="ok")delivery="ok_"+notice;
 }
 if(original==="length_mismatch"&&a["omp.spotlight.source_notice"]==="conflict")original="ok_conflict";
 const recognized=candidateFooter(notice);
 if(delivery==="length_mismatch"&&recognized&&a["omp.spotlight.delivery_change"]==="mapped_body")delivery="ok_mapped_body";
 if(delivery==="length_mismatch"&&notice&&!recognized)delivery="ok_"+notice;
 const cleanup=a["omp.spotlight.delivery_change"]==="control_cleanup";
 if(cleanup&&(delivery.startsWith("ok")||delivery==="length_mismatch"))delivery="ok_sanitized";
 else if(delivery.startsWith("ok")&&a["omp.spotlight.delivery_stage"]==="after_result"&&
  a["omp.spotlight.delivery_change"]!=="verified_footer")delivery="content_mismatch";
 let candidate=held?status("omp.spotlight.candidate","outChars","omp.spotlight.candidate_missing_reason"):"not_applicable";
 if(candidate==="ok"&&a["omp.spotlight.candidate_source"]==="raw_reconstructed")candidate="reconstructed";
 const check=a["omp.spotlight.raw_check"];
 if(check==="unverified"&&original==="ok")original="unverified_selection";
 if(check==="candidate_mismatch"&&candidate==="ok")candidate="content_mismatch";
 const full=original.startsWith("ok")&&delivery.startsWith("ok")&&(!held||candidate==="ok"||candidate==="reconstructed");
 const missing=(v:string)=>v!=="unverified_selection"&&v!=="content_mismatch"&&v!=="length_mismatch"&&!v.startsWith("ok")&&v!=="reconstructed"&&v!=="not_applicable";
 const parts=[original,delivery,candidate];
 const absent=!a["input.value"]||!a["output.value"]||held&&!a["omp.spotlight.candidate"];
 const textStatus=bufferFull?"buffer_full":parts.includes("clipped")?"clipped":absent||parts.some(missing)?"missing":"present";
 const expected=num(a[held?"omp.spotlight.plainChars":"omp.spotlight.outChars"]);
 const units=String(a["output.value"]).length;
 const difference=(delivery==="length_mismatch"||delivery==="ok_sanitized")&&expected!==undefined&&units!==expected?
  units>expected?"extra":"short":undefined;
 return {"omp.spotlight.capture":full?"full":"incomplete","omp.spotlight.original_status":original,
  "omp.spotlight.text_status":textStatus,
  ...attributesForIds({"omp.spotlight.delivery_stage":label(a["omp.spotlight.delivery_stage"]),
  "omp.spotlight.delivery_change":delivery==="clipped"?"clipped":label(a["omp.spotlight.delivery_change"]),
  "omp.spotlight.delivery_band":label(a["omp.spotlight.delivery_band"])}),
  "omp.spotlight.notice_status":recognized?"recognized":notice?"verified":delivery==="length_mismatch"?"unrecognized":"none",
  ...attributesForIds({"omp.spotlight.delivery_difference":difference,"omp.spotlight.delivery_notice":typeof notice==="string"?notice:undefined,
  "omp.spotlight.delivery_diagnostic":delivery==="ok_sanitized"?"result_controls":difference==="short"?diagnostic:undefined}),
  "omp.spotlight.delivery_status":delivery,"omp.spotlight.candidate_status":candidate};
}
function spotlightRanking(original:Fields){
 const windows=original.windows??[original];
 if(!Array.isArray(windows)||windows.length>64)return;
 const accepted=["Spotlight","word overlap","Spotlight ÷ length^¼","Spotlight, section ÷ best section","Spotlight, block ÷ best block"];
 const scores=[];
 let at=0;
 for(const part of windows){
  if(at>=5000)break;
  const w=objectFields(part),r=objectFields(w.rank),lines=num(w.lines),start=num(w.start);
  if(!lines||!start||!Number.isSafeInteger(lines)||!Number.isSafeInteger(start)||
  (original.windows!==undefined&&w.at!==at))return;
  const n=Math.min(lines,5000-at),max=num(r.max),cutoff=num(r.cutoff),parts=r.parts,values=r.values;
  if(max!==undefined&&max<=2&&cutoff!==undefined&&cutoff<=2&&Array.isArray(parts)&&
  parts.length>=1&&parts.length<=2&&parts.every(p=>accepted.includes(p))&&Array.isArray(values)&&
  values.length===parts.length&&values.every(v=>typeof v==="string"&&v.length===2*Math.min(lines,5000)&&/^[0-9a-z]+$/.test(v))){
  const last=objectFields(r.last),line=num(last.line),chars=num(last.chars);
  scores.push({at,lines:n,start,rank:{max,cutoff,parts,values:values.map(v=>v.slice(0,2*n)),
  budget:num(r.budget),used:num(r.used),last:line&&line<=lines&&chars!==undefined?{line,chars}:undefined}});
  }
  at+=lines;
 }
 return scores.length?JSON.stringify(scores):undefined;
}
const digest=(value:string)=>createHash("sha256").update(value).digest("hex").slice(0,32);
function lineKey(line:string){
 const text=line.trim().replace(/^\d+(?:#[A-Z0-9]{1,5})?[|:]\s*/,"");
 return text.length>=8&&text.length<=4096?digest(text):undefined;
}
function hiddenLines(text:string,kept:unknown){
 if(!Array.isArray(kept)||kept.length>5000)return;
 const shown=new Set<number>(),hidden=new Set<string>();
 let last=0;
 for(const range of kept){
  if(!Array.isArray(range)||range.length!==2||!range.every(Number.isSafeInteger)||
  range[0]<=last||range[1]<range[0])return;
  for(let n=range[0];n<=Math.min(range[1],5000);n++)shown.add(n);
  last=range[1];
 }
 const lines=text.split("\n",5000);
 const visible=new Set(lines.map((l,i)=>shown.has(i+1)?lineKey(l):undefined));
 for(const [i,line] of lines.entries()){
  if(hidden.size===512)break;
  const key=!shown.has(i+1)&&lineKey(line);
  if(key&&!visible.has(key))hidden.add(key);
 }
 return hidden;
}
function ledgerKey(row:UsageEvent){
 return JSON.stringify([row.project,row.session,row.trace,row.spanId,row.id]);
}
function spoolKey(row:UsageEvent){
 return createHash("sha256").update(ledgerKey(row)).digest("hex").slice(0,32);
}
const stopLabels=["stop","length","toolUse","error","aborted"] as const;
type StopLabel=typeof stopLabels[number];
const stopLabel=(v:unknown):v is StopLabel=>stopLabels.some(s=>s===v);
type CaptureStatus="ok"|"error"|"aborted"|"unknown";
const httpPrefix=/^\s*(?:HTTP(?:\/\d(?:\.\d)?)?\s+)?([45]\d\d)(?=\s|:|$)/i;
function accessReason(provider:string|undefined,value:unknown){
 if(provider==="omniroute"&&typeof value==="string"&&value.length<=512){
  const status=httpPrefix.exec(value);
  try{
  const body=JSON.parse(status?value.slice(status[0].length).replace(/^\s*:/,""):value);
  if((!status||status[1]==="403")&&body?.type==="error"&&body.error?.type==="permission_error"&&
  body.error.code==="blocked_by_key_policy")return "key_policy";
  }catch{}
 }
 return "forbidden";
}
const responseStatus=(stop:unknown):CaptureStatus=>stop==="error"||stop==="aborted"?stop:stopLabel(stop)?"ok":"unknown";
const isFailure=(status:CaptureStatus)=>status==="error"||status==="aborted";
type UsageEvent={
 id:string;time:string;session?:string;trace:string;spanId?:string;project:string;provider:string;model:string;
 status:CaptureStatus;durationMs?:number;stopReason?:StopLabel;requestId?:string;promptVersion?:string;purpose?:string;
 responseId?:string;agentId?:string;parentAgentId?:string;entryId?:string;
 requestedModel?:string;upstreamModel?:string;upstreamProvider?:string;serviceTier?:string;fallback?:boolean;
 ttftMs?:number;longestSilenceMs?:number;providerRetries?:number;retryDelayMs?:number;reasoningTokens?:number;
 contextTokens?:number;attempt?:number;input?:number;output?:number;cacheRead?:number;cacheWrite?:number;tokens?:number;usd?:number;
};
const usageNumbers=["attempt","input","output","cacheRead","cacheWrite","tokens","usd","ttftMs",
 "longestSilenceMs","providerRetries","retryDelayMs","reasoningTokens","contextTokens"] as const;
function isoTime(v:unknown){
 if(typeof v!=="string"||!/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,3})?Z$/.test(v))return NaN;
 return Date.parse(v);
}
function privateState(path:string,allowPublishing=false){
 const st=statOrMissing(path);
 if(st&&(!st.isFile()||(st.nlink!==1&&!(allowPublishing&&st.nlink===2))||(process.platform!=="win32"&&
  ((st.mode&0o077)!==0||st.uid!==process.getuid?.()))))throw Error();
 return st;
}
function stateDirectory(cfg:Settings){
 const path=directory(dirname(cfg.settingsFile)), st=lstatSync(path);
 if(process.platform!=="win32"&&((st.mode&0o077)!==0||st.uid!==process.getuid?.()))throw Error();
 return path;
}
function publish(path:string,data:string,mode=0o600,replace=false){
 const tmp=join(dirname(path),".otel-"+randomBytes(12).toString("hex")+".part");
 const fd=openSync(tmp,"wx",0o600);
 try{
  try{
  writeFileSync(fd,data);
  if(mode!==0o600&&process.platform!=="win32")fchmodSync(fd,mode);
  }finally{closeSync(fd);}
  if(replace)renameSync(tmp,path);
  else linkSync(tmp,path);
 }finally{if(statOrMissing(tmp))unlinkSync(tmp);}
}
function normalizeUsage(v:any){
 if(!v||!hostId(v.id)||!hexId(v.trace)||!cleanId(v.project)||!label(v.provider)||!label(v.model)||
  !["ok","error","aborted","unknown"].includes(v.status)||(num(v.durationMs)===undefined&&!(v.durationMs===undefined&&label(v.purpose))))return;
 const row:UsageEvent={id:v.id,time:v.time,trace:v.trace,project:v.project,provider:v.provider,model:v.model,
  status:v.status,durationMs:v.durationMs};
 for(const k of ["session","requestId","responseId","agentId","parentAgentId","entryId"] as const){
  const value=hostId(v[k]);if(value)row[k]=value;
 }
 if(typeof v.spanId==="string"&&/^[0-9a-f]{16}$/.test(v.spanId))row.spanId=v.spanId;
 for(const k of usageNumbers)if(num(v[k])!==undefined&&(k!=="attempt"||Number.isSafeInteger(v[k])&&v[k]>0))row[k]=v[k];
 if(stopLabel(v.stopReason))row.stopReason=v.stopReason;
 for(const k of ["requestedModel","upstreamModel","upstreamProvider","serviceTier","promptVersion","purpose"] as const){
  const value=label(v[k]);if(value)row[k]=value;
 }
 if(v.fallback===true)row.fallback=true;
 return row;
}
function readUsage(path:string,retention:number,time:number,allowPublishing=false){
 const source=privateState(path,allowPublishing)?readSmall(path,usageMaxBytes)??"":"",rows:UsageEvent[]=[];
 let expiresAfter=Infinity;
 const seen=new Set<string>();
 for(const line of source.split("\n")){
  if(!line||line.length>8192)continue;
  try{
  const v=JSON.parse(line), at=isoTime(v?.time);
  if(!Number.isFinite(at)||at>time+60000||at<time-retention)continue;
  const row=normalizeUsage(v);
  if(!row)continue;
  const key=ledgerKey(row);
  if(seen.has(key))continue;
  seen.add(key);rows.push(row);
  if(at+retention<expiresAfter)expiresAfter=at+retention;
  }catch{
  }
 }
 return {source,rows,expiresAfter};
}
function encodeUsage(rows:UsageEvent[]){
 return rows.length?rows.map(v=>JSON.stringify(v)).join("\n")+"\n":"";
}
class UsageBusy extends Error {}
const pendingUsageName=/^usage-pending-[a-f0-9]{32}\.jsonl$/, usageExportName=/^usage-export-[0-9a-f]+\.jsonl$/;
type UsageFileScan={stamp:string;expiresAfter:number};
type UsageScan={dir:string;identity:string;retention:number;files:Map<string,UsageFileScan>;time:number};
type UsageMaintenance={last?:UsageScan};
type UsageResult={rows:UsageEvent[];filename?:string;write:"deferred"|"saturated"|"stored"|"cleanup failed"};
function usageFileStamp(path:string){
 try{
  const s=lstatSync(path,{bigint:true});
  return `${s.dev}:${s.ino}:${s.mode}:${s.nlink}:${s.uid}:${s.size}:${s.mtimeNs}:${s.ctimeNs}`;
 }catch(e:any){if(e?.code==="ENOENT")return "missing";throw e;}
}
function localUsage(cfg:Settings, append?:UsageEvent, createExport=false, maintenance?:UsageMaintenance):UsageResult{
 if(!cfg.settingsFile)throw Error();
 const dir=stateDirectory(cfg), path=join(dir,"usage.jsonl"), lock=join(dir,"usage.lock");
 const retention=(cfg.config?.retentionDays??30)*day;
 if(append){
  const normalized=normalizeUsage(append);
  if(!normalized||!Number.isFinite(isoTime(normalized.time)))throw Error();
  append=normalized;
 }
 try{publish(lock,`${process.pid}\n`);}
 catch(e:any){
  if(e?.code!=="EEXIST")throw e;
  if(!append)throw new UsageBusy();
  const name=`usage-pending-${spoolKey(append)}.jsonl`, target=join(dir,name);
  const deferred=readdirSync(dir).filter(n=>pendingUsageName.test(n));
  const alreadyDeferred=()=>{
  const [row]=readUsage(target,retention,Date.now(),true).rows;
  return row&&ledgerKey(row)===ledgerKey(append);
  };
  if(deferred.includes(name)&&alreadyDeferred())return {rows:[],write:"deferred"};
  if(deferred.length>=128)return {rows:[],write:"saturated"};
  try{publish(target,JSON.stringify(append)+"\n");}
  catch(error:any){if(error?.code!=="EEXIST"||!alreadyDeferred())throw error;}
  return {rows:[],write:"deferred"};
 }
 let appendCommitted=false;
 function underLock():UsageResult{
  const time=Date.now(),st=privateState(path),line=append?JSON.stringify(append)+"\n":"";
  if(append&&(st?.size??0)+Buffer.byteLength(line)<=usageMaxBytes){
  const flags=constants.O_WRONLY|constants.O_APPEND|constants.O_CREAT|(constants.O_NOFOLLOW??0);
  const fd=openSync(path,flags,0o600);
  try{
  const opened=fstatSync(fd);
  if(!opened.isFile()||opened.nlink!==1||(st&&(opened.dev!==st.dev||opened.ino!==st.ino)))throw Error();
  writeFileSync(fd,line);
  appendCommitted=true;
  }finally{closeSync(fd);}
  return {rows:[],filename:undefined,write:"stored" as const};
  }
  const names=readdirSync(dir);
  const deferred=names.filter(n=>pendingUsageName.test(n));
  const exports=names.filter(n=>usageExportName.test(n)).sort();
  let previous:UsageScan|undefined,candidate:UsageScan|undefined;
  if(maintenance){
  const d=lstatSync(dir,{bigint:true}),identity=`${d.dev}:${d.ino}`;
  previous=maintenance.last;
  if(previous?.dir!==dir||previous.identity!==identity||previous.retention!==retention||time<previous.time)previous=undefined;
  candidate={dir,identity,retention,files:new Map(),time};
  }
  function scan(file:string,recheck=false){
  const stamp=candidate?usageFileStamp(file):undefined,prior=previous?.files.get(file);
  if(prior&&!recheck&&time<prior.expiresAfter&&prior.stamp===stamp){
  candidate?.files.set(file,prior);
  return;
  }
  return {stored:readUsage(file,retention,time),stamp};
  }
  let rows:UsageEvent[]=[];
  const ledger=scan(path,deferred.length>0);
  if(ledger){
  const {stored,stamp}=ledger;
  if(deferred.length){
  const seen=new Set(stored.rows.map(ledgerKey));
  for(const name of deferred){
  const [row]=readUsage(join(dir,name),retention,time).rows;
  if(!row)continue;
  const key=ledgerKey(row);
  if(!seen.has(key)&&(name===`usage-pending-${spoolKey(row)}.jsonl`||(!row.spanId&&name===`usage-pending-${row.id}.jsonl`))){
  seen.add(key);stored.rows.push(row);
  }
  }
  stored.rows.sort((a,b)=>Date.parse(a.time)-Date.parse(b.time));
  }
  if(append)stored.rows.push(append);
  if(stored.rows.length>usageMaxRows)stored.rows.splice(0,stored.rows.length-usageMaxRows);
  let data=encodeUsage(stored.rows);
  while(Buffer.byteLength(data)>usageMaxBytes){
  stored.rows.splice(0,Math.ceil(stored.rows.length/8));data=encodeUsage(stored.rows);
  }
  if(data!==stored.source)publish(path,data,0o600,true);
  else if(stamp!==undefined)candidate?.files.set(path,{stamp,expiresAfter:stored.expiresAfter});
  appendCommitted=!!append;
  for(const name of deferred)unlinkSync(join(dir,name));
  if(!maintenance)rows=stored.rows.filter(v=>v.project===cfg.project);
  }
  const excess=exports.splice(0,Math.max(0,exports.length-(createExport?7:8)));
  for(const name of exports){
  const file=join(dir,name),entry=scan(file);
  if(!entry)continue;
  const {stored,stamp}=entry,remaining=encodeUsage(stored.rows);
  if(!remaining)excess.push(name);
  else if(remaining!==stored.source)publish(file,remaining,0o600,true);
  else if(stamp!==undefined)candidate?.files.set(file,{stamp,expiresAfter:stored.expiresAfter});
  }
  for(const name of excess){const file=join(dir,name);if(privateState(file))unlinkSync(file);}
  let filename:string|undefined;
  if(createExport){filename="usage-export-"+time.toString(16)+randomBytes(6).toString("hex")+".jsonl";publish(join(dir,filename),encodeUsage(rows));}
  if(maintenance)maintenance.last=candidate;
  return {rows,filename,write:"stored"};
 }
 try{
  try{return underLock();}finally{unlinkSync(lock);}
 }catch(e){
  if(maintenance)maintenance.last=undefined;
  if(!appendCommitted)throw e;
  return {rows:[],write:"cleanup failed"};
 }
}
const disabled="Observability disabled. To opt in, configure observability/connection.json and settings.json in the active agent directory and restart OMP. Full capture includes prompts, replies, paths, tool data, Spotlight originals and advisor usage. After background Bash, saved task replies can include the earlier answer unless delegatedAnswerHandoff is false.";
function inactive(pi:ExtensionAPI,message:string){
 pi.registerCommand("otel",{description:message,handler:async(_args,ctx)=>ctx.ui.notify(message,"warning")});
}
export default async function observability(pi:ExtensionAPI){
 const host=pi.pi?.VERSION;
 const match=typeof host==="string"&&/^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:\+[a-zA-Z0-9.-]+)?$/.exec(host);
 if(!match||Number(match[1])<19||(Number(match[1])===19&&(Number(match[2])<8||
  (Number(match[2])===8&&Number(match[3])<6)))){
  inactive(pi,"Observability requires OMP 19.8.6 or newer. Capture disabled.");
  return;
 }
 let agent:string;
 try{
  agent=pi.pi.getAgentDir();
  must(isAbsolute(agent));
 }catch{inactive(pi,"Observability disabled. Unable to identify the active OMP profile.");return;}
 activate(pi,agent);
}
export function activate(pi:ExtensionAPI,agent:string){
 const dir=join(agent,"observability");
 let cfg:Settings, initial:ReturnType<typeof connection>;
 try{
  initial=connection(dir);
  const {instance,controlDir}=initial;
  cfg=resolveSettings({instance,controlDir,home:homedir(),windows:process.platform==="win32",
  settingsFile:join(dir,"settings.json")},process.cwd());
 }catch{inactive(pi,disabled);return;}
 function current(){
  try{return connection(dir).stamp===initial.stamp;}catch{return false;}
 }
 bind(pi,cfg,async()=>initial.key,approved,initial.origin,current);
}
const activeParents=new Map<string,RunRef>();
export function bind(pi:ExtensionAPI,cfg:Settings,readKey:(cfg:Settings)=>Promise<string>,allowed:typeof approved,origin:string,current:()=>boolean=()=>true) {
 const instance=cfg.instance;
 if(!cleanId(instance))return;
 let token="",enabled=false,paused=false,reasonOff="inactive",closed=false;
 let generation=0,sessionEpoch=0;
 let cancellation=new AbortController();
 let warnAt=0,notifyUI:Ctx["ui"]|undefined,usageState="not checked";
 let usageDeferred=0,usageSaturated=0,usageWriteFailures=0,usageLossWarnAt=-Infinity;
 const usageLost=()=>usageSaturated+usageWriteFailures;
 const usageCoverage=()=>usageLost()?` • incomplete local coverage: ${usageLost()} row(s) lost by this OMP instance`:"";
 function reportUsageLoss(saturated:boolean){
  if(saturated)usageSaturated++;else usageWriteFailures++;
  usageState=saturated?"busy":"unavailable";
  const time=Date.now();
  if(time-usageLossWarnAt<30000)return;
  usageLossWarnAt=time;
  const reason=saturated?"pending ledger is full":"could not write to ledger";
  try{notifyUI?.notify(`OTel local usage row lost: ${reason}${usageCoverage()} • /otel doctor`,"warning");}catch{}
 }
 const runtime=cfg.windows?"windows":process.platform==="linux"&&process.env.WSL_DISTRO_NAME?"wsl":process.platform;
 const identity=cfg.identity;
 function alert(msg:string,force=false){
  if(force||Date.now()<warnAt||Date.now()-warnAt>=30000){
  warnAt=Date.now();
  try{notifyUI?.notify("OTel "+msg+" • /otel status","warning");}catch{}
  return true;
  }
  return false;
 }
 function indicator(){
  try{notifyUI?.setStatus?.("omp-otel",enabled?"OTel: FULL":closed?undefined:"OTel: OFF");}catch{}
 }
 function discard(){
  cancellation.abort();cancellation=new AbortController();
  account("traces","disabled","rejected",queue.length);
  dropped+=queue.length;queue.length=0;queued=0;
  metricBacklog.length=0;
  for(const budget of [standardBudget,windowBudget]){
  account("metrics","disabled","rejected",budget.points);
  metricDrops+=budget.points;budget.points=budget.bytes=0;
  }
  fields=new WeakMap();probeId="";
  for(const child of children.values())child.discard();
  children.clear();primary.discard();
 }
 function active(){
  if(!enabled)return false;
  const why=current()?denial(cfg):"connection changed or unavailable; restart OMP";
  if(why){stop(why);alert(why,true);return false;}
  return true;
 }
 let probeId="",lastProbe="",probing=false;
 let accepted=0,points=0,metricDrops=0,lastTrace="-",warnings=0;
 const clipped=new Set<string>();
 let fields=new WeakMap<Span,Attr>();
 let dropped=0,cut=0,queued=0,serial=0,advisorToolEvents=0;
 const queue:{wire:string;bytes:number;at:number}[]=[];
 let flight:Promise<void>|undefined;
 function protocolId(length:16|32,sid?:string,entryId?:string,agentId?:string){
  return createHash("sha256").update(JSON.stringify([instance,sid,entryId,agentId,process.pid,Date.now(),
  String(process.hrtime.bigint()),++serial])).digest("hex").slice(0,length);
 }
 type LaneIdentity={sid?:string;root?:string;entryId?:string;agentId?:string;agentName?:string;agentKind?:string;parentAgentId?:string;agentDepth?:number};
 function newSpan(identityFields:LaneIdentity,name:string,kind:string,parent?:Pick<Span,"traceId"|"spanId">,client=false,event?:object):Span{
  const {sid,entryId,agentId,agentName,agentKind,parentAgentId,agentDepth}=identityFields;
  const nativeTrace=event&&"traceId" in event?event.traceId:undefined;
  const nativeSpan=event&&"spanId" in event?event.spanId:undefined;
  const traceId=parent?.traceId??(hexId(nativeTrace)?nativeTrace:protocolId(32,sid,entryId,agentId));
  const spanId=nativeTrace===traceId&&typeof nativeSpan==="string"&&/^(?!0{16})[0-9a-f]{16}$/.test(nativeSpan)?nativeSpan:protocolId(16,sid,entryId,agentId);
  const s={name,kind:client?3:1,traceId,spanId,parentSpanId:parent?.spanId,startTimeUnixNano:now()};
  fields.set(s,{...(probeId?{"step9.run_id":probeId}:{}),"user.id":identity.user,"omp.runtime":runtime,"omp.device":identity.device,
  ...(ompVersion?{"omp.version":ompVersion}:{}),
  "openinference.span.kind":kind,"omp.extension.version":version,"omp.project":project,...attributesForIds({
  "session.id":identityFields.root??sid,"gen_ai.conversation.id":sid,"gen_ai.agent.id":agentId,"gen_ai.agent.name":agentName,
  "omp.agent.kind":agentKind,"omp.agent.parent_id":parentAgentId,"omp.context.leaf_id":entryId}),
  ...(agentDepth!==undefined?{"omp.agent.depth":agentDepth}:{})});
  return s;
 }
 function capFor(s:Span,key:string){
  if(s.name==="spotlight.compare")return cfg.caps.result;
  if(key==="omp.system_prompt")return cfg.caps.system;
  if(key==="input.value")return s.name==="tool.execute"?cfg.caps.args:cfg.caps.input;
  if(key==="output.value")return s.name==="tool.execute"?cfg.caps.result:cfg.caps.output;
  return 4096;
 }
 function mark(a:Attr,key:string){
  if(!a["omp.clipped."+key])cut++;
  a["omp.truncated"]=true;a["omp.clipped."+key]=true;clipped.add(key);
 }
 function addText(s:Span|undefined,key:string,v:unknown,units?:number){
  if(!s||!fields.has(s)||typeof v!=="string"||!v)return;
  const a=fields.get(s)!, cap=capFor(s,key);
  const original=units??v.length;
  a["omp.original_units."+key]=original;
  if(key==="omp.system_prompt"){
  a["omp.system_prompt_sha256"]=createHash("sha256").update(v).digest("hex");
  a["omp.system_prompt_chars"]=v.length;
  }
  if(original>cap)mark(a,key);
  a[key]=v.slice(0,cap).replace(/[\uD800-\uDBFF]$/,"");
 }
 function args(s:Span,x:unknown){
  if(x===undefined)return;
  let count=0;
  const visit=(v:any,d:number):any=>{
  if(++count>512||d>8){fields.get(s)!["omp.truncated"]=true;return "[LIMIT]";}
  if(typeof v==="string"){
  if(v.length>cfg.caps.args)mark(fields.get(s)!,"input.value");
  return v.slice(0,cfg.caps.args);
  }
  if(v===null||typeof v!=="object")return typeof v==="bigint"?String(v):v;
  if(ArrayBuffer.isView(v)||["image","thinking","reasoning","audio"].includes(v.type))return "[OMITTED]";
  const out:any=Array.isArray(v)?[]:Object.create(null);
  for(const k of Object.keys(v)){
  if(count>=512||k.length>512){fields.get(s)!["omp.truncated"]=true;break;}
  count++;
  out[k]=visit(v[k],d+1);
  }
  return out;
  };
  try{addText(s,"input.value",JSON.stringify(visit(x,0)));}catch{addText(s,"input.value","[UNAVAILABLE]");}
 }
 function spanName(operation:string,a:Attr){
  const suffix=(prefix:string,v:unknown)=>{const id=label(v);return id&&id!=="unknown"?prefix+" "+id:prefix;};
  if(operation==="agent.run")return suffix("invoke_agent",a["gen_ai.agent.name"]);
  if(operation==="tool.execute")return suffix("execute_tool",a["gen_ai.tool.name"]);
  if(operation==="llm.chat"||operation==="llm.auxiliary")
  return suffix(a["gen_ai.operation.name"]==="judgment"?"judgment":"chat",a["gen_ai.request.model"]);
  return operation;
 }
 function finish(s:Span|undefined,extra:Attr={},failed=false,diagnostic?:string){
  if(!s||!fields.has(s))return;
  s.endTimeUnixNano??=now();s.status??={code:failed?2:1};
  const data:Attr={...fields.get(s),...extra,"omp.operation":s.name};fields.delete(s);
  const name=spanName(s.name,data);
  const stop=data["omp.stop_reason"],http=data["http.response.status_code"];
  if(failed){
  const reason=data["omp.incomplete"]?"incomplete":stop==="aborted"?"aborted":stop==="error"?"error":"failed";
  data["error.type"]=reason;
  const suffix=typeof http==="number"&&Number.isInteger(http)&&http>=400&&http<600?" (HTTP "+http+")":"";
  s.status={code:2,message:s.name+" "+reason+suffix};
  }
  const llm=data["openinference.span.kind"]==="LLM";
  const reason=llm&&stopLabel(stop)?stop==="toolUse"?"tool_calls":stop==="aborted"?"error":stop:undefined;
  let quality:Attr|undefined;
  const encode=()=>{
  if(s.name==="spotlight.compare")quality=captureQuality(data,false,diagnostic);
  if(s.name==="llm.chat"&&data["omp.input.source"])quality={
  "omp.input.reason":data["omp.clipped.input.value"]?"size_limit":data["input.value"]?"text":data["omp.input.reason"],
  "omp.input.capture":data["omp.clipped.input.value"]?"clipped":data["input.value"]?"present":"unavailable"};
  s.attributes=attrs(quality?{...data,...quality}:data);
  if(reason)s.attributes.push({key:"gen_ai.response.finish_reasons",value:{arrayValue:{values:[{stringValue:reason}]}}});
  return JSON.stringify({...s,name});
  };
  let wire=encode(), bytes=Buffer.byteLength(wire)+1;
  while(bytes>512000){
  const key=["omp.system_prompt","output.value","input.value","omp.error","omp.spotlight.candidate"]
  .filter(k=>typeof data[k]==="string"&&String(data[k]).length>0)
  .sort((a,b)=>String(data[b]).length-String(data[a]).length)[0];
  if(!key)break;
  mark(data,key);
  data[key]=String(data[key]).slice(0,Math.floor(String(data[key]).length/2)).replace(/[\uD800-\uDBFF]$/,"");
  wire=encode();bytes=Buffer.byteLength(wire)+1;
  }
  if(bytes>512000||queued+bytes>8388608||queue.length>=512){account("traces","buffer","rejected",1);dropped++;alert("span buffer full");return;}
  queue.push({wire,bytes,at:performance.now()});queued+=bytes;
  if(queued>256000||queue.length>=32)void flush();
  return quality;
 }
 const spillScope=digest(JSON.stringify([instance,origin,cfg.settingsFile,cfg.home,cfg.controlDir,
  cfg.windows,cfg.revision,identity.user,identity.device,cfg.config,cfg.source]));
 let project=cfg.project;
 const service="omp",projectAttribute={stringValue:project};
 const rawVersion=pi.pi?.VERSION;
 const release=/^((?:0|[1-9]\d{0,3})(?:\.(?:0|[1-9]\d{0,3})){2})(?:\+[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*)?$/;
 const ompVersion=typeof rawVersion==="string"&&rawVersion.length<=128?release.exec(rawVersion)?.[1]:undefined;
 const format=hostFormat(ompVersion),testedDelivery=format==="legacy"||format==="target";
 const resource={attributes:[
  {key:"service.name",value:{stringValue:service}},
  {key:"service.instance.id",value:{stringValue:instance}},
  {key:"openinference.project.name",value:projectAttribute},
  {key:"user.id",value:{stringValue:identity.user}},
  {key:"host.name",value:{stringValue:identity.device}},
  {key:"omp.runtime",value:{stringValue:runtime}},
  ...(ompVersion?[{key:"omp.version",value:{stringValue:ompVersion}}]:[]),
  {key:"omp.extension.version",value:{stringValue:version}},
  {key:"omp.config.revision",value:{stringValue:cfg.revision}}
 ]};
 const scope={name:"omp-full",version};
 const traceBody=(spans:unknown[],target=resource)=>({resourceSpans:[{resource:target,scopeSpans:[{scope,spans}]}]});
 const metricBody=(metrics:unknown[],target=resource)=>({resourceMetrics:[{resource:target,scopeMetrics:[{scope,metrics}]}]});
 const validationProject=()=>cfg.config?.validationProject??project;
 type Signal="metrics"|"traces";
 type Outcome={accepted:number;rejected:number;uncertain:number;result:string};

 const uncertain={traces:0,metrics:0};
 const traceRetry=()=>!!cfg.config&&cfg.config.retryUnconfirmedTraces!==false;
 const history:string[]=[];
 const connectCode=(v:unknown)=>typeof v==="string"&&/^(?:EAI_AGAIN|EHOSTUNREACH|ENETUNREACH|ECONNREFUSED|ConnectionRefused|UND_ERR_CONNECT_TIMEOUT)$/.test(v);
 function reason(err:unknown,timer:AbortSignal){
  if(timer.aborted)return "timeout";
  let error=err;
  for(let depth=0;depth<4&&error&&typeof error==="object";depth++){
  const e=error as {name?:unknown;code?:unknown;cause?:unknown};
  if(e.name==="TimeoutError")return "timeout";
  if(e.name==="AbortError")return "aborted";
  if(error instanceof AggregateError){
  const a=error.errors;
  return Array.isArray(a)&&a.length&&a.length<=8&&Array.from(a).every(x=>connectCode(x?.code))?"connect-failed":"multiple-errors";
  }
  const code=typeof e.code==="string"&&e.code.length<=64?e.code:"";
  if(connectCode(code))return code;
  if(/^(?:ETIMEDOUT|UND_ERR_(?:HEADERS|BODY)_TIMEOUT)$/.test(code))return "timeout";
  if(/^(?:ENOTFOUND|ECONNRESET|ECONNABORTED|EPIPE|ConnectionClosed|SocketError|UND_ERR_SOCKET|EADDRNOTAVAIL|EMFILE|ENFILE|ENOBUFS|ENOMEM|EACCES|EPERM)$/.test(code))return code;
  if(/TLS|CERT|SSL|ISSUER/i.test(code))return "TLS";
  if(code==="UnexpectedRedirect"||code==="ERR_FR_TOO_MANY_REDIRECTS")return "redirect";
  if(error instanceof SyntaxError)return "invalid-json";
  error=e.cause;
  }
  return err instanceof TypeError?"fetch-type-error":"unknown-error";
 }
 function transportGroup(why:string){
  if(connectCode(why)||why==="connect-failed")return "connect";
  if(why==="multiple-errors")return "multiple";
  if(why==="fetch-type-error")return "fetch_type";
  if(/^(?:ECONNRESET|ECONNABORTED|EPIPE|ConnectionClosed|SocketError|UND_ERR_SOCKET)$/.test(why))return "socket";
  if(/^(?:EADDRNOTAVAIL|EMFILE|ENFILE|ENOBUFS|ENOMEM)$/.test(why))return "local_resource";
  if(why==="EPERM"||why==="EACCES")return "denied";
  if(why==="redirect")return "redirect";
  return why==="TLS"?"tls":why==="ENOTFOUND"?"dns":why==="timeout"?"timeout":why==="aborted"?"cancelled":"transport";
 }
 type ReportSource=Signal|"heartbeat";
 type ExportIssue={reason:string;at:number;attempts:number;unconfirmed:number;rejected:number;
  issues:number;laterAck:boolean;notified:number};
 const issues=new Map<ReportSource,ExportIssue>();
 function recordIssue(source:ReportSource,reason:string,attempts:number,unconfirmed:number,rejected:number){
  const prior=issues.get(source);
  if(reason==="HTTP-200"){
  if(prior)prior.laterAck=true;
  return;
  }
  const at=Date.now(),notified=prior?.reason===reason?prior.notified:-Infinity;
  const issue={reason,at,attempts,unconfirmed,rejected,issues:(prior?.issues??0)+1,laterAck:false,notified};
  issues.set(source,issue);
  if(at>=notified&&at-notified<300000)return;
  const outcome=unconfirmed?"unconfirmed="+unconfirmed:rejected?"rejected="+rejected:"accepted with warning";
  if(alert(source+" "+outcome+" ("+reason+")"))issue.notified=at;
 }
 function issueSummary(){
  return [...issues].map(([source,i])=>"last "+source+" issue="+i.reason+" at="+new Date(i.at).toISOString()+
  " attempts="+i.attempts+" unconfirmed="+i.unconfirmed+" rejected="+i.rejected+" issues="+i.issues+
  " laterAck="+(i.laterAck?"yes":"no")+"\n").join("");
 }
 const closing=new AbortController(),cancelReplay=new AbortController();
 let finalReplay:((epoch:number,wait:number)=>boolean)|undefined;
 const inflight=new Set<{signal:Signal;at:number}>();
 type DeliveryResult="accepted"|"rejected"|"unconfirmed"|"retried";
 type DeliveryClass=DeliveryResult|"recovered"|"partial";
 const interval=new Map<string,{signal:Signal;result:DeliveryClass;response?:string;units:number;requests:number}>();
 let sinceDelivery=now();
 function delivery(signal:Signal,result:DeliveryClass,units:number,requests=0,response?:string){
  if(!units&&!requests)return;
  const key=signal+"/"+result,row=interval.get(key)??{signal,result,units:0,requests:0,response};
  if(response&&row.response!==response)row.response="mixed";
  row.units+=units;row.requests+=requests;interval.set(key,row);
 }
 const deliveries=new Map<string,{signal:Signal;response:string;result:DeliveryResult;count:number}>();
 function account(signal:Signal,response:string,result:DeliveryResult,n:number){
  if(!n)return;
  if(response==="disabled"||response==="buffer")delivery(signal,result,n);
  const key=signal+"/"+response+"/"+result;
  const bucket=deliveries.get(key)??{signal,response,result,count:0};
  bucket.count+=n;
  deliveries.set(key,bucket);
 }
 function retryDelay(header:string|null,attempt:number){
  const hint=header?.trim()??"";
  let minimum=0;
  if(/^\d+$/.test(hint))minimum=Number(hint)*1000;
  else if(/^[A-Za-z]{3}, .+ GMT$/.test(hint)){
  const date=Date.parse(hint);
  if(Number.isFinite(date))minimum=Math.max(0,date-Date.now());
  }
  return Math.ceil(Math.max(minimum,200*2**attempt)+Math.random()*150);
 }
 function delay(ms:number,signal:AbortSignal){
  return new Promise<void>(resolve=>{
  const id=setTimeout(done,ms);
  function done(){clearTimeout(id);signal.removeEventListener("abort",done);resolve();}
  if(signal.aborted)done();else signal.addEventListener("abort",done,{once:true});
  });
 }
 async function acknowledgement(res:Response,signal:AbortSignal){
  const reader=res.body?.getReader();
  if(!reader)throw new SyntaxError();
  const cancel=()=>{void reader.cancel().catch(()=>{});};
  signal.addEventListener("abort",cancel,{once:true});
  try{
  const bytes=new Uint8Array(65536);
  let length=0;
  for(;;){
  signal.throwIfAborted();
  const chunk=await reader.read();
  signal.throwIfAborted();
  if(chunk.done)break;
  if(length+chunk.value.byteLength>bytes.length){cancel();return;}
  bytes.set(chunk.value,length);length+=chunk.value.byteLength;
  }
  try{return JSON.parse(new TextDecoder("utf-8",{fatal:true}).decode(bytes.subarray(0,length)));}
  catch{throw new SyntaxError();}
  }finally{signal.removeEventListener("abort",cancel);reader.releaseLock();}
 }
 async function post(signal:Signal,payload:object,n:number,healthReport=false,
  queuedAt=performance.now(),authorized?:()=>boolean):Promise<Outcome>{
  const before=cancellation,epoch=sessionEpoch,route=project;
  const valid=()=>active()&&before===cancellation&&!!token&&process.env.NODE_TLS_REJECT_UNAUTHORIZED!=="0"&&
  (!authorized||authorized());
  if(!valid()){
  if(!healthReport)account(signal,"disabled","rejected",n);
  return {accepted:0,rejected:n,uncertain:0,result:"disabled"};
  }
  const started=performance.now(),timer=AbortSignal.timeout(10000);
  const request=AbortSignal.any([timer,before.signal]),retry=AbortSignal.any([request,closing.signal]);
  const replay=signal==="traces"?AbortSignal.any([request,cancelReplay.signal]):retry;
  const item={signal,at:queuedAt};
  if(!healthReport)inflight.add(item);
  let attempts=0,replayed=false;
  const report=(msg:string,response:string,accepted=0,rejected=0)=>{
  if(replayed)rejected=0;
  const unconfirmed=n-accepted-rejected;
  if(!healthReport){
  if(route===project&&before===cancellation){
  const ack=attempts>1?"recovered":"accepted";
  delivery(signal,ack,accepted);delivery(signal,"rejected",rejected);delivery(signal,"unconfirmed",unconfirmed,0,response);
  delivery(signal,unconfirmed?"unconfirmed":rejected?accepted?"partial":"rejected":ack,0,1,unconfirmed?response:undefined);
  }
  uncertain[signal]+=unconfirmed;
  account(signal,response,"accepted",accepted);
  account(signal,response,"rejected",rejected);
  account(signal,response,"unconfirmed",unconfirmed);
  }
  const result=msg+"/"+Math.round(performance.now()-started)+"ms";
  const source=healthReport?"heartbeat":signal;
  history.push(source+"["+n+"] "+result);
  if(history.length>10)history.shift();
  recordIssue(source,msg,attempts,unconfirmed,rejected);
  return {accepted,rejected,uncertain:unconfirmed,result};
  };
  async function retryable(attempt:number,group:string,hint:string|null=null,trace=false){
  if(healthReport||replayed||attempt>=2)return false;
  const control=trace?replay:retry;
  const blocked=(ms:number)=>control.aborted||ms+performance.now()-started>=10000||
  (trace&&finalReplay?!finalReplay(epoch,ms):epoch!==sessionEpoch);
  const wait=retryDelay(hint,attempt);
  if(blocked(wait))return false;
  await delay(wait,control);
  if(blocked(0)||!valid())return false;
  account(signal,group,"retried",n);
  delivery(signal,"retried",n,1,group);
  return true;
  }
  let phase="request";
  try{
  const body=JSON.stringify(payload);
  for(let attempt=0;;attempt++){
  phase="request";
  const abort=replayed?replay:attempt?retry:request;
  let res:Response;
  try{
  attempts++;
  res=await fetch(new URL(origin+"/v1/"+signal),{method:"POST",
  headers:{"content-type":"application/json","accept":"application/json","authorization":"Bearer "+token},
  redirect:"error",keepalive:false,body,signal:abort});
  }catch(err){
  const why=reason(err,timer),group=transportGroup(why);
  const trace=signal==="traces"&&traceRetry()&&
  (group==="socket"||group==="fetch_type"||group==="transport");
  if((group==="connect"||trace)&&await retryable(attempt,group,null,trace)){
  replayed=!!trace;continue;
  }
  return report("request-"+why,group);
  }
  const code=res.status;
  phase="HTTP-"+code+"-body";
  if(code!==200){
  void res.body?.cancel().catch(()=>{});
  const transient=[408,429,502,503,504].includes(code);
  const group=transient?"http_"+code:code>=500?"http_5xx":code>=400?"http_4xx":"unexpected_status";
  if(transient&&await retryable(attempt,group,res.headers.get("retry-after")))continue;
  return report("HTTP-"+code,group,0,[400,401,403,404,405,413,415,422,429].includes(code)?n:0);
  }
  if(res.headers.get("content-type")?.split(";",1)[0].trim().toLowerCase()!=="application/json"){
  void res.body?.cancel().catch(()=>{});
  return report("HTTP-200-non-json","non_json");
  }
  const obj=await acknowledgement(res,abort);
  if(obj===undefined)return report("HTTP-200-oversize","oversize");
  if(!obj||Array.isArray(obj)||typeof obj!=="object"||Object.keys(obj).some(k=>k!=="partialSuccess"))
  return report("bad-reply","invalid_ack");
  const p=Object.hasOwn(obj,"partialSuccess")?obj.partialSuccess:{};
  if(!p||typeof p!=="object"||Array.isArray(p))return report("bad-reply","invalid_ack");
  const key=signal==="metrics"?"rejectedDataPoints":"rejectedSpans";
  if(Object.keys(p).some(k=>k!==key&&k!=="errorMessage")||
  p.errorMessage!==undefined&&typeof p.errorMessage!=="string")return report("bad-fields","invalid_ack");
  const raw=Object.hasOwn(p,key)?p[key]:0;
  if(typeof raw!=="number"&&typeof raw!=="string"||!/^\d+$/.test(String(raw))||
  !Number.isSafeInteger(Number(raw))||Number(raw)>n)return report("bad-count","invalid_ack");
  const bad=Number(raw);
  if(p.errorMessage||bad)warnings++;
  return report(p.errorMessage||bad?"partial":"HTTP-200",bad?"partial":p.errorMessage?"warning":"ok",n-bad,bad);
  }
  }catch(err){
  const why=reason(err,timer);
  return report(phase+"-"+why,why==="timeout"?"timeout":why==="aborted"?"cancelled":
  phase==="request"?"transport":why==="invalid-json"?"invalid_ack":"response_stream");
  }finally{inflight.delete(item);}
 }
 const metricConcurrency=2;
 const pending=new Set<Promise<void>>();
 let heartbeatInFlight=false;
 const metricSlotsFull=()=>pending.size-Number(heartbeatInFlight)>=metricConcurrency;
 type MetricPoint={asDouble:number;attributes:WireAttribute[];timeUnixNano:string;startTimeUnixNano?:string};
 type MetricSeries={name:string;unit:string}&({gauge:{dataPoints:MetricPoint[]}}|
  {sum:{aggregationTemporality:1;isMonotonic:true;dataPoints:MetricPoint[]}});
 type Budget={points:number;bytes:number;maxPoints:number;maxBytes:number};
 type MetricBatch={at?:number;metrics:MetricSeries[];count:number;authorized?:()=>boolean;terminal?:boolean;budget?:Budget};
 type QueuedMetrics=MetricBatch&{bytes:number;series:Map<string,MetricSeries>;budget:Budget};
 const metricBacklog:QueuedMetrics[]=[];
 const metricBatchPoints=128,metricBatchBytes=96*1024;
 const standardBudget:Budget={points:0,bytes:0,maxPoints:1024,maxBytes:768*1024};
 const windowBudget:Budget={points:0,bytes:0,maxPoints:128*12,maxBytes:2*1024*1024};
 const terminalReservePoints=64,terminalReserveBytes=64*1024;
 function metricAttributes(dims:Attr,traceId?:string){
  return attrs({"user.id":identity.user,"omp.runtime":runtime,"host.name":identity.device,"omp.project":project,...dims,
  ...(probeId&&traceId?{"step9.run_id":probeId,"step9.trace_id":traceId}:{})});
 }
 function metricSeries(values:Record<string,number|undefined>,attributes:WireAttribute[],time:string,started:string,response?:Attr){
  const startTime=BigInt(time)>BigInt(started)?started:(BigInt(time)-1n).toString();
  const metrics:MetricSeries[]=[];
  for(const [name,value] of Object.entries(values)){
  if(value===undefined)continue;
  const rate=name.endsWith("tokens_per_second");
  const unit=rate?"{token}/s":name.endsWith("_ms")?"ms":name.includes("usd")?"USD":name.includes("tokens")&&!name.endsWith(".missing")?"{token}":"1";
  const price=response?.["omp.cache.price_source"];
  const tags=response&&(name==="omp.llm.responses"||name==="omp.auxiliary.calls")?attributes.concat(attrs(response)):
  price&&["omp.cache.read_miss","omp.cache.baseline_usd","omp.cache.charges_usd"].includes(name)
  ?attributes.concat(attrs({"omp.cache.price_source":price})):attributes;
  const point={asDouble:value,attributes:tags,timeUnixNano:time};
  const gauge=rate||name.endsWith("_ms")||name==="omp.run.parallel_peak"||name==="omp.bash.background_open"||name==="omp.spotlight.followup.pending"||/^omp\.(?:context|session|export(?!\.interval\.))\./.test(name)||
  /^omp\.cache\.(?:warm_cost_usd|compact_cost_usd|miss_cost_usd|spent_usd|continuation_probability)$/.test(name);
  metrics.push({name,unit,...(gauge?{gauge:{dataPoints:[point]}}:{sum:{aggregationTemporality:1,isMonotonic:true,dataPoints:[{...point,startTimeUnixNano:startTime}]}})});
  }
  return metrics;
 }
 function recordMetrics(values:Record<string,number|undefined>,started:string,dims:Attr={},traceId?:string,terminal=false,response?:Attr){
  if(!Object.values(values).some(v=>v!==undefined))return;
  const metrics=metricSeries(values,metricAttributes(dims,traceId),now(),started,response);
  const budget=values["omp.spotlight.followup.windows"]||values["omp.spotlight.followup.censored"]?windowBudget:standardBudget;
  queueMetrics({metrics,count:metrics.length,terminal,budget},values["omp.export.dropped"]!==undefined);
 }
 function recordSpotlight(shaped:NonNullable<ReturnType<typeof spotlightResult>>,parent:Span,dims:Attr,comparison?:Attr){
  const time=now(),started=parent.startTimeUnixNano,trace=parent.traceId;
  const {"omp.spotlight.results":count,...tokens}=shaped.metrics;
  const pair={"omp.spotlight.pair":comparison?"expected":"disabled"};
  const metrics=metricSeries({"omp.spotlight.results":count},metricAttributes({...dims,...pair},trace),time,started);
  if(comparison)metrics.push(...metricSeries({"omp.spotlight.comparisons":1},metricAttributes({...comparison,...pair},trace),time,started));
  metrics.push(...metricSeries(tokens,metricAttributes(dims,trace),time,started));
  queueMetrics({metrics,count:metrics.length,budget:standardBudget});
 }
 function queueMetrics(batch:MetricBatch,healthReport=false){
  if(!batch.count)return;
  if(healthReport&&heartbeatInFlight)return;
  batch.at=performance.now();
  const bytes=Buffer.byteLength(JSON.stringify(batch.metrics)),envelope=Buffer.byteLength(JSON.stringify(metricBody([])));
  if(batch.count>metricBatchPoints||bytes+envelope>metricBatchBytes){
  if(!healthReport){account("metrics","buffer","rejected",batch.count);metricDrops+=batch.count;alert("metric batch too large");}return;
  }
  if(!healthReport&&metricSlotsFull()){
  const budget=batch.budget??standardBudget;
  const pointLimit=budget.maxPoints+(batch.terminal?terminalReservePoints:0);
  const byteLimit=budget.maxBytes+(batch.terminal?terminalReserveBytes:0);
  const tail=metricBacklog.at(-1);
  const merge=tail&&tail.budget===budget&&tail.authorized===batch.authorized&&!!tail.terminal===!!batch.terminal&&
  tail.count+batch.count<=metricBatchPoints&&tail.bytes+bytes<=metricBatchBytes;
  const added=bytes+(merge?0:envelope);
  if(budget.points+batch.count>pointLimit||budget.bytes+added>byteLimit){
  account("metrics","buffer","rejected",batch.count);metricDrops+=batch.count;alert("metric buffer full");return;
  }
  const group=merge?tail:{...batch,budget,metrics:[],count:0,bytes:envelope,series:new Map<string,MetricSeries>()};
  for(const metric of batch.metrics){
  const key=`${metric.name}/${metric.unit}/${"gauge" in metric?"gauge":"delta-monotonic-sum"}`;
  const existing=group.series.get(key);
  if(!existing){group.series.set(key,metric);group.metrics.push(metric);}
  else if("gauge" in existing&&"gauge" in metric)existing.gauge.dataPoints.push(...metric.gauge.dataPoints);
  else if("sum" in existing&&"sum" in metric)existing.sum.dataPoints.push(...metric.sum.dataPoints);
  }
  group.count+=batch.count;group.bytes+=bytes;
  if(!merge)metricBacklog.push(group);
  budget.points+=batch.count;budget.bytes+=added;return;
  }
  sendMetrics(batch,healthReport);
 }
 function sendMetrics(batch:MetricBatch,healthReport=false){
  if(batch.authorized&&!batch.authorized()){account("metrics","disabled","rejected",batch.count);metricDrops+=batch.count;return;}
  if(healthReport)heartbeatInFlight=true;
  const task=post("metrics",metricBody(batch.metrics),batch.count,healthReport,batch.at,batch.authorized).then(ok=>{
  points+=ok.accepted;
  if(!healthReport)metricDrops+=ok.rejected;
  }).finally(()=>{
  pending.delete(task);
  if(healthReport)heartbeatInFlight=false;
  while(metricBacklog.length&&!metricSlotsFull()){
  const next=metricBacklog.shift()!;
  next.budget.points-=next.count;next.budget.bytes-=next.bytes;sendMetrics(next);
  }
  });
  pending.add(task);
 }

 async function send(){
  while(queue.length){
  const rows:string[]=[],first=queue[0].at;let size=0;
  while(queue.length&&rows.length<32&&size+queue[0].bytes<=768000){
  const item=queue.shift()!;queued-=item.bytes;size+=item.bytes;rows.push(item.wire);
  }
  const body=traceBody(rows.map(row=>JSON.parse(row)));
  const ok=await post("traces",body,rows.length,false,first);
  dropped+=ok.rejected;accepted+=ok.accepted;
  }
 }
 async function flush(){
  while(queue.length||flight){
  if(!flight)flight=send().finally(()=>{flight=undefined;});
  await flight;
  }
 }
 function heartbeat(lost:number,unconfirmed:number){
  const when=now(),stamp=performance.now();
  const values=metricSeries({"omp.export.dropped":lost,"omp.export.unconfirmed":unconfirmed,
  "omp.export.cache_listener":1},metricAttributes({}),when,when);
  for(const signal of ["traces","metrics"] as const){
  let expected=1;
  for(const row of interval.values())if(row.signal===signal)expected+=Number(!!row.units)+Number(!!row.requests);
  values.push(...metricSeries({"omp.export.interval.marker":expected},metricAttributes({"omp.export.signal":signal}),when,sinceDelivery));
  let since=(signal==="traces"?queue[0]?.at:metricBacklog[0]?.at)??stamp;
  for(const item of inflight)if(item.signal===signal)since=Math.min(since,item.at);
  values.push(...metricSeries({"omp.export.queue_age_ms":Math.max(0,Math.round(stamp-since))},
  metricAttributes({"omp.export.signal":signal}),when,when));
  }
  for(const {signal,response,result,count} of deliveries.values()){
  values.push(...metricSeries({"omp.export.delivery":count},metricAttributes({"omp.export.signal":signal,
  "omp.export.response":response,"omp.export.result":result}),when,when));
  }
  for(const {signal,result,response,units,requests} of interval.values()){
  values.push(...metricSeries({"omp.export.interval.units":units||undefined,"omp.export.interval.requests":requests||undefined},
  metricAttributes(attributesForIds({"omp.export.signal":signal,"omp.export.result":result,"omp.export.response":response})),when,sinceDelivery));
  }
  interval.clear();sinceDelivery=when;
  queueMetrics({metrics:values,count:values.length},true);
 }
 let maintenanceAt=0,reportedDropped=0,reportedUnconfirmed=0,lastPulse:number|undefined;
 const usageMaintenance:UsageMaintenance={};
 function maintain(force=false){
  if(!cfg.settingsFile||(!force&&Date.now()-maintenanceAt<60000))return;
  maintenanceAt=Date.now();
  if(force)usageMaintenance.last=undefined;
  try{localUsage(cfg,undefined,false,usageMaintenance);usageState="ready";}
  catch(e){usageMaintenance.last=undefined;usageState=e instanceof UsageBusy?"busy":"unavailable";}
 }
 const timer=setInterval(()=>{
  if(!active())return;
  primary.pollRanks();
  for(const child of children.values())child.pollRanks();
  void flush();maintain();
  const stamp=Date.now();
  const due=lastPulse===undefined||stamp<lastPulse||stamp-lastPulse>=60000;
  const lost=dropped+metricDrops,unconfirmed=uncertain.traces+uncertain.metrics;
  if(!heartbeatInFlight&&(due||lost!==reportedDropped||unconfirmed!==reportedUnconfirmed)){
  reportedDropped=lost;reportedUnconfirmed=unconfirmed;
  if(due)lastPulse=stamp;
  heartbeat(lost,unconfirmed);
  if(due){
  primary.sampleFollow();
  for(const child of children.values())child.sampleFollow();
  if(!primary.run)primary.pollIdle();
  }
  }
 },1500);timer.unref?.();
 function sessionTotals(ctx:Ctx){
  const result:Record<string,number>={};
  try{
  const stats=ctx.sessionManager.getUsageStatistics?.();
  if(!stats)return result;
  const metrics={input:"input_tokens",output:"output_tokens",cacheRead:"cache_read_tokens",cacheWrite:"cache_write_tokens",
  totalTokens:"total_tokens",cost:"cost_usd",subagentCost:"subagent_cost_usd",premiumRequests:"premium_requests",
  orchestrationInput:"orchestration_input_tokens",orchestrationOutput:"orchestration_output_tokens",
  orchestrationCacheRead:"orchestration_cache_read_tokens",aiuNano:"aiu_nano",aiuUnknownCalls:"aiu_unknown_calls"};
  for(const key of Object.keys(metrics) as (keyof typeof metrics)[]){
  const v=num(stats[key]);if(v!==undefined)result["omp.session."+metrics[key]]=v;
  }
  }catch{warnings++;}
  return result;
 }
 async function contextInfo(ctx:Ctx){
  try{
  const summary=ctx.getContextUsage?.(), detail=await ctx.getContextBreakdown?.();
  const gauges={"omp.context.window_tokens":num(detail?.contextWindow)??num(summary?.contextWindow),
  "omp.context.free_tokens":num(detail?.freeTokens),"omp.context.used_tokens":num(detail?.usedTokens)??num(summary?.tokens),
  "omp.context.compact_threshold_tokens":num(detail?.thresholdTokens),"omp.context.compact_buffer_tokens":num(detail?.autoCompactBufferTokens)};
  const categories=new Map<string,number>();
  for(const v of detail?.categories??[]){
  if(categories.size===6)break;
  const tokens=num(v.tokens);
  if(tokens!==undefined&&["systemPrompt","systemContext","systemTools","instructionFiles","skills","messages"].includes(v.id)&&!categories.has(v.id))categories.set(v.id,tokens);
  }
  return {gauges,categories};
  }catch{warnings++;return;}
 }
 async function sampleContext(ctx:Ctx,traceId:string){
  const epoch=sessionEpoch,mark=cancellation,info=await contextInfo(ctx);
  const authorized=()=>epoch===sessionEpoch&&mark===cancellation&&allowed(ctx,cfg);
  if(!info||!active()||!authorized())return;
  const time=now(),attributes=metricAttributes({},traceId);
  const gauges=metricSeries(info.gauges,attributes,time,time);
  const dataPoints=Array.from(info.categories,([category,value])=>({asDouble:value,timeUnixNano:time,
  attributes:[...attributes,{key:"omp.context.category",value:{stringValue:category}}]}));
  const metrics=gauges;
  const count=gauges.length+dataPoints.length;
  if(dataPoints.length)metrics.push({name:"omp.context.category_tokens",unit:"{token}",gauge:{dataPoints}});
  queueMetrics({metrics,count,authorized});
 }
 function stop(why:string){
  generation++;enabled=false;token="";reasonOff=why;
  discard();indicator();
 }
 const repairEnabled=()=>!!cfg.config&&cfg.config.delegatedAnswerHandoff!==false;
 const reloadStore=(create=false)=>sharedRegistry<ReloadBatch>("bash-reload/v1",create);
 function takeReload(manager:object){
  const store=reloadStore(),batch=store?.get(manager);
  store?.delete(manager);
  return batch;
 }
 async function enable(ctx:Ctx,batch?:ReloadBatch){
  notifyUI=ctx.ui;
  if(active()||paused||closed)return;
  const why=denial(cfg);
  if(why||!current()||!allowed(ctx,cfg)){
  reasonOff=why??"invalid OMP context or TLS settings";indicator();return;
  }
  const rev=++generation;
  try{
  const key=await readKey(cfg);
  if(rev!==generation||paused)return;
  if(!/^[0-9a-f]{64}$/.test(key)||!allowed(ctx,cfg))throw Error();
  const why=denial(cfg);if(why){stop(why);return;}
  token=key;primary.identify(ctx);enabled=true;reasonOff="";lastPulse=undefined;
  interval.clear();sinceDelivery=now();
  if(!active())return;
  primary.journal(ctx,true,false,batch);
  indicator();maintain(true);
  if(ctx.hasUI)ctx.ui.notify("OTel "+version+" • full capture active • "+project+
  (repairEnabled()?" • saved task replies can include an earlier answer after background Bash":"")+" • /otel off to pause","info");
  }catch{
  if(rev!==generation)return;
  stop("check connection and TLS settings");
  if(ctx.hasUI)ctx.ui.notify("OTel off. "+reasonOff,"warning");
  }
 }
 const outsideRun=["before_agent_start","agent_start","message_end","auto_compaction_start","auto_compaction_end",
  "credential_disabled","goal_updated",
  "session_compact","cache_warming_decision","before_subagent_spawn","retry_fallback_applied","retry_fallback_succeeded"];
 function makeStream():AgentStream{
 let runCount=0,attempt=1,retrySettled=false,terminal:StopLabel|undefined;
 const recent:string[]=[];
 const blank=()=>({responses:0,input:0,output:0,cacheRead:0,cacheWrite:0,tokens:0,usd:0,missingUsage:0,missingCost:0});
 const usage=blank();
 let sessionMetric=false;
 let parentRef:string|undefined,sessionFile:string|undefined;
 const links:string[]=[];
 const journalSeen=new Set<string>();
 const approvals=new Map<string,number>();
 let spotlightSession:Fields|undefined;
 let spillSession:SpillSession|undefined;
 let taskRoute:"matched"|"inherited"|"unreported"="unreported";
 type Cursor={offset:number;tail?:string};
 const ledgerCursor:Cursor={offset:0},rankCursor:Cursor={offset:0};
 let journalReady=false,rankBatch=0;
 let currentManager:WeakRef<Manager>|undefined;
 let inputOwner:typeof currentManager;
 let root:string|undefined,runRef:RunRef|undefined;
 let sid:string|undefined,agentId:string|undefined,parentAgentId:string|undefined,entryId:string|undefined;
 let agentName:string|undefined,agentKind:string|undefined,agentDepth:number|undefined;
 let run:Span|undefined,turn:Span|undefined,llm:Span|undefined,compact:Span|undefined,retry:Span|undefined;
 let prompt="",system="",fallbackApplied=false;
 let trigger="unreported",input="",inputSource="",inputNotice="",emptyInput="",inputLimited=false,inputUnits=0,retained=false,turnStop:StopLabel|undefined,terminalHttp:number|undefined;
 let previousReport:ReportMark|undefined,handoffPlan:HandoffPlan|undefined;
 let parentAnswers:AnswerInbox|undefined;
 const taskLaunches=new Map<string,TaskLaunch>();
 function answerReceipt(status:AnswerStatus){
  if(!run)return;
  const receipt=start("delegation.receipt","CHAIN",run),a={"omp.handoff.receipt":status};
  if(status==="unconfirmed"||status==="cancelled")receipt.status={code:0};
  finish(receipt,a);
  recordMetrics({"omp.delegation.answer_receipts":1},receipt.startTimeUnixNano,a,run.traceId);
 }
 function closeAnswers(){
  const inbox=runRef?.answers;
  if(inbox){
  inbox.closed=true;
  for(const _ of inbox.pending)answerReceipt("unconfirmed");
  inbox.pending.clear();
  }
  taskLaunches.clear();parentAnswers=undefined;
 }
 function observeAnswers(raw:Fields,notification:boolean){
  const inbox=runRef?.answers;
  if(!inbox||inbox.closed)return;
  const frame=raw.type==="custom"&&raw.customType==="job_result";
  if(!notification&&!frame&&raw.type!=="message")return;
  const m=frame?objectFields(raw.data):notification?raw:objectFields(raw.message);
  const details=objectFields((frame?objectFields(m.result):m).details);
  if(!notification&&m.toolName==="task"){
  const job=objectFields(details.async),id=hostId(job.jobId),call=toolId(m.toolCallId);
  if(!id||job.type!=="task"||!call)return;
  const key=digest(id),old=taskLaunches.get(key);
  if(frame){
  if(old)old.state=old.call===call&&old.state==="running"&&(job.state==="completed"||job.state==="cancelled")?
  job.state:"ambiguous";
  }else if(m.role==="toolResult"&&m.isError===false&&job.state==="running"){
  const progress=details.progress;
  if(old)old.state="ambiguous";
  else if(taskLaunches.size<128&&Array.isArray(progress)&&progress.length===1&&progress[0]?.id===id)
  taskLaunches.set(key,{call,state:"running"});
  }
  return;
  }
  if(!inbox.pending.size||!notification&&(m.role!=="toolResult"||m.toolName!=="wait"||m.isError!==false||
  !toolId(m.toolCallId)||details.op!=="wait"))return;
  const jobs=details.jobs;
  if(frame||!Array.isArray(jobs)||!jobs.length||jobs.length>32)return;
  const records=jobs.map(objectFields),ids=records.map(j=>hostId(notification?j.jobId:j.id));
  if(ids.some(id=>!id)||new Set(ids).size!==ids.length)return;
  const terminal=notification?records:records.filter(j=>j.status!=="running");
  const stamp=typeof raw.timestamp==="string"?Date.parse(raw.timestamp):undefined;
  if(stamp===undefined||!Number.isFinite(stamp)||stamp>Date.now())return;
  const bodies=answerBodies(m.content,terminal,notification);
  for(const [index,j] of terminal.entries()){
  const id=hostId(notification?j.jobId:j.id);
  if(!id||j.type!=="task"||(notification?j.agentId:j.agentUrlId)!==id||
  j.status!=="completed"&&j.status!=="cancelled")continue;
  const key=digest(id),launch=taskLaunches.get(key);
  if(!launch||launch.state!==j.status)continue;
  const matches=Array.from(inbox.pending).filter(p=>p.owner===key);
  if(matches.length!==1)continue;
  const proof=matches[0],settled=num(j.settledAtMs);
  if(stamp<proof.at||j.settledAtMs!==undefined&&(settled===undefined||settled<proof.at||settled>stamp))continue;
  if(j.status==="completed"&&!answerMatches(bodies?.[index],id,proof.hash))continue;
  inbox.pending.delete(proof);launch.state="ambiguous";
  answerReceipt(j.status==="cancelled"?"cancelled":notification?"notification":"wait");
  }
 }
 function handoff(m:WorkerReply,ctx:Ctx){
  if(!run||!previousReport||!sid||!cfg.config||agentKind!=="sub"||!agentId||agentId==="advisor"||
  !parentAgentId||!agentDepth||ctx.agent?.depth!==agentDepth||hostId(ctx.agent?.name)!==agentName||!parentRef||
  ctx.sessionManager!==currentManager?.deref()||!owns(ctx)||!Number.isSafeInteger(m.timestamp)||
  m.timestamp<previousReport.timestamp)return;
  const text=plainReport(objectFields(m));
  if(!text)return;
  const header=ctx.sessionManager.getHeader?.();
  if(header?.forkTrigger!=="task"||header.parentSession!==parentRef)return;
  const activeTools=pi.getActiveTools();
  if(!activeTools.includes("bash")||activeTools.includes("yield"))return;
  const prior=earlierReport(ctx.sessionManager,previousReport,agentId,sid,reportCards);
  if(!prior)return;
  const prefix="Earlier answer before the background Bash result\n\n"+prior.text+"\n\nFollow-up after the background Bash result\n\n";
  const status=!repairEnabled()?"disabled":
  containsReport(text,prior.text.trim())?"already_present":
  prefix.length+text.length>Math.min(reportLimit,cfg.caps.output)?"over_limit":"preserved";
  const offset=status==="preserved"?prefix.length:0,final=offset?prefix+text:text;
  handoffPlan={status,trigger:reportCards.length===2?"match_and_result":"result",
  prior:prior.id,timestamp:m.timestamp,hash:readDigest(final),offset};
  if(offset)return {content:m.content.map(b=>b.type==="text"?{...b,text:final}:b)};
 }
 function requestTiming(s:Span,a:Attr,completedAt?:number,duration?:number,timestamp?:number){
  const observed=Date.now();
  const floor=Number(BigInt((turn??run!).startTimeUnixNano)/1000000n);
  const end=completedAt!==undefined&&Number.isSafeInteger(completedAt)&&completedAt>=floor&&completedAt<=observed?completedAt:observed;
  const epoch=(ms:number)=>BigInt(ms)*1000000n;
  const endTime=epoch(end);
  if(duration!==undefined&&completedAt===end&&duration<=end-floor){
  s.startTimeUnixNano=String(endTime-BigInt(Math.round(duration*1e6)));
  s.endTimeUnixNano=String(endTime);
  a["omp.llm.timing_source"]="duration";
  }else{
  const valid=(ms?:number):ms is number=>ms!==undefined&&Number.isSafeInteger(ms)&&ms>=floor&&ms<=end;
  if(valid(timestamp)||valid(requestAt)){
  const fromTimestamp=valid(timestamp);
  s.startTimeUnixNano=String(epoch(fromTimestamp?timestamp:requestAt!));
  s.endTimeUnixNano=String(endTime);
  a["omp.llm.timing_source"]=fromTimestamp?"timestamp":"provider_request";
  }else{
  s.endTimeUnixNano=String(epoch(observed));
  a["omp.llm.timing_source"]="hook";
  }
  }
  return duration??Math.max(0,Number(BigInt(s.endTimeUnixNano)-BigInt(s.startTimeUnixNano))/1e6);
 }
 function inputText(value:unknown){
  if(Array.isArray(value)&&!value.slice(0,256).some(b=>typeof b==="string"?b:b?.type==="text"&&b.text))return "";
  return readText(value);
 }
 function emptyReason(value:unknown,source:string){
  if(value==="")return source+"_empty";
  if(Array.isArray(value)){
  if(value.length>256)return "size_limit";
  if(value.every(b=>b?.type==="text"&&b.text===""))return source+"_empty";
  if(value.every(b=>["image","audio","video"].includes(b?.type)||b?.type==="text"&&b.text===""))return "media_only";
  }
  return "host_omitted";
 }
 function currentInput(text:string,source:string,units=text.length,notice=""){
  if(!notice)reportCards.length=0;
  emptyInput="";inputLimited=false;input=text.slice(0,cfg.caps.input);inputSource=source;inputUnits=units;inputNotice=notice;retained=false;
 }
 let pendingPrompt="",pendingUnits=0;
 function fallbackInput(text:string){
  pendingPrompt=text.slice(0,cfg.caps.input);pendingUnits=text.length;
 }
 function appendInput(text:string,source:string,units=text.length){
  const limited=inputLimited;
  if(!inputUnits){currentInput(text,source,units);inputLimited=limited;return;}
  const sep=source==="user"&&inputSource==="user"?"\n\n":"\n";
  const part=text.slice(0,Math.max(0,cfg.caps.input-input.length));
  currentInput(input+sep+part,inputSource===source?source:"mixed",inputUnits+sep.length+units,inputNotice);inputLimited=limited;
 }
 const noticeKeys=new Set<string>(),reportCards:string[]=[];
 function noticeInput(m:Fields,ctx:Ctx){
  if(!turn||llm||turnStop||!sid||inputOwner?.deref()!==ctx.sessionManager)return;
  const item=liveNotice(m,sid,agentId,cfg.config?.advisorUsage===true);
  if(!item||noticeKeys.has(item.key))return;
  if(noticeKeys.size===256)noticeKeys.delete(noticeKeys.values().next().value!);
  noticeKeys.add(item.key);
  if(retained)currentInput("","");
  appendInput(item.text,item.kind);
  if(previousReport&&reportCards.length<3)reportCards.push(item.proof);
  inputNotice=!inputNotice||inputNotice===item.kind?item.kind:"multiple";
 }
 function clearTurn(){
  currentInput("","");fallbackInput("");turnStop=terminalHttp=undefined;
 }
 function captureCall(s:Span,content:unknown){
  if(!Array.isArray(content))return;
  const a=fields.get(s)!;
  let index=0;
  for(const part of content){
  if(part?.type!=="toolCall")continue;
  const name=label(part.name);if(!name)continue;
  const key="llm.output_messages.0.message.tool_calls."+index+".tool_call.";
  a["llm.output_messages.0.message.role"]="assistant";
  a[key+"function.name"]=name;
  const id=toolId(part.id);if(id)a[key+"id"]=id;
  if(++index>=16)break;
  }
  return index;
 }
 let requestedModel:string|undefined,requestId:string|undefined,httpStatus:number|undefined,lastRequest:UsageEvent|undefined;
 type RankEvidence={status?:"scored"|"failed"|"zero_calls"|"unknown";calls?:number;ms?:number};
 type ReadObservation={ordinal:number;batch?:string;weak?:string;multipleRanges?:boolean;ranges?:Bounds[];raw?:boolean;delivered?:number;plain?:number};
 const toolParents=new Map<string,string>(),tools=new Map<string,{span:Span;read:ReadObservation;name:unknown;path?:string;rawTarget?:RawTarget;proof?:ReadProof;evalSeen?:boolean;evalExit?:ReturnType<typeof evalExit>;rank:RankEvidence}>();
 let headersAt:number|undefined,requestAt:number|undefined,lastSystem:string|undefined,systemChanged:boolean|undefined;
 function clearRequest(){requestedModel=requestId=undefined;httpStatus=headersAt=requestAt=undefined;}
 type Follow={opened:number;read:ReadObservation;parent:Pick<Span,"spanId"|"traceId"|"startTimeUnixNano">;dims:Attr;rank:RankEvidence;hidden?:Set<string>;
  tools:number;tokens:number;responses:number;missing:number;usd:number;unpriced:number};
 type FollowEnd="reread"|"run_end"|"missing_path"|"multiple_targets"|"tool_error"|"capacity"|"interrupted";
 const follow=new Map<string,Follow>(),seenTools=new Set<string>();
 let fingerprints=0;
 const rankParents=new Map<string,Pick<Span,"traceId"|"spanId">&{name:string;rank:RankEvidence}>();
 const cuts=new Map<RankEvidence,{dims:Attr;plain:number;delivered:number;start:string;trace:string}>();
 function attribute(rank:RankEvidence){
  const cut=cuts.get(rank);
  if(!cut)return;
  cuts.delete(rank);
  const grep=cut.dims["gen_ai.tool.name"]==="grep";
  recordMetrics({"omp.spotlight.attributed.results":1,"omp.spotlight.attributed.plain_tokens":cut.plain,
  "omp.spotlight.attributed.rank_calls":grep?rank.calls:undefined,
  "omp.spotlight.attributed.rank_ms":grep&&rank.calls?rank.ms:undefined,
  "omp.spotlight.attributed.delivered_tokens":cut.delivered},cut.start,
  {...cut.dims,"omp.spotlight.scoring":rank.status??"unknown"},cut.trace);
 }
 type Launch={traceId:string;spanId:string;session:string;manager:WeakRef<Manager>;
  job:string;at:number};
 type Retired="expired"|"capacity"|"ambiguous"|"cancelled"|"unconfirmed"|"resolved";
 const launches=new Map<string,Launch>(),retired=new Map<string,Retired>();
 let handoffs=new Set<Ticket>(),parentJobs:Set<Ticket>|undefined;
 type PendingJob=Launch&{call:string;fenced:boolean;reloaded?:boolean;lane:LaneIdentity;ticket?:Ticket;box?:Set<Ticket>;failure?:FailureEvidence|null};
 function snapshot(ctx:JobContext){
  try{return ctx.getAsyncJobSnapshot?.();}catch{return;}
 }
 const pendingJobs=new Map<string,PendingJob>(),generations=new Set<string>();
 let openJobs=0;
 function sampleJobs(){
  if(openJobs===pendingJobs.size)return;
  openJobs=pendingJobs.size;
  recordMetrics({"omp.bash.background_open":openJobs},now());
 }
 function jobFrame(raw:Fields,manager:JobContext["sessionManager"]){
  const data=objectFields(raw.data),result=objectFields(data.result);
  const details=objectFields(result.details),job=objectFields(details.async);
  const id=bashId(job,agentId),call=toolId(data.toolCallId),at=isoTime(raw.timestamp);
  if(!id||!call||!hostId(raw.id)||data.toolName!=="bash"||job.state!=="failed"||
  !Array.isArray(result.content)||!Number.isFinite(at)||at>Date.now())return;
  const item=pendingJobs.get(digest(id));
  if(!item||item.session!==sid||item.manager.deref()!==manager||item.call!==call||at<item.at||item.fenced)return;
  const key="frame:"+raw.id;
  if(journalSeen.has(key))return;
  journalSeen.add(key);
  const timedOut=typeof details.timedOut==="boolean"?details.timedOut:undefined;
  const exitCode=nonzeroExit(details.exitCode)?details.exitCode:undefined;
  const limit=num(details.timeoutSeconds);
  const timeoutSeconds=timedOut&&limit&&Number.isSafeInteger(limit)?limit:undefined;
  const holder=item.ticket??item;
  const prior=holder.failure;
  if(prior===null||prior&&(prior.timedOut!==timedOut||prior.exitCode!==exitCode||prior.timeoutSeconds!==timeoutSeconds)){
  holder.failure=null;
  }else holder.failure={timedOut,exitCode,timeoutSeconds};
 }
 function jobFailure(j:Fields,frame?:FailureEvidence|null){
  const direct=nonzeroExit(j.exitCode)?j.exitCode:undefined;
  if(j.timedOut===true||direct)
  return {cause:j.timedOut===true?"timeout":"nonzero_exit",source:"delivery",exitCode:direct};
  if(frame===null||frame?.timedOut&&(j.timedOut!==undefined||j.exitCode!==undefined)||frame?.exitCode&&j.exitCode!==undefined)
  return {cause:"unknown",source:"conflict"};
  if(frame?.timedOut)return {cause:"timeout",source:"job_result",timeoutSeconds:frame.timeoutSeconds};
  if(frame?.exitCode)return {cause:"nonzero_exit",source:"job_result",exitCode:frame.exitCode};
  return {cause:"unknown",source:"unavailable"};
 }
 function reportDelivery(group:string,count:number,at:number,trace?:string){
  const failed=group!=="completed"&&group!=="cancelled";
  recordMetrics({"omp.bash.background_results":count},Number.isFinite(at)?String(BigInt(at)*1000000n):now(),
  {"omp.job.outcome":failed?"failed":group,...(failed?{"omp.tool.failure_cause":group}:{})},trace);
 }
 function endJob(outcome:string,item?:PendingJob,source?:JobSource,cause?:string){
  if(item){
  const receipt=item.ticket?.result;
  if(receipt?.notify){
  receipt.notify=false;
  reportDelivery(cause??"unknown",1,receipt.at,item.traceId);
  }
  pendingJobs.delete(item.job);
  if(item.ticket)item.box?.delete(item.ticket);
  if(outcome==="cancelled"&&launches.get(item.call)===item)retire(item.call,"cancelled");
  }
  recordMetrics({[source?"omp.bash.background_terminal":"omp.bash.background_unresolved"]:1},
  item?String(BigInt(item.at)*1000000n):now(),{"omp.job.outcome":outcome,...(source?{"omp.job.source":source}:{}),
  ...(cause?{"omp.tool.failure_cause":cause}:{})},item?.traceId);
 }
 function settleJob(item:PendingJob,outcome:JobState,source:JobSource,j:Fields,at:number,handoff=false){
  const settled=num(j.settledAtMs),duration=num(j.durationMs);
  const hasTime=settled!==undefined&&Number.isSafeInteger(settled);
  if(hasTime&&settled<item.at)return;
  const failure=outcome==="failed"?jobFailure(j,(item.ticket??item).failure):undefined;
  endJob(outcome,item,source,failure?.cause);
  const s=newSpan(item.lane,"bash.background.outcome","CHAIN",item);
  const observed=Date.now();
  const journal=at>=item.at&&at<=observed;
  const exact=hasTime&&settled<=(journal?at:observed);
  s.startTimeUnixNano=String(BigInt(item.at)*1000000n);
  s.endTimeUnixNano=String(BigInt(exact?settled:journal?at:Math.max(item.at,observed))*1000000n);
  const a:Attr={"gen_ai.tool.name":"bash","gen_ai.tool.call.id":item.call,"omp.job.outcome":outcome,
  "omp.job.source":source,"omp.job.timing_source":exact?"settled":journal?"journal":"observed"};
  if(handoff)a["omp.job.handoff"]=true;
  if(item.reloaded)a["omp.job.reloaded"]=true;
  if(duration!==undefined&&Number.isSafeInteger(duration))a["omp.job.duration_ms"]=duration;
  if(outcome==="cancelled")s.status={code:0};
  if(failure){
  a["omp.tool.failure_cause"]=failure.cause;
  a["omp.job.failure_source"]=failure.source;
  if(failure.exitCode!==undefined)a["omp.tool.exit_code"]=failure.exitCode;
  if(failure.timeoutSeconds!==undefined)a["omp.job.timeout_seconds"]=failure.timeoutSeconds;
  }
  finish(s,a,outcome==="failed");
  return failure?.cause;
 }
 function retire(call:string,reason:Retired){
  launches.delete(call);
  if(retired.size>=256)retired.delete(retired.keys().next().value!);
  retired.set(call,reason);
 }
 function expireLaunches(){
  const now=Date.now();
  for(const [call,item] of launches)if(now-item.at>=3600000||now<item.at||!item.manager.deref())retire(call,"expired");
  for(const item of pendingJobs.values()){
  const result=item.ticket?.result;
  if(now-item.at>=3600000||now<item.at||!item.manager.deref())endJob(item.fenced?"ambiguous":"expired",item);
  else if(result&&!item.fenced)settleJob(item,result.state,result.source,result,result.at,true);
  }
 }
 function rejectReuse(call:string){
  if(launches.has(call)||retired.has(call)||rankParents.has(call)||tools.has(call))retire(call,"ambiguous");
  for(const item of pendingJobs.values())if(item.call===call)endJob("ambiguous",item);
 }
 function rememberLaunch(call:string|undefined,id:unknown,s:Span,ctx:Ctx,waitForRank:boolean){
  expireLaunches();
  if(!call){endJob("unconfirmed");return;}
  const job=hostId(id);
  if(!job||!sid||ctx.sessionManager!==currentManager?.deref()||ctx.sessionManager.getSessionId()!==sid){
  retire(call,"unconfirmed");endJob("unconfirmed");return;
  }
  const hash=digest(job),prior=pendingJobs.get(hash);
  if(prior){retire(prior.call,"ambiguous");endJob("ambiguous",prior);}
  if(prior||rankParents.has(call)||advisors.has(call)||retired.has(call)||launches.has(call)){
  retire(call,"ambiguous");endJob("ambiguous");return;
  }
  if(waitForRank&&launches.size>=128)retire(launches.keys().next().value!,"capacity");
  if(pendingJobs.size>=128)endJob("capacity",pendingJobs.values().next().value!);
  const item:PendingJob={session:sid,manager:new WeakRef(ctx.sessionManager),job:hash,at:Date.now(),traceId:s.traceId,spanId:s.spanId,
  call,fenced:generations.has(hash),lane:lane(hostId(fields.get(s)?.["omp.context.leaf_id"]))};
  if(parentJobs&&parentJobs.size<128&&agentId&&!item.fenced){
  const stamp=snapshot(ctx)?.running?.find(v=>v.id===job&&v.type==="bash"&&v.ownerId===agentId&&v.status==="running")?.startTime;
  if(stamp&&Number.isSafeInteger(stamp)&&stamp>0&&stamp<=item.at){
  item.box=parentJobs;
  parentJobs.add(item.ticket={hash,stamp,at:item.at});
  }
  }
  generations.delete(hash);
  if(generations.size>=256)generations.delete(generations.keys().next().value!);
  generations.add(hash);
  if(waitForRank)launches.set(call,item);
  pendingJobs.set(hash,item);openJobs=-1;
 }
 function observeJobs(raw:Fields,delivery:boolean,baseline:boolean,ctx:JobContext){
  const msg=delivery?raw:objectFields(raw.message);
  const asyncResult=delivery||msg.role==="custom"&&msg.customType==="async-result";
  if(!asyncResult&&msg.role!=="toolResult")return;
  const d=objectFields(msg.details),proc=objectFields(d.proc),name=msg.toolName;
  if(!asyncResult&&!d.proc&&name!=="wait"&&name!=="cancel"&&name!=="bash")return;
  const key="job:"+raw.id;
  if(journalSeen.has(key))return;
  journalSeen.add(key);
  if(baseline||!delivery&&!pendingJobs.size&&!handoffs.size)return;
  const at=isoTime(raw.timestamp);
  function see(value:unknown,source:JobSource){
  const j=objectFields(value),id=hostId(j.jobId??j.id);
  if(!id||j.type!==undefined&&j.type!=="bash"||j.id!==undefined&&j.jobId!==undefined&&j.id!==j.jobId||
  j.ownerId!==undefined&&j.ownerId!==agentId)return;
  const hash=digest(id),item=pendingJobs.get(hash),status=source==="bash"?j.state:j.status;
  if(item&&(item.manager.deref()!==currentManager?.deref()||item.session!==sid||at<item.at||
  item.reloaded&&(!Number.isFinite(at)||at>Date.now())))return;
  if(source==="bash"){
  if(!item||j.type!=="bash"||msg.toolCallId!==item.call)return;
  if(status==="running")item.fenced=false;
  }
  if(item?.fenced||status!=="completed"&&status!=="failed"&&status!=="cancelled")return;
  const matches=Array.from(handoffs).filter(t=>t.hash===hash);
  if(item){
  if(!matches.length||source==="bash")return settleJob(item,status,source,j,at);
  return;
  }
  if(matches.length!==1||!agentId||j.type!=="bash"||!Number.isFinite(at))return;
  const [ticket]=matches;
  if(ticket.result)return;
  const native=snapshot(ctx)?.recent?.find(v=>v.id===id&&v.type==="bash"&&v.ownerId===agentId&&v.status===status);
  const end=native?.endTime;
  if(native?.startTime!==ticket.stamp||end===undefined||!Number.isSafeInteger(end)||end<ticket.at||end>at||
  at>Date.now()||j.durationMs!==end-ticket.stamp||j.settledAtMs!==undefined&&j.settledAtMs!==end)return;
  ticket.result={state:status,source,at,settledAtMs:end,durationMs:end-ticket.stamp,
  timedOut:j.timedOut===undefined||typeof j.timedOut==="boolean"?j.timedOut:null,
  exitCode:j.exitCode===undefined||j.exitCode===0||nonzeroExit(j.exitCode)?j.exitCode:null};
  if(status==="failed"&&delivery){
  ticket.result.notify=true;
  return "deferred";
  }
  }
  if(name==="bash")see(d.async,"bash");
  if(asyncResult||name==="wait"||name==="cancel"){
  const counts=new Map<string,number>();
  if(Array.isArray(d.jobs))for(const job of d.jobs){
  const cause=see(job,asyncResult?"async":name==="wait"?"wait":"cancel");
  if(!delivery||cause==="deferred")continue;
  const row=objectFields(job),status=row.status;
  if(row.type!=="bash"||status!=="completed"&&status!=="failed"&&status!=="cancelled")continue;
  const group=status==="failed"?cause??jobFailure(row).cause:status;
  counts.set(group,(counts.get(group)??0)+1);
  }
  for(const [group,count] of counts)reportDelivery(group,count,at,run?.traceId);
  if(asyncResult)see(d,"async");
  }
  if(Array.isArray(proc.jobs))for(const job of proc.jobs)see(job,"proc");
  if(proc.job)see(proc.job,"proc");
 }
 type AdvisorCall={span:Span;name:string;failed?:boolean;ranked?:boolean;conflict?:boolean};
 const advisors=new Map<string,AdvisorCall>();
 const advisorIdentity=()=>({sid,root,agentId:"advisor",agentName:"advisor",agentKind:"sub",parentAgentId:agentId,agentDepth:0});
 function advisor(e:ExtensionEvent,ctx:Ctx){
  const a=ctx.agent;
  if(!sid||!agentId||a?.kind!=="sub"||a.id!=="advisor"||a.name!=="advisor"||a.depth!==0||
  a.parentId!==agentId||ctx.sessionManager!==currentManager?.deref()||ctx.sessionManager.getSessionId()!==sid||
  !allowed(ctx,cfg)||(e.type!=="tool_call"&&e.type!=="tool_result"))return;
  const call=toolId(e.toolCallId),name=label(e.toolName);
  if(!call||!name)return;
  if(!run){if(armedAt&&lastRun&&e.type==="tool_result")advisorPending=true;return;}
  if(armedAt&&lastRun)advisorPending=true;
  const item=advisors.get(call);
  if(e.type==="tool_call"){
  rejectReuse(call);
  advisorToolEvents++;
  fields.get(run)!["omp.advisor_tool_events_session"]=advisorToolEvents;
  if(item){item.conflict=true;return;}
  if(advisors.size>=256)return;
  const span=newSpan(advisorIdentity(),"tool.execute","TOOL",run);
  Object.assign(fields.get(span)!,{"gen_ai.tool.call.id":call,"gen_ai.tool.name":name,"tool.name":name,"gen_ai.operation.name":"execute_tool","omp.tool.observation":"advisor"});
  advisors.set(call,{name,span});
  }else if(item){
  if(item.name!==name||item.span.endTimeUnixNano){item.conflict=true;return;}
  item.span.endTimeUnixNano=now();item.failed=e.isError;
  if(item.ranked)completeAdvisor(call,item);
  }
 }
 function completeAdvisor(call:string,item:AdvisorCall){
  advisors.delete(call);
  finish(item.span,{},item.failed);
 }
 type Shape={call?:string;name:string;at:number;started:string;ms?:number;trace?:string;
  scoring:NonNullable<RankEvidence["status"]>;attrs:Attr;rerank:boolean;failed:boolean};
 function publishShape(q:Shape,why:string,owner="unknown",parent?:RunRef,conversation?:string,detail?:string){
  const link={"gen_ai.tool.name":q.name,"omp.spotlight.use":"shape","omp.spotlight.owner":owner,
  "omp.spotlight.scoring":q.scoring,"omp.spotlight.link_reason":why,
  ...(detail?{"omp.spotlight.link_detail":detail}:{})};
  recordMetrics({"omp.spotlight.rank.events":1,"omp.spotlight.rank.attributed_calls":num(q.attrs["omp.spotlight.rank.calls"])},q.started,
  {...link,"omp.spotlight.link":parent?"linked":q.call?"unmatched":"no_call_id"},parent?.traceId??q.trace);
  if(detail){
  const gap:Span=newSpan(lane(undefined),"spotlight.rank.unverified","CHAIN");
  gap.startTimeUnixNano=gap.endTimeUnixNano=q.started;
  finish(gap,{...link,...attributesForIds({"omp.entry.id":hostId(q.attrs["omp.entry.id"])})});
  }
  if(!q.call||!parent)return;
  const kind=q.rerank?"RERANKER":"CHAIN";
  const s=owner==="advisor"?newSpan({...advisorIdentity(),sid:conversation??sid},"spotlight.rank",kind,parent):
  start("spotlight.rank",kind,parent);
  if(Number.isFinite(q.at)&&(conversation||q.ms!==undefined&&q.ms<86400000)){
  s.endTimeUnixNano=q.started;
  s.startTimeUnixNano=String(BigInt(q.started)-BigInt(Math.round((q.ms??0)*1e6)));
  }
  finish(s,{...link,...q.attrs,"gen_ai.tool.call.id":q.call},q.failed);
 }
 type LateCall={conversation:string;entry:string;request?:string;from:number;name:string;parent:RunRef;conflict?:boolean;
  result?:{id:string;parentId:string;end:number;failed:boolean}};
 type LateShape=Shape&{after:number;deadline:number;manager:WeakRef<Manager>};
 const requests=new Map<string,string>();
 const lateCalls=new Map<string,LateCall>(),lateShapes=new Map<string,LateShape>(),lateSeen=new Map<string,number>();
 function settleAdvisors(final=false){
  const now=Date.now();
  for(const [call,q] of lateShapes){
  const item=lateCalls.get(call),result=item?.result;
  if(item?.conflict||tools.has(call)||advisors.has(call)||rankParents.has(call)||launches.has(call)||retired.has(call))
  publishShape(q,"ambiguous");
  else if(item&&item.name!==q.name)publishShape(q,"tool_mismatch");
  else if(!q.manager.deref()||q.manager.deref()!==currentManager?.deref()||item&&item.parent.session!==root)
  publishShape(q,"session_mismatch");
  else if(item&&result&&(q.at<item.from||q.at>result.end||q.ms!==undefined&&q.ms>q.at-item.from+1))
  publishShape(q,"time_mismatch");
  else if(item&&result&&(!item.request||requests.get(item.request)!==item.entry))
  publishShape(q,"post_run_unverified","unknown",undefined,undefined,!item.request?"missing_request":"request_conflict");
  else if(item&&result){
  const tool=newSpan({...advisorIdentity(),sid:item.conversation},"tool.execute","TOOL",item.parent);
  tool.startTimeUnixNano=String(BigInt(item.from)*1000000n);
  tool.endTimeUnixNano=String(BigInt(result.end)*1000000n);
  finish(tool,{"gen_ai.tool.call.id":call,"gen_ai.tool.name":item.name,"tool.name":item.name,
  "gen_ai.operation.name":"execute_tool","omp.tool.observation":"advisor","omp.entry.id":result.id,
  "omp.entry.parent_id":result.parentId,"omp.tool.timing_source":"advisor_transcript"},result.failed);
  q.ms=Math.min(q.ms??0,q.at-item.from);
  publishShape(q,"advisor_post_run","advisor",tool,item.conversation);
  }else if(final||now>=q.deadline)publishShape(q,"post_run_unverified","unknown",undefined,undefined,
  !item?"missing_transcript":!item.request?"missing_request":"missing_result");
  else continue;
  lateShapes.delete(call);lateCalls.delete(call);
  }
  for(const [call,item] of lateCalls)if(now-item.from>300000)lateCalls.delete(call);
 }
 const runStats=()=>({calls:0,failed:0,repeats:0,responses:0,tokens:0,usd:0,unpriced:0,missing:0,
  turns:0,retries:0,peak:0,spawned:0,finalText:false,provider:"",model:"",fallbacks:0});
 let stats=runStats();
 type WindowResult={parent:Follow["parent"];rank:RankEvidence;dims:Attr;at:string;series:Record<string,number|undefined>};
 const settling:WindowResult[]=[];
 function sampleFollow(idle=false){
  const oldest=follow.values().next().value;
  if(!oldest&&!idle)return;
  recordMetrics({"omp.spotlight.followup.pending":follow.size,
  "omp.spotlight.followup.oldest_ms":oldest?Math.max(0,Date.now()-oldest.opened):undefined},now(),
  {"omp.agent.role":agentKind==="sub"?"sub":"main"},run?.traceId);
 }
 function publishWindow(row:WindowResult,evidence:string){
  const s=start("spotlight.followup","CHAIN",row.parent);
  s.startTimeUnixNano=s.endTimeUnixNano=row.at;
  const dims={...row.dims,"omp.spotlight.scoring":row.rank.status??"unknown","omp.spotlight.followup.evidence":evidence};
  for(const [k,v] of Object.entries(row.series))if(v!==undefined)fields.get(s)![k]=v;
  recordMetrics(row.series,row.parent.startTimeUnixNano,dims,s.traceId);
  finish(s,dims);
 }
 function settleWindows(){
  for(const row of settling)publishWindow(row,row.rank.status?"reconciled":"unresolved");
  settling.length=0;
 }
 function finishFollow(item:Follow,end:FollowEnd,text?:string,next?:ReadObservation){
  fingerprints-=item.hidden?.size??0;
  const reread=end==="reread",age=Math.max(0,Date.now()-item.opened);
  const dims:Attr={...item.dims,"omp.spotlight.followup.end":end,
  "omp.spotlight.followup.state":reread||end==="run_end"?"closed":end==="interrupted"?"interrupted":"censored"};
  if(!reread&&end!=="run_end"){
  const s=start("spotlight.followup","CHAIN",item.parent);
  dims["omp.spotlight.followup.reason"]=end;
  dims["omp.spotlight.scoring"]=item.rank.status??"unknown";
  const series={"omp.spotlight.followup.censored":1};
  recordMetrics(series,item.parent.startTimeUnixNano,dims,s.traceId);
  finish(s,{...dims,...series,"omp.spotlight.followup.age_ms":age,"omp.incomplete":true});
  return;
  }
  const {batch,ranges}=item.read;
  const parallel=next&&(next.ordinal<=item.tools||batch&&next.batch===batch);
  const issue=!batch||next&&!next.batch?"weak_batch":item.read.weak||next?.weak||
  (!ranges||next&&(!ranges.length||!next.ranges?.length)?"missing_coordinates":undefined);
  const kind=parallel?"parallel":issue?"unknown":!next?"no_reread":
  !intersects(ranges!,next.ranges!)?"disjoint":next.raw?"raw_recovery":"overlap";
  dims["omp.spotlight.followup.kind"]=kind;
  if(parallel||issue)dims["omp.spotlight.followup.reason"]=parallel?"parallel":issue!;
  let recovered:number|undefined;
  if(reread&&text!==undefined&&item.hidden){
  const matches=new Set<string>();
  for(const line of text.split("\n",5000)){
  const key=lineKey(line);if(key&&item.hidden.has(key))matches.add(key);
  }
  recovered=matches.size;
  }
  const extra=kind==="no_reread"?0:kind==="overlap"||kind==="raw_recovery"?next?.delivered:undefined;
  const total=extra!==undefined&&item.read.delivered!==undefined?item.read.delivered+extra:undefined;
  const series={"omp.spotlight.followup.windows":1,"omp.spotlight.followup.age_ms":age,
  "omp.spotlight.followup.baseline_tokens":total!==undefined?item.read.plain:undefined,
  "omp.spotlight.followup.read_tokens":total,"omp.spotlight.followup.reread":Number(reread),
  "omp.spotlight.followup.decision_reread":kind==="overlap"||kind==="raw_recovery"?1:kind==="no_reread"?0:undefined,
  "omp.spotlight.followup.next_tokens":next?.delivered,
  "omp.spotlight.followup.comparable":recovered===undefined?undefined:1,
  "omp.spotlight.followup.recovered_lines":recovered,"omp.spotlight.followup.tools":stats.calls-item.tools,
  "omp.spotlight.followup.responses":stats.responses-item.responses,
  "omp.spotlight.followup.tokens":stats.missing===item.missing?stats.tokens-item.tokens:undefined,
  "omp.spotlight.followup.cost_usd":stats.unpriced===item.unpriced?stats.usd-item.usd:undefined};
  const row={parent:item.parent,rank:item.rank,dims,series,at:now()};
  if(!item.rank.status&&reread&&journalReady){
  if(settling.length>=128)publishWindow(settling.shift()!,"capacity");
  settling.push(row);
  }else publishWindow(row,item.rank.status?"available":"unresolved");
 }
 function openFollow(parent:Span,dims:Attr,rank:RankEvidence,read:ReadObservation,path:string|undefined,hidden:Set<string>|undefined,reason?:FollowEnd){
  const {spanId,traceId,startTimeUnixNano}=parent;
  const {calls:tools,tokens,responses,missing,usd,unpriced}=stats;
  const item:Follow={opened:Date.now(),read,parent:{spanId,traceId,startTimeUnixNano},dims,rank,tools,tokens,responses,missing,usd,unpriced};
  if(reason||!path){finishFollow(item,reason??"missing_path");return;}
  if(follow.size>=128){
  const first=follow.keys().next().value!;
  finishFollow(follow.get(first)!,"capacity");follow.delete(first);
  }
  if(hidden&&fingerprints+hidden.size<=16384){item.hidden=hidden;fingerprints+=hidden.size;}
  fields.get(parent)!["omp.spotlight.followup.state"]="pending";
  follow.set(path,item);
  if(follow.size===1)sampleFollow();
 }
 function compareResult(ctx:Ctx,parent:Span,sp:Fields,visible:string,
  shaped:NonNullable<ReturnType<typeof spotlightResult>>,name:string,details:Fields,path?:string,rawTarget?:RawTarget,failed=false,proof?:ReadProof){
  const layout=name==="read"&&rawCut(sp)?!rawTarget?"other":rawTarget.joined?"joined":rawTarget.skill?"skill":rawTarget.local?"local":"single":undefined;
  const dims={"gen_ai.tool.name":name,...shaped.dims,...attributesForIds({"omp.spotlight.raw_layout":layout})};
  let hidden:Set<string>|undefined,notice:string|undefined,consistent=true,comparisonDims:Attr|undefined,selection:Bounds[]|undefined;
  if(cfg.config?.spotlightContent===true){
  const original=objectFields(sp.original),held=shaped.outcome==="held_out"||shaped.outcome==="gated";
  const intact=!failed&&rawTarget?.joined&&plainJoined(sp);
  const rejected=layout==="other"&&sp.original!=null||(layout==="joined"||intact)&&
  (!rawTarget?.snapshot||rawTarget.inputMismatch||rawTarget.snapshot!==joinedProof(details,sp));
  const before=rejected?{text:undefined,reason:"unverified_selection"}:spotlightSpill(ctx,sid,original.url,spillSession);
  const declared=held?sp.plainChars:sp.outChars;
  const cleaned=!failed&&path&&name==="read"&&sp.tool===name&&!rawTarget?.joined&&proof?.expected===declared
  ?formattedRead(proof,visible,before.text??objectFields(details.displayContent).text):undefined;
  let display:ReturnType<typeof rawReadWindow>;
  if(name==="read"&&path&&rawTarget&&before.reason==="no_reference"&&
  (held||shaped.outcome==="applied"||intact)&&sp.original==null){
  const owner=comparisonOwner(ctx,sid,spillSession);
  if("reason" in owner)before.reason=owner.reason;
  else if(agentKind==="sub"&&!spillSession?.parent)before.reason="unverified_delegation";
  else display=rawReadWindow(details,sp,cleaned??visible,rawTarget,ctx.cwd,ompVersion,proof,undefined,owner.root);
  }
  selection=display?.ranges;
  const raw=before.text??display?.text;
  const proposed=rejected?undefined:display?.candidate?{text:display.candidate,reason:undefined}:held?(typeof original.shapedUrl==="string"&&original.shapedUrl===original.url?
  {reason:"duplicate_reference",text:undefined}:spotlightSpill(ctx,sid,original.shapedUrl,spillSession)):undefined;
  const plain=shaped.outcome==="unchanged"||held;
  let source=display?.text?(rawTarget?.joined?"plain":"read_display"):raw?"original":plain?"plain":"unavailable";
  const pair=start("spotlight.compare","CHAIN",parent);
  const a=fields.get(pair)!;
  const delegation=agentKind!=="sub"?"direct":
  !spillSession?.parent||"reason" in comparisonOwner(ctx,sid,spillSession)?"unverified":taskRoute;
  Object.assign(a,shaped.span,dims,{"omp.spotlight.delegation":delegation});
  if(rejected)a["omp.spotlight.raw_check"]="unverified";
  else if(layout==="joined"&&rawTarget&&before.text){
  const check=path?rawReadWindow(details,sp,visible,rawTarget,ctx.cwd,ompVersion,proof,before.text):undefined;
  if(!check?.text)a["omp.spotlight.raw_check"]="unverified";
  else if(held&&proposed?.text!==check.candidate)a["omp.spotlight.raw_check"]="candidate_mismatch";
  else{
  a["omp.spotlight.raw_check"]="verified";
  selection=check.ranges;
  }
  }
  const described=raw&&cleaned||visible;
  notice=deliveryNotice(ctx.cwd,name,details,sp,described,before.text,failed)??columnNotice(name,details,sp,described,before.text);
  consistent=deliveryEvidence(a,sp,visible,proof,raw,notice);
  if(raw&&cleaned&&(cleaned.length===declared||notice)){
  a["omp.spotlight.delivery_change"]="control_cleanup";
  consistent=true;
  }
  if(a["omp.spotlight.raw_check"]&&a["omp.spotlight.raw_check"]!=="verified")consistent=false;
  if(!consistent)notice=undefined;
  if(testedDelivery&&name==="bash"&&sp.tool===name&&a["omp.spotlight.delivery_change"]==="candidate_footer"&&
  a["omp.spotlight.delivery_stage"]==="at_result"&&typeof details.wallTimeNoticeEmitted==="boolean"&&
  mappedBashBody(sp,before.text,visible,proof,details.exitCode))a["omp.spotlight.delivery_change"]="mapped_body";
  if(notice)a["omp.spotlight.delivery_notice"]=notice;
  if(name==="read"&&sp.tool===name&&conflictWindow(details,sp,before.text,visible))a["omp.spotlight.source_notice"]="conflict";
  if(!raw&&(held||shaped.outcome==="applied"))a["omp.spotlight.original_missing_reason"]=display?.missing??before.reason??"empty_artifact";
  if(a["omp.spotlight.raw_check"]==="unverified"){
  a["omp.spotlight.original_missing_reason"]="unverified_selection";
  source="unavailable";
  }else addText(pair,"input.value",raw||(plain?visible:undefined));
  a["omp.spotlight.source"]=source;
  addText(pair,"output.value",visible);
  if(proposed&&!proposed.text)a["omp.spotlight.candidate_missing_reason"]=proposed.reason??"empty_artifact";
  else if(proposed?.text){
  if(layout==="joined"&&!display?.candidate&&a["omp.spotlight.raw_check"]!=="verified")
  a["omp.spotlight.candidate_missing_reason"]="content_mismatch";
  else{
  a["omp.spotlight.candidate_source"]=display?.candidate?"raw_reconstructed":"artifact";
  addText(pair,"omp.spotlight.candidate",proposed.text);
  }
  }
  if(typeof original.heat==="string"&&/^[0-9-]{1,5000}$/.test(original.heat))a["omp.spotlight.heat"]=original.heat;
  if(typeof original.why==="string"&&/^[asncbfr-]{1,5000}$/.test(original.why))a["omp.spotlight.why"]=original.why;
  const ranking=spotlightRanking(original);
  if(ranking)a["omp.spotlight.ranking"]=ranking;
  const ranges=original.kept;
  if(Array.isArray(ranges)&&ranges.length<=5000&&ranges.every(v=>Array.isArray(v)&&v.length===2&&v.every(Number.isSafeInteger))){
  a["omp.spotlight.kept"]=JSON.stringify(ranges);
  if(raw!==undefined&&(!rawTarget?.joined||consistent))hidden=hiddenLines(raw,ranges);
  }
  const first=num(original.start),lines=num(original.lines);
  if(first!==undefined)a["omp.spotlight.start"]=first;
  if(lines!==undefined)a["omp.spotlight.lines"]=lines;
  const diagnostic=name==="read"&&sp.tool===name&&!failed?shortRead(sp,details,visible,proof):undefined;
  const quality=finish(pair,{},false,diagnostic)??captureQuality(a,true);
  comparisonDims={...dims,...quality,
  "omp.agent.role":agentKind==="sub"?"sub":"main","omp.spotlight.source":source,
  "omp.spotlight.delegation":delegation};
  }
  return {hidden,notice,consistent,comparisonDims,ranges:consistent?selection:undefined};
 }
 function summarizeRun(s:Span,status:CaptureStatus,incomplete:boolean){
  if(status==="unknown"&&!stats.responses)return;
  const done=status==="ok"&&terminal==="stop"&&!incomplete,known=stats.responses>0;
  const outcome=incomplete?"incomplete":terminal??status,role=agentKind==="sub"?"sub":"main";
  const dims={"omp.agent.role":role,"omp.run.outcome":outcome,"gen_ai.request.model":stats.model||"unknown",
  "gen_ai.provider.name":stats.provider||"unknown"};
  const cost=known&&!stats.unpriced?stats.usd:undefined,tokens=known&&!stats.missing?stats.tokens:undefined;
  const ms=Math.max(0,Date.now()-Number(BigInt(s.startTimeUnixNano)/1000000n));
  const series={"omp.run.measured":1,"omp.run.completed":Number(done),"omp.run.duration_ms":ms,
  "omp.run.turns":stats.turns,"omp.run.tools":stats.calls,"omp.run.repeats":stats.repeats,
  "omp.run.tool_errors":stats.failed,"omp.run.retries":stats.retries,"omp.run.fallbacks":stats.fallbacks,
  "omp.run.spawned":stats.spawned,"omp.run.parallel_peak":stats.peak,"omp.run.tokens":tokens,"omp.run.cost_usd":cost,
  "omp.run.priced_completions":done&&cost!==undefined?1:undefined,"omp.run.completed_cost_usd":done?cost:undefined,
  "omp.eval.complete_reply":Number(done&&stats.finalText),
  "omp.eval.clean_run":Number(done&&stats.failed===0&&stats.retries===0&&stats.fallbacks===0)};
  const a=fields.get(s)!;
  for(const [k,v] of Object.entries(series))if(v!==undefined)a[k]=v;
  Object.assign(a,dims,{"omp.eval.outcome":outcome});
  recordMetrics(series,s.startTimeUnixNano,dims,s.traceId,true);
 }
 type PendingReply={span:Span;attrs:Attr;row:UsageEvent;manager:Manager;
  timestamp:number;before?:string;stop?:StopLabel;failed:boolean;series:Record<string,number|undefined>;dims:Attr};
 let pendingReply:PendingReply|undefined,turnLeaf:string|undefined;
 function persistedReply(p:PendingReply){
  const {manager,row}=p;
  try{
  if(!row.session||manager.getSessionId()!==row.session)return;
  let id=hostId(manager.getLeafId());
  for(let i=0;i<32&&id&&id!==p.before;i++){
  const entry=manager.getEntry(id);
  if(!entry||entry.id!==id)return;
  if(entry.type==="message"&&entry.message.role==="assistant"){
  const m=entry.message;
  if(m.timestamp===p.timestamp&&m.stopReason===p.stop&&
  (!row.responseId||m.responseId===row.responseId)&&(!row.requestId||!m.requestId||m.requestId===row.requestId)&&
  (!label(m.model)||m.model===row.model)&&(!label(m.provider)||m.provider===row.provider))return {id,prompt:num(m.contextSnapshot?.promptTokens)};
  return;
  }
  id=hostId(entry.parentId);
  }
  }catch{
  }
 }
 function finishChat(span:Span,a:Attr,failed:boolean,series:PendingReply["series"],dims:Attr){
  const quality=finish(span,a,failed);
  recordMetrics(series,span.startTimeUnixNano,dims,span.traceId,false,{
  "omp.agent.role":agentKind==="sub"?"sub":"main","omp.input.source":a["omp.input.source"],
  "omp.input.capture":quality?.["omp.input.capture"]??"buffer_full",
  "omp.input.reason":quality?.["omp.input.reason"]??"queue_limit","omp.output.kind":a["omp.output.kind"],
  ...(a["omp.response.access_reason"]?{"omp.response.access_reason":a["omp.response.access_reason"]}:{}),
  ...(a["omp.response.failure"]?{"omp.response.failure":a["omp.response.failure"]}:{}),
  "omp.cache.price_source":a["omp.cache.price_source"],
  ...(a["omp.input.notice"]?{"omp.input.notice":a["omp.input.notice"]}:{})});
 }
 function settleReply(){
  const p=pendingReply;if(!p)return;
  pendingReply=undefined;
  if(!fields.has(p.span)||!active())return;
  const entry=persistedReply(p);
  if(entry){
  p.row.entryId=entry.id;p.attrs["omp.entry.id"]=entry.id;p.attrs["omp.entry.link"]="matched";
  if(entry.prompt!==undefined&&!p.attrs["omp.tokens_missing"]){
  p.attrs["omp.context.source"]="journal";
  p.series["omp.context.tokens"]=p.attrs["omp.context.tokens"]=p.row.contextTokens=entry.prompt;
  }
  }
  finishChat(p.span,p.attrs,p.failed,p.series,p.dims);saveUsage(p.row);
 }
 function readEntry(ctx:Ctx){
  try{return hostId(ctx.sessionManager?.getLeafId?.());}catch{return;}
 }
 function identify(ctx:Ctx){
  try{sid=hostId(ctx.sessionManager?.getSessionId?.());}catch{sid=undefined;}
  inputOwner=currentManager=ctx.sessionManager?new WeakRef(ctx.sessionManager):undefined;
  root=sid;entryId=readEntry(ctx);
  agentId=hostId(ctx.agent?.id);parentAgentId=hostId(ctx.agent?.parentId);
  agentKind=label(ctx.agent?.kind);agentName=hostId(ctx.agent?.name);agentDepth=num(ctx.agent?.depth);
  taskRoute="unreported";
  if(agentKind==="sub"&&cfg.config?.spotlightContent&&ctx.cwd)try{
  const local=validationDirectory(canon(ctx.cwd),cfg)?cfg.config.validationProject:cfg.config.project;
  taskRoute=project===local?"matched":"inherited";
  }catch{
  }
  try{
  parentRef=ctx.sessionManager?.getHeader?.()?.parentSession;
  sessionFile=ctx.sessionManager?.getSessionFile?.();
  }catch{parentRef=sessionFile=undefined;}
 }
 function lane(entryId:string|undefined){
  return {sid,root,entryId,agentId,agentName,agentKind,parentAgentId,agentDepth};
 }
 function start(name:string,kind:string,parent?:Pick<Span,"traceId"|"spanId">,client=false,event?:object){
  return newSpan(lane(entryId),name,kind,parent,client,event);
 }
 function unlinkParent(){
  if(spillSession)spillSession.activeRun=undefined;
  for(const key of links)if(activeParents.get(key)===runRef)activeParents.delete(key);
  runRef=undefined;
  links.length=0;
 }
 function saveUsage(row:UsageEvent){
  if(!cfg.settingsFile)return;
  try{
  const {write}=localUsage(cfg,row);
  if(write==="saturated")reportUsageLoss(true);
  else if(write==="deferred"){usageDeferred++;usageState="busy";}
  else usageState=write==="cleanup failed"?"maintenance incomplete":"ready";
  }catch{reportUsageLoss(false);}
 }
 function observeEntry(kind:string,raw:Fields){
  const d=objectFields(raw.data),at=isoTime(raw.timestamp),started=Number.isFinite(at)?String(BigInt(at)*1000000n):now(),trace=run?.traceId;
  const emit=(values:Record<string,number|undefined>,dims:Attr)=>recordMetrics(values,started,dims,trace);
  if(kind==="shake-delta-v1"){
  if(raw.type!=="custom"||!Array.isArray(d.ops)||!Number.isSafeInteger(d.at))return;
  const m=objectFields(d.marker),method=m.method,trigger=m.trigger;
  const action=method==="shake"||method==="spotlight"?method:"unknown";
  const cause=trigger==="idle-timer"||trigger==="cold-resume"||trigger==="model-switch"||trigger==="shake"?trigger:"unknown";
  emit({"omp.compaction.delta.passes":1,"omp.compaction.delta.edits":d.ops.length,
  "omp.compaction.delta.freed_tokens":Number.isSafeInteger(m.tokensFreed)?num(m.tokensFreed):undefined},
  {"omp.compaction.action":action,"omp.compaction.trigger":cause});
  }else if(kind==="spotlight:shape"){
  const r=objectFields(d.spotlight),calls=Number.isSafeInteger(r.calls)?num(r.calls):undefined;
  const reported=Number.isSafeInteger(r.failures)?num(r.failures):undefined,failures=reported??0;
  const dims={"gen_ai.tool.name":label(d.tool)??"unknown","omp.spotlight.use":"shape",
  "omp.spotlight.rank.price":priceEvidence(r.costUsd)};
  const call=toolId(d.toolCallId),open=call?tools.get(call):undefined;
  const closed=call?rankParents.get(call):undefined,late=call?lateCalls.get(call):undefined;
  let ad=call?advisors.get(call):undefined;
  if(call&&ad&&run&&late&&!ad.ranked&&late.from>=Math.round(Number(run.startTimeUnixNano)/1e6)){
  if(ad.conflict||ad.name!==late.name)late.conflict=true;
  advisors.delete(call);ad=undefined;
  }
  const job=call?launches.get(call):undefined,reason=call?retired.get(call):undefined;
  if(reason==="resolved"&&d.tool==="bash")return;
  const wrongOwner=job&&(job.session!==sid||job.manager.deref()!==currentManager?.deref());
  const conflict=(Number(!!job)+Number(!!open)+Number(!!closed)+Number(!!ad)>1)||ad?.conflict;
  const parent=reason||wrongOwner||conflict?undefined:
  job?(d.tool==="bash"?job:undefined):
  ad?(!ad.ranked&&ad.name===d.tool?ad.span:undefined):
  closed?(closed.name===d.tool?closed:undefined):
  open&&!open.rank.status&&open.name===d.tool?open.span:undefined;
  const why=reason??(!call?"no_call_id":wrongOwner?"session_mismatch":conflict?"ambiguous":
  parent?(job?"background":ad?"advisor":"foreground"):job||open||closed||ad?"tool_mismatch":"missing_parent");
  const owner=!parent?"unknown":ad?"advisor":agentKind==="sub"?"sub":"main";
  const scoring=failures?"failed":calls===0?"zero_calls":calls&&reported===0?"scored":"unknown";
  const attrs:Attr=attributesForIds({"omp.entry.id":hostId(raw.id)});
  if(calls||failures)attrs["omp.spotlight.rank.price"]=dims["omp.spotlight.rank.price"];
  if(reported!==undefined)attrs["omp.spotlight.rank.failures"]=reported;
  if(calls!==undefined)attrs["omp.spotlight.rank.calls"]=calls;
  for(const [k,value] of Object.entries({"rank.duration_ms":r.ms,"rank.cost_usd":r.costUsd,
  "rank.tokens":r.tokens,"shape.duration_ms":d.ms})){
  const n=num(value);
  if(n!==undefined)attrs["omp.spotlight."+k]=n;
  }
  const causes=new Map<string,number>();
  let remaining=failures;
  for(const [cause,value] of Object.entries(objectFields(r.failureCauses)).slice(0,8)){
  if(!remaining)break;
  const count=num(value);
  if(!count||!Number.isSafeInteger(count)||count>remaining)continue;
  const known=/^(?:timeout|no_credential|transport|bad_reply|rate_limited|policy|payload_too_large|waitlisted|forbidden|http_[45]\d{2})$/.test(cause);
  const key=known?cause:"other";
  causes.set(key,(causes.get(key)??0)+count);
  remaining-=count;
  }
  if(remaining)causes.set("unknown",remaining);
  if(failures)attrs["omp.spotlight.failure_cause"]=causes.size===1?[...causes.keys()][0]:"mixed";
  const q:Shape={call,name:dims["gen_ai.tool.name"],at,started,ms:num(d.ms),scoring,attrs,trace,
  rerank:!!(calls||failures),failed:failures>0};
  if(call&&why==="missing_parent"&&armedAt&&lastRun&&at>=lastRun.end&&at<=Date.now()+1000&&
  (!run||at<Number(run.startTimeUnixNano)/1e6||lateCalls.has(call))&&label(d.tool)){
  if(lateSeen.get(call)===at)return;
  if(!lastRun.manager?.deref()||lastRun.manager.deref()!==currentManager?.deref())publishShape(q,"session_mismatch");
  else if(lateSeen.has(call))publishShape(q,"ambiguous");
  else if(lateShapes.size>=128)publishShape(q,"capacity");
  else{
  if(lateSeen.size>=256)lateSeen.delete(lateSeen.keys().next().value!);
  lateSeen.set(call,at);
  lateShapes.set(call,{...q,after:lastRun.end,deadline:Date.now()+15000,manager:lastRun.manager});
  }
  }else publishShape(q,why,owner,parent);
  if(call&&parent){
  if(job)retire(call,"resolved");
  rankParents.delete(call);
  const rank=closed?.rank??open?.rank;
  if(rank){
  rank.status=scoring;rank.calls=calls;rank.ms=num(r.ms);
  if(closed)attribute(rank);
  }
  if(ad){
  ad.ranked=true;
  if(ad.span.endTimeUnixNano)completeAdvisor(call,ad);
  }
  }
  if(!calls&&!failures)return;
  emit({"omp.spotlight.rank.calls":calls,"omp.spotlight.rank.tokens":num(r.tokens),
  "omp.spotlight.rank.cost_usd":num(r.costUsd),"omp.spotlight.rank.duration_ms":num(r.ms)},dims);
  for(const [cause,count] of causes)
  emit({"omp.spotlight.rank.failures":count},{...dims,"omp.spotlight.failure_cause":cause});
  }else if(kind==="spotlight:find"){
  const dims={"gen_ai.tool.name":"find","omp.spotlight.use":"find","omp.spotlight.rank.price":priceEvidence(d.spotlightCostUsd)};
  emit({"omp.spotlight.rank.calls":1,"omp.spotlight.rank.tokens":num(d.spotlightTokens),
  "omp.spotlight.rank.cost_usd":num(d.spotlightCostUsd),"omp.spotlight.rank.duration_ms":num(d.spotlightMs)},dims);
  if(d.ranker==="judge")emit({"omp.spotlight.rank.failures":1},{...dims,"omp.spotlight.failure_cause":"judge_fallback"});
  }else if(kind==="tool_approval_requested"){
  const requested=isoTime(d.requestedAt);
  if(approvals.size<256&&typeof d.toolCallId==="string"&&Number.isFinite(requested))approvals.set(d.toolCallId,requested);
  }else if(kind==="tool_approval_resolved"){
  const requested=typeof d.toolCallId==="string"?approvals.get(d.toolCallId):undefined;
  if(typeof d.toolCallId==="string")approvals.delete(d.toolCallId);
  const wait=requested===undefined?undefined:num(isoTime(d.resolvedAt)-requested);
  emit({"omp.tool.approvals":1,"omp.tool.approval.wait_ms":wait},{"gen_ai.tool.name":label(d.toolName)??"unknown",
  "omp.approval.outcome":d.approved===true?"approved":"denied"});
  }else if(kind==="model_change"){
  emit({"omp.model.changes":1},{"omp.model.role":label(raw.role)??"default",
  "omp.model.change.trigger":label(objectFields(raw.fallback).trigger)??"none"});
  }else if(kind==="thinking_level_change"){
  emit({"omp.thinking.changes":1},{"omp.thinking.level":label(raw.thinkingLevel)??"off"});
  }
 }
 type ModelEntry=Extract<ReturnType<Manager["getEntries"]>[number],{type:"model_usage"}>;
 type AdvisorSource={sid:string;at:number;requestId?:string;responseId?:string;http?:number;classification?:string};
 let lastRun:(RunRef&{start:number;end:number;manager?:WeakRef<Manager>})|undefined;
 function auxiliary(item:Omit<ModelEntry,"type"|"usage">&{usage:unknown},source?:AdvisorSource){
  const id=hostId(item.id),purpose=label(item.purpose)??"other";
  if(!id)return;
  const parent=source&&run&&source.at>=Math.round(Number(run.startTimeUnixNano)/1e6)?run:
  source&&lastRun&&source.at>=lastRun.start&&source.at<=lastRun.end?lastRun:undefined;
  const s=source?newSpan({...advisorIdentity(),sid:source.sid},"llm.auxiliary","LLM",parent,true):
  start("llm.auxiliary","LLM",run,true);
  const model=label(item.model)??"unknown",provider=label(item.provider)??"unknown",stop=item.stopReason;
  const usage=objectFields(item.usage),u=usage.tokensMissing?undefined:usage;
  const status=responseStatus(stop);
  if(status==="unknown")s.status={code:0};
  const durationMs=num(item.duration),ttftMs=num(item.ttft),usd=num(objectFields(u?.cost).total);
  const ended=isoTime(item.timestamp);
  if(Number.isFinite(ended)){
  s.endTimeUnixNano=String(BigInt(ended)*1000000n);
  s.startTimeUnixNano=source?String(BigInt(source.at)*1000000n):String(BigInt(ended)*1000000n-BigInt(Math.round((durationMs??0)*1e6)));
  }
  const input=num(u?.input),output=num(u?.output),cacheRead=num(u?.cacheRead),cacheWrite=num(u?.cacheWrite);
  const tokens=num(u?.totalTokens),reasoningTokens=num(u?.reasoningTokens);
  const message=status==="error"&&typeof item.errorMessage==="string"?item.errorMessage.slice(0,513):"";
  const evidence=status==="error"?source?.classification||message:"";
  const reported=httpPrefix.exec(evidence)?.[1];
  const code=status==="error"&&source?.http?String(source.http):reported??httpPrefix.exec(message)?.[1];
  const detail=reported&&reported!==code?"":evidence;
  const error=detail.slice(0,512);
  let limit:string|undefined;
  if(code==="429"){
  const quota=/\b(?:insufficient[_ -]quota|no (?:remaining )?quota|quota[_ -](?:exceeded|exhausted|depleted)|(?:exceeded|exhausted)(?: your| the)?(?: current)? quota)\b/i.test(error);
  const throttle=/\b(?:rate[_ -]limit(?:ed|ing)?(?:[_ -]exceeded)?|throttl(?:e|ed|ing)|(?:requests?|tokens?) per (?:second|minute))\b/i.test(error);
  limit=quota&&throttle?"conflict":quota?"quota":throttle?"throttle":"unspecified";
  }
  const outcome=code==="429"?(limit==="quota"?"quota":"rate_limited"):status;
  const dims:Attr={"omp.usage.purpose":purpose,"gen_ai.provider.name":provider,"gen_ai.request.model":model,"omp.usage.outcome":outcome};
  if(limit)dims["omp.usage.limit_reason"]=limit;
  const access:Attr=code==="403"?{"omp.response.access_reason":accessReason(provider,detail)}:{};
  const a:Attr={...dims,...access,"omp.entry.id":id,"gen_ai.operation.name":item.judgment?"judgment":"chat","omp.stop_reason":stop,
  "llm.model_name":model,"llm.provider":provider,
  ...attributesForIds({"omp.entry.parent_id":hostId(item.parentId),"omp.model.role":label(item.role),"omp.api":label(item.api)})};
  if(code)a["http.response.status_code"]=Number(code);
  if(source)Object.assign(a,{"omp.usage.source":"advisor_transcript"},attributesForIds({
  "gen_ai.response.request_id":source.requestId,"gen_ai.response.id":source.responseId}));
  if(usage.tokensMissing)a["omp.tokens_missing"]=true;
  if(input!==undefined)a["llm.token_count.prompt"]=a["gen_ai.usage.input_tokens"]=input+(cacheRead??0)+(cacheWrite??0);
  if(output!==undefined)a["llm.token_count.completion"]=a["gen_ai.usage.output_tokens"]=output;
  if(cacheRead!==undefined)a["llm.token_count.prompt_details.cache_read"]=a["gen_ai.usage.cache_read.input_tokens"]=cacheRead;
  if(cacheWrite!==undefined)a["llm.token_count.prompt_details.cache_write"]=a["gen_ai.usage.cache_creation.input_tokens"]=cacheWrite;
  if(reasoningTokens!==undefined)a["llm.token_count.completion_details.reasoning"]=a["gen_ai.usage.reasoning.output_tokens"]=reasoningTokens;
  if(tokens!==undefined)a["llm.token_count.total"]=tokens;
  if(usd!==undefined)a["omp.cost.usd"]=usd;
  if(ttftMs!==undefined)a["gen_ai.response.time_to_first_chunk"]=ttftMs/1000;
  if(durationMs!==undefined)a["omp.llm.duration_ms"]=durationMs;
  if((purpose==="cache-warm"||purpose==="cache-warm:extension-override")&&typeof item.cacheRefresh?.hit==="boolean"){
  const hit=item.cacheRefresh.hit;
  a["omp.cache.refresh_hit"]=hit;
  recordMetrics({"omp.cache.refreshes":1},s.startTimeUnixNano,{...dims,"omp.cache.result":hit?"hit":"miss"},s.traceId);
  }
  if(item.judgment){
  a["omp.judgment.answers"]=Object.keys(item.judgment.answers).length;
  a["omp.judgment.cached"]=item.judgment.cached??0;
  }
  if(!source){
  addText(s,"input.value",item.completion?.prompt);addText(s,"output.value",item.completion?.reply);
  if(code!=="403"&&reported!=="403")addText(s,"omp.error",item.errorMessage);
  }
  saveUsage({id,purpose,time:item.timestamp,entryId:id,session:source?.sid??sid,
  agentId:source?"advisor":agentId,parentAgentId:source?agentId:parentAgentId,trace:s.traceId,spanId:s.spanId,
  requestId:source?.requestId,responseId:source?.responseId,
  provider,model,project,status,stopReason:stop,durationMs,ttftMs,input,output,cacheRead,cacheWrite,tokens,reasoningTokens,usd});
  const nativeStart=Number.isFinite(ended)&&(source||durationMs!==undefined)&&BigInt(s.startTimeUnixNano)<=BigInt(now());
  recordMetrics({"omp.auxiliary.calls":1,"omp.auxiliary.cost_usd":usd,"omp.auxiliary.tokens":tokens,
  "omp.auxiliary.cache_read_tokens":cacheRead,"omp.auxiliary.cache_write_tokens":cacheWrite,
  "omp.auxiliary.duration_ms":durationMs,"omp.auxiliary.ttft_ms":ttftMs},s.startTimeUnixNano,
  {...dims,"omp.usage.start":nativeStart?"native":"unknown"},s.traceId,false,access);
  finish(s,a,isFailure(status));
  return s;
 }
 type AdvisorCursor={dev:number;ino:number;offset:number;id?:string;batch?:{entry:string;tail:string;ids:Set<string>}};
 const advisorOffsets=new Map<string,AdvisorCursor>();
 let armedAt=0,nextAdvisorPoll=0,advisorPending=false;
 function advisorEntry(line:string,conversation:string,cursor:AdvisorCursor){
  const row=objectFields(JSON.parse(line)),m=objectFields(row.message);
  const id=hostId(row.id),at=num(m.timestamp),end=isoTime(row.timestamp),stop=m.stopReason;
  const prior=cursor.batch;
  cursor.batch=undefined;
  if(row.type!=="message"||!id||!at||!Number.isSafeInteger(at)||at<armedAt||!Number.isFinite(end)||
  end<at||end>Date.now()+1000||typeof row.timestamp!=="string")return;
  if(m.role==="toolResult"){
  const call=toolId(m.toolCallId),item=call&&lateCalls.get(call);
  if(!item)return;
  if(!prior||prior.tail!==row.parentId||prior.ids.has(id)||
  item.entry!==prior.entry||conversation!==item.conversation||
  item.name!==m.toolName||typeof m.isError!=="boolean"||item.result||at<item.from||end-item.from>300000){
  item.conflict=true;return;
  }
  item.result={id,parentId:prior.tail,end,failed:m.isError};
  prior.ids.add(id);prior.tail=id;cursor.batch=prior;
  return;
  }
  if(m.role!=="assistant"||!stopLabel(stop))return;
  const key=JSON.stringify([conversation,id]);
  if(journalSeen.has(key))return;
  journalSeen.add(key);
  const parent=auxiliary({id,parentId:hostId(row.parentId)??null,timestamp:row.timestamp,purpose:"advisor",
  provider:label(m.provider)??"unknown",model:label(m.model)??"unknown",api:label(m.api)??"unknown",
  stopReason:stop,usage:m.usage??{tokensMissing:true},duration:num(m.duration),ttft:num(m.ttft),
  errorMessage:typeof m.errorMessage==="string"?m.errorMessage.slice(0,513):undefined},
  {sid:conversation,at,requestId:hostId(m.requestId),responseId:hostId(m.responseId),
  http:typeof m.errorStatus==="number"&&Number.isInteger(m.errorStatus)&&m.errorStatus>=400&&m.errorStatus<=599?m.errorStatus:undefined,
  classification:typeof m.errorClassificationMessage==="string"?m.errorClassificationMessage.slice(0,513):undefined});
  if(!parent||parent.parentSpanId||!agentId||!lastRun||stop!=="toolUse"||
  !Array.isArray(m.content)||m.content.length>256)return;
  const request=hostId(m.requestId);
  if(request){
  if(!requests.has(request)&&requests.size>=256)requests.delete(requests.keys().next().value!);
  requests.set(request,requests.has(request)?"":id);
  }
  cursor.batch={entry:id,tail:id,ids:new Set([id])};
  for(const part of m.content){
  if(part?.type!=="toolCall")continue;
  const call=toolId(part.id),name=label(part.name);
  if(!call||!name)continue;
  if(at<=(lateShapes.get(call)?.after??lastRun.end))continue;
  const old=lateCalls.get(call);
  if(old){old.conflict=true;continue;}
  if(lateCalls.size>=128)lateCalls.delete(lateCalls.keys().next().value!);
  lateCalls.set(call,{conversation,entry:id,request,from:end,name,
  parent:{traceId:parent.traceId,spanId:parent.spanId,session:root}});
  }
 }
 function advisorUsage(manager:Manager,baseline=false){
  if(cfg.config?.advisorUsage!==true||!sid)return;
  if(baseline){advisorOffsets.clear();armedAt=Date.now();}
  if(!armedAt)return;
  nextAdvisorPoll=Date.now()+10000;
  const safe=(st:ReturnType<typeof lstatSync>)=>process.platform==="win32"||
  !!st&&st.uid===process.getuid?.()&&(Number(st.mode)&0o022)===0;
  try{
  const file=manager.getSessionFile?.(),owner=manager.getHeader?.();
  if(!file?.endsWith(".jsonl")||!isAbsolute(file)||sessionFile&&file!==sessionFile||
  manager.getSessionId()!==sid||owner?.id!==sid||!owner.cwd)return;
  const dir=file.slice(0,-6),folder=statOrMissing(dir);
  if(!folder||!folder.isDirectory()||!safe(folder))return;
  const main=statOrMissing(file);
  if(!main?.isFile()||main.nlink!==1||!safe(main))return;
  directory(dir);
  let budget=4*1024*1024,files=0;
  for(const name of readdirSync(dir)){
  if(!/^__advisor(?:\.[a-zA-Z0-9_-]{1,100})?\.jsonl$/.test(name))continue;
  if(++files>32||budget<=0){warnings++;break;}
  try{
  const path=join(dir,name),st=lstatSync(path);
  if(!st.isFile()||st.nlink!==1||!safe(st))continue;
  let cursor=advisorOffsets.get(name);
  if(!cursor){
  if(advisorOffsets.size>=32)continue;
  cursor={dev:st.dev,ino:st.ino,offset:baseline?st.size:0};
  advisorOffsets.set(name,cursor);
  }
  if(st.dev!==cursor.dev||st.ino!==cursor.ino||st.size<=cursor.offset)continue;
  const fd=openSync(path,constants.O_RDONLY|(constants.O_NOFOLLOW??0)|(constants.O_NONBLOCK??0));
  try{
  const matches=(s:typeof st)=>s.dev===st.dev&&s.ino===st.ino&&s.isFile()&&s.nlink===1&&safe(s)&&s.size>=st.size;
  if(!matches(fstatSync(fd)))continue;
  const read=(offset:number,size:number)=>{
  const buf=Buffer.alloc(size);
  if(readSync(fd,buf,0,size,offset)!==size)throw Error();
  return buf;
  };
  const lines=read(0,Math.min(st.size,16384)).toString("utf8").split("\n",3);
  if(lines.length<2)continue;
  const first=objectFields(JSON.parse(lines[0]));
  const head=first.type==="title"&&lines.length===3?objectFields(JSON.parse(lines[1])):first;
  const id=hostId(head.id);
  if(head.type!=="session"||head.version!==3||!id||id===sid||head.cwd!==owner.cwd||head.parentSession||
  cursor.id&&cursor.id!==id)continue;
  cursor.id=id;
  const bytes=read(cursor.offset,Math.min(budget,st.size-cursor.offset));
  budget-=bytes.length;
  if(!matches(fstatSync(fd))||!matches(lstatSync(path))||directory(dir)!==dir)continue;
  let start=0;
  for(let end=bytes.indexOf(10);end>=0;end=bytes.indexOf(10,start)){
  try{advisorEntry(bytes.toString("utf8",start,end),id,cursor);}catch{cursor.batch=undefined;warnings++;}
  start=end+1;
  }
  cursor.offset+=start;
  if(!start&&bytes.length===4*1024*1024){cursor.batch=undefined;cursor.offset=st.size;warnings++;}
  }finally{closeSync(fd);}
  }catch{warnings++;}
  }
  }catch{warnings++;alert("advisor usage unavailable");}
 }
 function pollIdle(){
  const sessionManager=currentManager?.deref();
  if(!run&&sid&&journalReady&&sessionManager)journal({sessionManager});
 }
 function pollRanks(ctx?:Pick<Ctx,"sessionManager">){
  if(!ctx&&advisorPending&&!run){advisorPending=false;pollIdle();}
  else if(!ctx&&armedAt&&(lateShapes.size||run&&Date.now()>=nextAdvisorPoll)){
  const manager=currentManager?.deref();
  if(manager)advisorUsage(manager);
  settleAdvisors();
  }
  if(!journalReady||!launches.size&&!pendingJobs.size&&(!run||!ctx&&!rankBatch&&!rankParents.size&&!tools.size&&!advisors.size))return;
  const sessionManager=ctx?.sessionManager??currentManager?.deref();
  if(sessionManager)journal(ctx??{sessionManager},false,true);
 }
 function reloadScope(){
  if((ompVersion!=="19.8.15"&&ompVersion!=="19.8.16")||agentKind!=="main"||agentDepth!==0||!sid||!agentId||parentAgentId||sid!==root)return;
  return digest(JSON.stringify([version,ompVersion,spillScope,project,cfg.cwd,cfg.caps,
  sid,sessionFile,agentId,agentName,agentDepth]));
 }
 function launchRecord(raw:unknown){
  const entry=objectFields(raw),msg=objectFields(entry.message);
  if(entry.type!=="message"||msg.role!=="toolResult"||msg.toolName!=="bash"||msg.isError)return;
  const job=objectFields(objectFields(msg.details).async),id=bashId(job,agentId),call=toolId(msg.toolCallId);
  if(!id||!call||job.state!=="running"||!hostId(entry.id))return;
  if(typeof entry.timestamp!=="string"||!Number.isFinite(Date.parse(entry.timestamp)))return;
  return {call,hash:digest(id),proof:digest(JSON.stringify([entry.id,entry.parentId,entry.timestamp,id,call,job.ownerId]))};
 }
 function suspend(ctx:Ctx){
  const scope=reloadScope(),manager=ctx.sessionManager;
  if(!scope||!pendingJobs.size||!journalReady||!owns(ctx)||manager!==currentManager?.deref()||
  !allowed(ctx,cfg)||!active())return;
  const entries=manager.getEntries(),offset=entries.length,tail=hostId(entries.at(-1)?.id);
  if(!tail||ledgerCursor.offset!==offset||ledgerCursor.tail!==tail)return;
  const store=reloadStore(true);
  if(!store||store.has(manager))return;
  const matches=new Map<string,ReloadLink|null>();
  for(let i=Math.max(0,offset-4096);i<offset;i++){
  const found=launchRecord(entries[i]);
  if(!found)continue;
  const {hash,call,proof}=found,item=pendingJobs.get(hash);
  if(!item||item.call!==call||item.fenced||item.ticket||item.manager.deref()!==manager||
  item.session!==sid||Array.from(handoffs).some(t=>t.hash===hash))continue;
  const {traceId,spanId,at,failure}=item;
  matches.set(hash,matches.has(hash)?null:Object.freeze({index:i,proof,traceId,spanId,at,
  entryId:item.lane.entryId,failure:failure&&Object.freeze({...failure})}));
  }
  const links=Array.from(matches.values()).filter((v):v is ReloadLink=>!!v);
  if(!links.length)return;
  Object.freeze(links);
  store.set(manager,Object.freeze({scope,at:Date.now(),offset,tail:digest(tail),links}));
  for(const [key,link] of matches)if(link)pendingJobs.delete(key);
  recordMetrics({"omp.bash.background_reload":links.length},now(),{"omp.job.outcome":"offered"});
 }
 function restore(batch:ReloadBatch,entries:readonly unknown[],manager:JobContext["sessionManager"]){
  const stamp=Date.now(),{scope,at,offset,tail,links}=batch;
  if(!scope||scope!==reloadScope()||!Number.isSafeInteger(at)||stamp<at||stamp-at>60000||
  !Number.isSafeInteger(offset)||offset<1||offset>entries.length||entries.length-offset>4096||
  !Array.isArray(links)||!links.length||links.length>128||!Object.isFrozen(batch)||!Object.isFrozen(links))return;
  const end=hostId(objectFields(entries[offset-1]).id);
  if(!end||digest(end)!==tail)return;
  const recovered=new Map<string,PendingJob>(),calls=new Set<string>();
  for(const link of links){
  const {index,proof,traceId,spanId,at:start,entryId,failure}=link;
  if(!Object.isFrozen(link)||!Number.isSafeInteger(index)||index<0||index>=offset||
  !Number.isSafeInteger(start)||start>at||stamp-start>=3600000||!hexId(traceId)||
  typeof spanId!=="string"||!/^(?!0{16})[a-f0-9]{16}$/.test(spanId)||
  (entryId!==undefined&&!hostId(entryId)))return;
  const found=launchRecord(entries[index]);
  if(!found||found.proof!==proof||recovered.has(found.hash)||calls.has(found.call))return;
  if(failure&&(!Object.isFrozen(failure)||
  failure.timedOut!==undefined&&typeof failure.timedOut!=="boolean"||
  failure.exitCode!==undefined&&!nonzeroExit(failure.exitCode)||
  failure.timeoutSeconds!==undefined&&(!Number.isSafeInteger(failure.timeoutSeconds)||failure.timeoutSeconds<=0)))return;
  calls.add(found.call);
  recovered.set(found.hash,{session:sid!,manager:new WeakRef(manager),job:found.hash,call:found.call,
  traceId,spanId,at:start,lane:lane(entryId),failure,fenced:false,reloaded:true});
  }
  for(const [hash,item] of recovered){pendingJobs.set(hash,item);generations.add(hash);}
  recordMetrics({"omp.bash.background_reload":recovered.size},now(),{"omp.job.outcome":"resumed"});
  openJobs=-1;
  return offset;
 }
 function journal(ctx:JobContext,baseline=false,ranksOnly=false,batch?:ReloadBatch){
  const manager=ctx.sessionManager;
  if(!manager?.getEntries||!active())return;
  try{
  if(sid&&manager.getSessionId()!==sid)return;
  currentManager=new WeakRef(manager);
  if(!ranksOnly||advisorPending){advisorPending=false;advisorUsage(manager,baseline);}
  const entries=manager.getEntries();
  const cursor=ranksOnly?rankCursor:ledgerCursor;
  if(cursor.offset>entries.length||entries[cursor.offset-1]?.id!==cursor.tail){
  cursor.offset=0;
  if(!ranksOnly)spotlightSession=undefined;
  }
  const resume=baseline&&batch?restore(batch,entries,manager):undefined;
  if(baseline&&batch&&resume===undefined&&batch.scope&&batch.scope===reloadScope()&&
  Object.isFrozen(batch)&&Array.isArray(batch.links)&&Object.isFrozen(batch.links)&&
  batch.links.length>0&&batch.links.length<=128)
  recordMetrics({"omp.bash.background_unresolved":batch.links.length},now(),{"omp.job.outcome":"reload_cutoff"});
  if((resume!==undefined||!baseline&&journalReady)&&pendingJobs.size){
  for(let i=resume??cursor.offset;i<entries.length;i++){
  const entry=entries[i];
  if(entry.type==="custom"&&entry.customType==="job_result")jobFrame(objectFields(entry),manager);
  }
  }
  expireLaunches();
  if(baseline){
  spotlightSession=undefined;
  for(let i=entries.length-1;i>=0;i--){
  const raw=objectFields(entries[i]);
  if(raw.type!=="custom"||raw.customType!=="spotlight:session")continue;
  spotlightSession=objectFields(raw.data);break;
  }
  }
  for(;cursor.offset<entries.length;cursor.offset++){
  const item=entries[cursor.offset],raw=objectFields(item);
  const asyncResult=raw.type==="custom_message"&&raw.customType==="async-result";
  if(!ranksOnly&&!baseline&&journalReady&&runRef?.answers)observeAnswers(raw,asyncResult);
  const kind=raw.type==="custom"||asyncResult?raw.customType:raw.type;
  if((asyncResult||raw.type==="message")&&(!ranksOnly||!handoffs.size||ctx.getAsyncJobSnapshot))
  observeJobs(raw,asyncResult,(baseline||!journalReady)&&(resume===undefined||cursor.offset<resume),ctx);
  if(ranksOnly&&kind!=="spotlight:shape"&&kind!=="spotlight:find")continue;
  if(kind==="spotlight:session"){if(!baseline)spotlightSession=objectFields(raw.data);continue;}
  if(typeof kind!=="string"||!Object.hasOwn(journalKinds,kind)||journalSeen.has(item.id))continue;
  journalSeen.add(item.id);
  if(baseline||!journalReady)continue;
  if(item.type!=="model_usage"){observeEntry(kind,raw);continue;}
  if(item.purpose==="discarded-turn")continue;
  auxiliary(item);
  }
  cursor.tail=entries.at(-1)?.id;
  if(!ranksOnly)Object.assign(rankCursor,cursor);
  journalReady=true;rankBatch=0;settleWindows();settleAdvisors();sampleJobs();
  }catch{warnings++;alert("auxiliary usage unavailable");}
 }
 function close(status:CaptureStatus, incomplete=false){
  settleReply();turnLeaf=undefined;
  closeAnswers();
  if(incomplete){pollRanks();settleAdvisors(true);}
  settleWindows();
  const interrupted=incomplete||status==="error"||status==="aborted";
  for(const item of follow.values())finishFollow(item,interrupted?"interrupted":"run_end");
  for(const rank of cuts.keys())attribute(rank);
  if(follow.size){follow.clear();sampleFollow(true);}
  fingerprints=0;seenTools.clear();rankParents.clear();rankBatch=0;
  for(const {span,ranked} of advisors.values())if(ranked)finish(span,{"omp.incomplete":true},true);
  advisors.clear();
  for(const {span} of tools.values())finish(span,{"omp.incomplete":true},true);
  for(const s of [llm,turn,compact,retry])finish(s,{"omp.incomplete":true},true);
  tools.clear();llm=turn=compact=retry=undefined;
  if(run){
  const failed=status==="error"||status==="aborted";
  recordMetrics({"omp.runs":1,"omp.runs.failed":failed?1:undefined,"omp.sessions":sessionMetric?undefined:1},run.startTimeUnixNano,{},run.traceId,true);
  sessionMetric=true;
  summarizeRun(run,status,incomplete);
  if(status==="unknown")run.status={code:0};
  if(failed&&terminalHttp!==undefined)fields.get(run)!["http.response.status_code"]=terminalHttp;
  lastRun={traceId:run.traceId,spanId:run.spanId,manager:currentManager,start:Math.round(Number(run.startTimeUnixNano)/1e6),end:Date.now()};
  finish(run,{"gen_ai.operation.name":"invoke_agent","omp.incomplete":incomplete,"omp.run.status":status,
  ...(terminal?{"omp.stop_reason":terminal}:{})},failed);
  }
  previousReport=handoffPlan=undefined;
  unlinkParent();run=undefined;terminal=undefined;attempt=1;retrySettled=false;fallbackApplied=false;
  clearTurn();clearRequest();toolParents.clear();
 }
 function discardStream(reload=false){
  if(enabled){
  for(const item of pendingJobs.values())endJob(item.fenced?"ambiguous":reload?"reload_cutoff":"open",item);
  sampleJobs();
  }
  for(const item of pendingJobs.values())if(item.ticket)item.box?.delete(item.ticket);
  if(runRef?.answers){runRef.answers.closed=true;runRef.answers.pending.clear();}
  taskLaunches.clear();parentAnswers=undefined;
  handoffs=new Set();parentJobs=undefined;
  pendingJobs.clear();generations.clear();openJobs=0;
  noticeKeys.clear();advisorOffsets.clear();armedAt=0;advisorPending=false;lastRun=undefined;
  lateCalls.clear();lateShapes.clear();lateSeen.clear();requests.clear();
  previousReport=handoffPlan=undefined;
  pendingReply=undefined;turnLeaf=undefined;clearTurn();
  settling.length=0;cuts.clear();
  unlinkSpills(spillSession);spillSession=undefined;inputOwner=currentManager=undefined;rankBatch=0;
  follow.clear();fingerprints=0;seenTools.clear();rankParents.clear();lastSystem=undefined;systemChanged=undefined;stats=runStats();
  spotlightSession=undefined;approvals.clear();advisors.clear();launches.clear();retired.clear();
  unlinkParent();tools.clear();toolParents.clear();run=turn=llm=compact=retry=undefined;prompt=system="";trigger="unreported";
  attempt=1;retrySettled=false;terminal=undefined;clearRequest();lastRequest=undefined;fallbackApplied=false;
 }
 const handlers:Record<string,Observation>=Object.create(null);
 function listen<K extends ExtensionEvent["type"]>(name:K,fn:(e:Extract<ExtensionEvent,{type:K}>,ctx:Ctx)=>void){
  handlers[name]=(e,ctx)=>{
  if(!run&&!outsideRun.includes(name))return;
  if(!run&&name==="message_end"&&!("message" in e&&e.message?.role==="user"))return;
  entryId=readEntry(ctx);
  fn(e as Extract<ExtensionEvent,{type:K}>,ctx);
  };
 }
 listen("credential_disabled",e=>{
  recordMetrics({"omp.credentials.disabled":1},now(),attributesForIds({"gen_ai.provider.name":label(objectFields(e).provider)}),run?.traceId);
 });
 listen("ttsr_triggered",e=>{
  const rules=objectFields(e).rules;
  if(!Array.isArray(rules))return;
  for(const rule of rules.slice(0,8))recordMetrics({"omp.ttsr.triggered":1},now(),
  {"omp.ttsr.rule":label(objectFields(rule).name)??"other"},run?.traceId);
 });
 listen("todo_reminder",()=>recordMetrics({"omp.todo.reminders":1},now(),{},run?.traceId));
 listen("goal_updated",()=>recordMetrics({"omp.goal.updates":1},now(),{},run?.traceId));
 listen("tool_call",e=>{
  const call=toolId(e.toolCallId),parent=toolId(e.parentToolCallId);
  if(call&&parent&&toolParents.size<256)toolParents.set(call,parent);
 });
 listen("before_agent_start",e=>{
  const text=readText(e.prompt);
  if(run){
  if(text){if(retained)currentInput("","");fallbackInput(text);}
  return;
  }
  trigger=e.reason==="revive"?"revive":e.reason==="prompt"||text?"prompt":"unreported";
  prompt=text;system=readText(e.systemPrompt);
 });
 listen("agent_start",(e,ctx)=>{
  if(run)return;
  if(cfg.config?.spotlightContent===true)spillSession??=linkSpills(ctx,sid,spillScope,project);
  const full=cfg.config?.spotlightContent===true;
  const headless=!ctx.sessionManager?.getArtifactManager&&!ctx.localProtocolOptions;
  const verified=spillSession?.parent&&!("reason" in comparisonOwner(ctx,sid,spillSession))?spillSession:undefined;
  const upstream=parentAgentId&&parentAgentId===primary.agentId?primary.run:
  full&&!headless?verified?.parent?.activeRun:
  parentAgentId&&parentRef?activeParents.get(JSON.stringify([spillScope,project,parentRef,parentAgentId])):undefined;
  root=upstream?.session??verified?.owner??sid;
  run=start("agent.run","AGENT",upstream,false,e);
  parentJobs=agentKind==="sub"&&parentAgentId&&root!==sid?upstream?.handoffs:undefined;
  parentAnswers=agentKind==="sub"&&parentAgentId&&root!==sid?upstream?.answers:undefined;
  runRef={traceId:run.traceId,spanId:run.spanId,session:root,handoffs,
  answers:cfg.config&&repairEnabled()?{pending:new Set(),closed:false}:undefined};
  if(spillSession)spillSession.activeRun=runRef;
  stats=runStats();systemChanged=undefined;
  if(system){
  const current=digest(system);
  if(lastSystem!==undefined)systemChanged=current!==lastSystem;
  lastSystem=current;
  }
  if(agentId)for(const ref of full?[sid]:[sid,sessionFile])if(ref){
  const key=JSON.stringify([spillScope,project,ref,agentId]);
  links.push(key);activeParents.set(key,runRef);
  }
  if(agentKind!=="sub")lastTrace=run.traceId;
  recent.push(run.traceId);if(recent.length>10)recent.shift();
  Object.assign(fields.get(run)!,{"omp.run.index":++runCount,"omp.run.trigger":trigger});
  trigger="unreported";
  fallbackInput(prompt);
  addText(run,"input.value",prompt);addText(run,"omp.system_prompt",system);addText(run,"omp.cwd",ctx?.cwd);prompt=system="";
 });
 listen("before_provider_request",(e,ctx)=>{
  const p=objectFields(e.payload);
  clearRequest();requestAt=Date.now();requestedModel=label(ctx.model?.id)??label(p.model);
  if(fields.get(run!)?.["omp.system_prompt"])return;
  const m=Array.isArray(p.messages)?p.messages.find(x=>x?.role==="system"):undefined;
  addText(run,"omp.system_prompt",readText(p?.system)||readText(p?.instructions)||readText(m));
 });
 listen("after_provider_response",e=>{
  if(requestAt!==undefined)headersAt=Date.now();
  if(Number.isInteger(e.status)&&e.status>=100&&e.status<=599)httpStatus=e.status;
  requestId=hostId(e.requestId)??requestId;
 });
 listen("turn_start",e=>{
  settleReply();turnLeaf=entryId;turnStop=undefined;
  stats.turns++;
  finish(turn,{"omp.incomplete":true},true);turn=start("agent.turn","CHAIN",run,false,e);
  if(num(e.turnIndex)!==undefined)fields.get(turn)!["omp.turn.index"]=e.turnIndex;
  if(num(e.timestamp)!==undefined)fields.get(turn)!["omp.turn.timestamp"]=e.timestamp;
 });
 listen("message_start",(e,ctx)=>{
  if(e.message.role==="custom")noticeInput(objectFields(e.message),ctx);
  if(e.message.role==="assistant"){
  settleReply();finish(llm,{"omp.incomplete":true},true);llm=start("llm.chat","LLM",turn||run,true,e);
  }
 });
 listen("message_end",(e,ctx)=>{
  const m=e.message;
  if(m.role==="user"){
  previousReport=handoffPlan=undefined;
  const text=inputText(m.content);
  if(run&&retained)currentInput("","");
  if(run&&Array.isArray(m.content)&&m.content.length>256)inputLimited=true;
  if(run&&!text&&!inputUnits)emptyInput=emptyReason(m.content,"user");
  if(run&&text){
  fallbackInput("");appendInput(text,"user");
  }
  if(run&&!fields.get(run)?.["input.value"])addText(run,"input.value",text);
  else if(!run){prompt=text;trigger="user_message";}
  else if(fields.get(run)?.["input.value"]!==text.slice(0,cfg.caps.input)){
  const user=start("user.message","CHAIN",turn||run);addText(user,"input.value",text);finish(user);
  }
  return;
  }
  if(m.role!=="assistant")return;
  settleReply();
  const s=llm||start("llm.chat","LLM",turn||run,true,e),a:Attr={"gen_ai.operation.name":"chat"};
  a["omp.entry.link"]="unavailable";
  const u=m.usage?.tokensMissing?undefined:m.usage, price=u?.cost;
  if(m.usage?.tokensMissing)a["omp.tokens_missing"]=true;
  const i=num(u?.input),o=num(u?.output),r=num(u?.cacheRead),w=num(u?.cacheWrite),cost=num(price?.total);
  if(i!==undefined){a["omp.input.uncached_tokens"]=i;a["llm.token_count.prompt"]=a["gen_ai.usage.input_tokens"]=i+(r||0)+(w||0);}
  if(o!==undefined)a["llm.token_count.completion"]=a["gen_ai.usage.output_tokens"]=o;
  const total=num(u?.totalTokens)??(i!==undefined&&o!==undefined?i+(r||0)+(w||0)+o:undefined);
  if(total!==undefined)a["llm.token_count.total"]=a["omp.gen_ai.usage.total_tokens"]=total;
  const reasoningTokens=num(u?.reasoningTokens);
  if(reasoningTokens!==undefined)a["llm.token_count.completion_details.reasoning"]=a["gen_ai.usage.reasoning.output_tokens"]=reasoningTokens;
  for(const key of ["input","output","cacheRead"] as const){
  const count=num(u?.orchestration?.[key]);
  if(count!==undefined)a["omp.orchestration."+key]=count;
  }
  if(r!==undefined)a["llm.token_count.prompt_details.cache_read"]=a["gen_ai.usage.cache_read.input_tokens"]=r;
  if(w!==undefined)a["llm.token_count.prompt_details.cache_write"]=a["gen_ai.usage.cache_creation.input_tokens"]=w;
  if(cost!==undefined)a["omp.cost.usd"]=cost;
  const model=label(m.model),provider=label(m.provider),req=hostId(m.requestId)??requestId;
  const responseId=hostId(m.responseId),upstreamModel=label(m.upstreamModel),upstreamProvider=label(m.upstreamProvider);
  const serviceTier=label(m.serviceTier),promptVersion=cfg.config?.promptVersion;
  const requested=requestedModel??label(ctx?.model?.id)??model;
  const served=model&&requested!==model?model:upstreamModel??model;
  Object.assign(a,attributesForIds({"omp.prompt.version":promptVersion,"llm.model_name":model,
  "gen_ai.request.model":requested,"gen_ai.response.model":served,"gen_ai.response.request_id":req,
  "gen_ai.response.id":responseId,"gen_ai.response.service_tier":serviceTier,"omp.upstream.model":upstreamModel,
  "omp.gen_ai.response.upstream_provider":upstreamProvider,"omp.retry.recovery":label(m.retryRecovery?.status),
  "omp.api":label(m.api)}));
  if(provider)a["llm.provider"]=a["gen_ai.provider.name"]=a["gen_ai.system"]=provider;
  const stop=stopLabel(m.stopReason)?m.stopReason:undefined;
  terminal=turnStop=stop;
  if(stop)a["omp.stop_reason"]=stop;
  const prefix=(v:unknown)=>typeof v==="string"?httpPrefix.exec(v.slice(0,513))?.[1]:undefined;
  const classified=prefix(m.errorClassificationMessage),textCode=prefix(m.errorMessage);
  const status=num(m.errorStatus)??httpStatus??(stop==="error"&&(classified??textCode)==="403"?403:undefined);
  terminalHttp=status!==undefined&&Number.isInteger(status)&&status>=400&&status<600?status:undefined;
  if(status!==undefined)a["http.response.status_code"]=status;
  const errorId=num(m.errorId);
  if(errorId!==undefined)a["omp.response.error_id"]=errorId;
  if(fallbackApplied)a["omp.fallback.applied"]=true;
  a["omp.request.attempt"]=attempt;
  const ttftMs=num(m.ttft),longestSilenceMs=num(m.longestSilenceMs);
  if(ttftMs!==undefined)a["gen_ai.response.time_to_first_chunk"]=ttftMs/1000;
  if(longestSilenceMs!==undefined)a["omp.stream.longest_silence_ms"]=longestSilenceMs;
  const completedAt=num(m.completedAt);
  if(completedAt!==undefined)a["omp.response.completed_at"]=completedAt;
  const retries=Array.isArray(m.providerRetries)?m.providerRetries:undefined;
  const providerRetries=retries?.length;
  let retryDelayMs:number|undefined;
  if(retries){
  a["omp.provider.retries"]=retries.length;
  let delay=0,known=true;
  for(const item of retries){
  const ms=num(item?.delayMs);if(ms===undefined)known=false;else delay+=ms;
  }
  if(known&&retries.length)retryDelayMs=a["omp.retry.delay_ms"]=delay;
  for(let j=0;j<Math.min(retries.length,16);j++){
  const retry=retries[j];
  for(const key of ["status","attempt","delayMs","at"] as const){
  const value=num(retry?.[key]);
  if(value!==undefined)a[`omp.retry.${j}.${key}`]=value;
  }
  }
  }
  const result=responseStatus(stop);
  if(result==="unknown")s.status={code:0};
  const timestamp=num(m.timestamp);
  const durationMs=requestTiming(s,a,completedAt,num(m.duration),timestamp);
  const snapshot=num(m.contextSnapshot?.promptTokens),reported=num(u?.contextTokens);
  const promptTokens=i===undefined?undefined:i+(r??0)+(w??0);
  const contextTokens=m.usage?.tokensMissing?undefined:snapshot??reported??(promptTokens||undefined);
  if(contextTokens!==undefined){
  a["omp.context.tokens"]=contextTokens;
  a["omp.context.source"]=snapshot!==undefined?"snapshot":reported!==undefined?"usage":"prompt";
  }
  if(pendingUnits){appendInput(pendingPrompt,"prompt",pendingUnits);fallbackInput("");}
  const rootAttrs=fields.get(run!)!;
  if(!stats.responses&&input&&rootAttrs["omp.run.trigger"]==="unreported"&&!rootAttrs["input.value"]){
  rootAttrs["omp.run.trigger"]=inputSource;
  addText(run,"input.value",input,inputUnits);
  }
  addText(s,"input.value",input,inputUnits);
  a["omp.input.source"]=input?inputSource:"unavailable";
  if(!input)a["omp.input.reason"]=inputLimited?"size_limit":emptyInput||"host_omitted";
  else if(inputLimited){
  const fieldsForCall=fields.get(s)!;
  mark(fieldsForCall,"input.value");delete fieldsForCall["omp.original_units.input.value"];
  }
  if(stop==="error")a["omp.response.failure"]=terminalHttp===408&&m.requestBodyReadTimeoutFullReplay===true?"request_timeout":
  terminalHttp?"http_error":testedDelivery&&errorId!==undefined&&Number.isSafeInteger(errorId)&&errorId<=0xffffffff&&
  (errorId&0x41000)===0x41000?"provider_timeout":"unknown";
  if(inputNotice)a["omp.input.notice"]=inputNotice;
  if(isFailure(result))retained=true;else currentInput("","");
  const out=readText(m.content);
  const plan=handoffPlan;handoffPlan=undefined;
  const report=agentKind==="sub"&&cfg.config?plainReport(objectFields(m)):undefined;
  previousReport=report&&Number.isSafeInteger(m.timestamp)?
  {timestamp:m.timestamp,hash:readDigest(report),manager:new WeakRef(ctx.sessionManager)}:undefined;
  let modelOutput=out;
  const envelope=fields.get(run!)!;
  delete envelope["omp.handoff.status"];delete envelope["omp.handoff.trigger"];
  if(plan&&m.timestamp===plan.timestamp&&currentManager?.deref()===ctx.sessionManager){
  const matched=report&&readDigest(report)===plan.hash;
  const status=matched?plan.status:"changed";
  if(matched)modelOutput=out.slice(plan.offset);
  if(status==="preserved"){
  if(agentId&&parentAnswers&&!parentAnswers.closed&&parentAnswers.pending.size<128)
  parentAnswers.pending.add({owner:digest(agentId),hash:plan.hash,at:Date.now()});
  else answerReceipt("unconfirmed");
  }
  const evidence={"omp.handoff.status":status,"omp.handoff.trigger":plan.trigger};
  Object.assign(a,evidence);Object.assign(envelope,evidence);
  a["omp.handoff.previous_entry_id"]=plan.prior;
  recordMetrics({"omp.delegation.answer_handoffs":1},s.startTimeUnixNano,evidence,s.traceId);
  }
  const calls=captureCall(s,m.content);addText(s,"output.value",modelOutput);
  a["omp.output.kind"]=out?"text":calls?"tool_calls":result!=="ok"?result:"empty";
  for(const key of ["output.value","omp.original_units.output.value","omp.clipped.output.value"])delete envelope[key];
  if(envelope["omp.truncated"]&&!Object.keys(envelope).some(k=>k.startsWith("omp.clipped.")))delete envelope["omp.truncated"];
  envelope["omp.output.kind"]=a["omp.output.kind"];
  if(stop!=="toolUse")addText(run,"output.value",out);
  stats.finalText=!!out.trim();stats.responses++;stats.tokens+=total??0;stats.usd+=cost??0;
  if(total===undefined)stats.missing++;
  if(cost===undefined)stats.unpriced++;
  const mergeLabel=(old:string,v="unknown")=>!old||old===v?v:"mixed";
  stats.provider=mergeLabel(stats.provider,provider);stats.model=mergeLabel(stats.model,requested);
  a["omp.llm.duration_ms"]=durationMs;
  const rate=o!==undefined&&durationMs>0?o*1000/durationMs:undefined;
  if(rate!==undefined)a["omp.llm.tokens_per_second"]=rate;
  if(stop==="error"&&terminalHttp===403)
  a["omp.response.access_reason"]=accessReason(provider,m.errorClassificationMessage||m.errorMessage);
  else if(status!==403&&classified!=="403"&&textCode!=="403")addText(s,"omp.error",m.errorMessage);
  usage.responses++;
  usage.input+=i??0;usage.output+=o??0;usage.cacheRead+=r??0;usage.cacheWrite+=w??0;
  usage.tokens+=total??0;usage.usd+=cost??0;
  if(total===undefined)usage.missingUsage++;
  if(cost===undefined)usage.missingCost++;
  const series:Record<string,number|undefined>={
  "omp.llm.responses":1,"omp.tokens.input_uncached":i,"omp.tokens.output":o,
  "omp.tokens.cache_read":r,"omp.tokens.cache_write":w,"omp.tokens.total":total,
  "omp.cost.estimated_usd":cost,"omp.tokens.missing":total===undefined?1:undefined,"omp.cost.missing":cost===undefined?1:undefined,
  "omp.llm.duration_ms":durationMs,"omp.context.tokens":contextTokens,"omp.llm.tokens_per_second":rate,
  "omp.llm.ttft_ms":ttftMs,"omp.stream.longest_silence_ms":longestSilenceMs,"omp.tokens.reasoning":reasoningTokens,
  "omp.provider.retries":providerRetries,"omp.retry.delay_ms":retryDelayMs,
  "omp.tokens.orchestration_input":num(u?.orchestration?.input),"omp.tokens.orchestration_output":num(u?.orchestration?.output),
  "omp.tokens.orchestration_cache_read":num(u?.orchestration?.cacheRead)
  };
  const headers=requestAt!==undefined&&headersAt!==undefined?Math.max(0,headersAt-requestAt):undefined;
  const observed={"omp.route.headers_ms":headers,
  "omp.route.post_headers_ms":headers!==undefined&&ttftMs!==undefined&&ttftMs>=headers?ttftMs-headers:undefined,
  "omp.route.changed":requested&&served?Number(requested!==served):undefined,
  "omp.route.fallback":Number(fallbackApplied),"omp.cache.prefix_changed":systemChanged===undefined?undefined:Number(systemChanged),
  "omp.cache.read_miss":r!==undefined&&i!==undefined&&i+r+(w??0)>0?Number(r===0):undefined};
  systemChanged=undefined;
  for(const [key,v] of Object.entries(observed))if(v!==undefined)a[key]=series[key]=v;
  const matching=provider&&model&&ctx.model?.id===model&&ctx.model?.provider===provider&&
  requested===model&&served===model&&(!upstreamProvider||upstreamProvider===provider)&&!fallbackApplied;
  const source=cachePrice(u,matching?ctx.model:undefined);
  a["omp.cache.price_source"]=source;
  const unitCost=i&&source!=="unknown"&&source!=="input_only"?price!.input/i:undefined;
  if(unitCost!==undefined&&Number.isFinite(unitCost)&&r!==undefined&&w!==undefined&&
  (!r||num(price?.cacheRead)!==undefined)&&(!w||num(price?.cacheWrite)!==undefined)){
  const baseline=(r+w)*unitCost,charge=(r?price!.cacheRead:0)+(w?price!.cacheWrite:0);
  if(Number.isFinite(baseline)&&Number.isFinite(charge)){
  a["omp.cache.baseline_usd"]=series["omp.cache.baseline_usd"]=baseline;
  a["omp.cache.charges_usd"]=series["omp.cache.charges_usd"]=charge;
  }
  }
  const metering={"omp.billing.aiu_nano":num(m.usage?.aiu?.nano),"omp.billing.aiu_missing":m.usage?.aiuMissing?1:undefined,
  "omp.billing.premium_requests":num(m.usage?.premiumRequests),"omp.billing.credits":num(m.usage?.credits?.cost),
  "omp.billing.credits_committed":num(m.usage?.credits?.committedCost),"omp.billing.acu":num(m.usage?.credits?.acuCost),
  "omp.server.web_search":num(u?.server?.webSearch),"omp.server.web_fetch":num(u?.server?.webFetch),
  "omp.tokens.cache_write_5m":num(u?.cttl?.ephemeral5m),"omp.tokens.cache_write_1h":num(u?.cttl?.ephemeral1h)};
  for(const [key,value] of Object.entries(metering))if(value!==undefined)a[key]=series[key]=value;
  for(const [field,name] of [["input","input_uncached"],["output","output"],["cacheRead","cache_read"],["cacheWrite","cache_write"]] as const){
  const value=num(price?.[field]);
  if(value===undefined)continue;
  a["omp.cost."+name+"_usd"]=value;
  series["omp.cost."+name+"_usd"]=value;
  }
  if(!active()||!fields.has(s))return;
  lastRequest={id:responseId??req??`${s.traceId}:${s.spanId}`,time:new Date().toISOString(),session:sid,trace:s.traceId,spanId:s.spanId,
  agentId,parentAgentId,project,provider:provider??"unknown",model:model??"unknown",requestedModel:requested,
  upstreamProvider,upstreamModel,serviceTier,responseId,requestId:req,promptVersion,attempt,stopReason:stop,status:result,
  fallback:fallbackApplied||undefined,ttftMs,longestSilenceMs,durationMs,providerRetries,retryDelayMs,reasoningTokens,contextTokens,
  input:i,output:o,cacheRead:r,cacheWrite:w,tokens:total,usd:cost};
  const dims:Attr={
  "gen_ai.provider.name":provider??"unknown","gen_ai.request.model":requested??"unknown","omp.response.status":stop?result:"unknown",
  ...attributesForIds({"omp.upstream.provider":upstreamProvider,"omp.upstream.model":upstreamModel,"omp.service_tier":serviceTier,
  "gen_ai.response.model":served,"omp.prompt.version":promptVersion})
  };
  const manager=ctx.sessionManager;
  if(sid&&timestamp!==undefined&&typeof manager?.getEntry==="function"){
  const item=pendingReply={span:s,attrs:a,row:lastRequest,manager,timestamp,before:turnLeaf,stop,failed:isFailure(result),series,dims};
  setImmediate(()=>{if(pendingReply===item)settleReply();});
  }else{
  finishChat(s,a,isFailure(result),series,dims);saveUsage(lastRequest);
  }
  llm=undefined;clearRequest();fallbackApplied=false;
  if(retrySettled){attempt=1;retrySettled=false;}
 });
 listen("tool_execution_start",(e,ctx)=>{
  if(tools.size>=256){dropped++;alert("too many tools");return;}
  const data=e.args,name=e.toolName,s=start("tool.execute","TOOL",turn||run,false,e);
  const call=toolId(e.toolCallId);
  if(call)rejectReuse(call);
  Object.assign(fields.get(s)!,{"gen_ai.operation.name":"execute_tool"},attributesForIds({"gen_ai.tool.call.id":call,
  "tool.name":label(name),"gen_ai.tool.name":label(name),"omp.tool.parent_call_id":call&&toolParents.get(call)}));
  args(s,data);
  stats.calls++;
  const input=objectFields(data),path=name==="read"&&typeof input.path==="string"&&input.path.length<=4096&&input.path
  ?readIdentity(ctx.cwd,input.path,true):undefined;
  const a=fields.get(s)!,text=a["input.value"];
  if(typeof text==="string"&&!a["omp.truncated"]&&text.length<=65536){
  const key=digest(name+"\0"+text);
  if(seenTools.has(key)){
  stats.repeats++;a["omp.tool.repeated"]=true;
  recordMetrics({"omp.tools.repeated":1},s.startTimeUnixNano,{"gen_ai.tool.name":label(name)??"unknown"},s.traceId);
  }else if(seenTools.size<512)seenTools.add(key);
  }
  const rawTarget=path&&cfg.config?.spotlightContent===true&&!a["omp.truncated"]?rawReadTarget(String(input.path)):undefined;
  const batch=stats.turns||stats.responses?stats.turns+"/"+stats.responses:undefined;
  tools.set(e.toolCallId,{span:s,name,path,rawTarget,rank:{},read:{ordinal:stats.calls,batch,
  multipleRanges:!!path&&String(input.path).includes(",")}});
 });
 listen("tool_result",(e,ctx)=>{
  const entry=tools.get(e.toolCallId);
  if(!entry||entry.name!==e.toolName)return;
  if(entry.name==="eval"&&testedDelivery){
  entry.evalExit=!entry.evalSeen&&e.isError===true?evalExit(objectFields(e.details)):undefined;
  entry.evalSeen=true;
  }
  if(!cfg.config?.spotlightContent||!objectFields(e.details).spotlight)return;
  const target=entry.rawTarget;
  if((target?.joined||target?.local)&&objectFields(e.input).path!==target.file+":"+target.selector)target.inputMismatch=true;
  if(target?.local){
  const owner=comparisonOwner(ctx,sid,spillSession);
  target.snapshot="reason" in owner?undefined:noteProof(objectFields(e.details),target.file,owner.root);
  }
  const part=Array.isArray(e.content)&&e.content.length===1?e.content[0]:undefined;
  const sp=objectFields(objectFields(e.details).spotlight);
  if(target?.joined){
  if(target.snapshot!==undefined||e.isError)target.inputMismatch=true;
  target.snapshot=joinedProof(objectFields(e.details),sp);
  if(!target.snapshot)target.inputMismatch=true;
  }
  const expected=num(sp.holdout===true?sp.plainChars:sp.outChars);
  entry.proof=part?.type==="text"&&typeof part.text==="string"?readProof(part.text,expected,
  entry.name==="read"&&testedDelivery&&!e.isError,
  entry.name==="bash"&&e.isError===true?num(objectFields(e.details).exitCode):undefined):undefined;
 });
 listen("tool_execution_end",(e,ctx)=>{
  const entry=tools.get(e.toolCallId);if(!entry)return;
  tools.delete(e.toolCallId);toolParents.delete(e.toolCallId);
  const {span:s}=entry,name=label(e.toolName??entry.name)||"unknown";
  const result=objectFields(e.result);
  const visible=readText(e.result)||readText(result.output)||readText(objectFields(result.error).message);
  const details=objectFields(result.details),sp=objectFields(details.spotlight),shaped=spotlightResult(sp);
  const failed=!!(e.isError||result.isError);
  const failure:Attr={};
  const bash=name==="bash"&&entry.name===name,job=objectFields(details.async);
  const cell=failed&&name==="eval"&&entry.name===name&&entry.evalExit?evalExit(details):undefined;
  const cellExit=cell&&cell.language===entry.evalExit?.language&&cell.exit===entry.evalExit.exit?cell.exit:undefined;
  const background=bash&&!failed&&job.type==="bash"&&job.state==="running";
  if(background)rememberLaunch(toolId(e.toolCallId),job.jobId,s,ctx,!shaped&&!entry.rank.status);
  if(failed){
  stats.failed++;
  if(bash){
  Object.assign(failure,foregroundFailure(result.details));
  if(testedDelivery&&failure["omp.bash.evidence"]==="missing"&&e.isError===true&&e.toolName===name){
  const tool=intercepted(fields.get(s)!,result);
  if(tool)Object.assign(failure,{"omp.bash.evidence":"policy","omp.tool.failure_cause":"policy_denied","omp.bash.suggested_tool":tool});
  }
  if(failure["omp.bash.evidence"]==="reported"&&nonzeroExit(details.exitCode))
  fields.get(s)!["omp.tool.exit_code"]=details.exitCode;
  }else if(cellExit){
  failure["omp.tool.failure_cause"]="nonzero_exit";
  fields.get(s)!["omp.tool.exit_code"]=cellExit;
  }else failure["omp.tool.failure_cause"]="unknown";
  }
  const valid=!failed&&entry.name===name;
  const multiple=details.displayReadTargets!==undefined;
  const source=objectFields(objectFields(details.meta).source);
  const resolved=details.resolvedPath??(source.type==="path"?source.value:undefined);
  const path=name==="read"&&valid&&!multiple
  ?typeof resolved==="string"&&resolved.length>0&&resolved.length<=4096?readIdentity(ctx.cwd,resolved):entry.path
  :undefined;
  const evalNotice=cellExit&&entry.proof?.units===visible.length&&entry.proof.exact===readDigest(visible);
  const comparison=shaped&&compareResult(ctx,s,sp,visible,shaped,name,valid||bash||evalNotice?details:{},
  valid?entry.path:undefined,entry.rawTarget,failed,entry.proof);
  if(path){
  if(entry.read.multipleRanges)entry.read.ranges=comparison?.ranges;
  else{
  const bounds=readBounds(details,sp);
  if(bounds)entry.read.ranges=[bounds];
  }
  entry.read.raw=details.raw===true;
  const declared=num(sp.holdout===true||sp.gated===true?sp.plainChars:sp.outChars);
  if(comparison?.consistent!==false&&(declared===undefined||declared===visible.length||comparison?.notice))
  entry.read.delivered=shaped?.metrics["omp.spotlight.delivered_tokens"];
  else entry.read.weak="delivery_conflict";
  if(!entry.read.ranges&&!entry.read.weak&&(entry.read.multipleRanges||objectFields(sp.original).windows!==undefined||
  objectFields(sp.original).start!==undefined||objectFields(details.displayContent).lineNumbers!==undefined||
  objectFields(objectFields(details.meta).truncation).shownRange!==undefined))entry.read.weak="weak_window";
  entry.read.plain=shaped?.metrics["omp.spotlight.plain_tokens"];
  const previous=follow.get(path);
  if(previous){
  follow.delete(path);finishFollow(previous,"reread",visible,entry.read);
  if(!follow.size)sampleFollow(true);
  }
  }
  if(shaped){
  const call=toolId(e.toolCallId);
  if(call&&!entry.rank.status)rankParents.set(call,{traceId:s.traceId,spanId:s.spanId,name,rank:entry.rank});
  Object.assign(fields.get(s)!,shaped.span);
  const eligible=shaped.outcome==="applied"||shaped.outcome==="held_out";
  const dims={"gen_ai.tool.name":name,...shaped.dims};
  recordSpotlight(shaped,s,dims,comparison?.comparisonDims);
  if(eligible){
  const plain=shaped.metrics["omp.spotlight.plain_tokens"];
  if(cuts.size>=128)attribute(cuts.keys().next().value!);
  const labels:Attr={...dims,"omp.tool.outcome":valid?"success":"error"};
  if(name==="grep"){
  labels["omp.agent.role"]=agentKind==="sub"?"sub":"main";
  labels["omp.spotlight.input_size"]=inputBand(num(sp.inTokens));
  const expected=num(sp.holdout===true?sp.plainChars:sp.outChars);
  labels["omp.spotlight.delivery_check"]=sp.tool===name&&expected===visible.length&&
  entry.proof?.units===expected&&entry.proof.exact===readDigest(visible)?"verified":"unverified";
  }
  cuts.set(entry.rank,{dims:labels,plain,
  delivered:shaped.metrics["omp.spotlight.delivered_tokens"],start:s.startTimeUnixNano,trace:s.traceId});
  if(entry.rank.status||!call||!journalReady)attribute(entry.rank);
  }
  if(eligible&&name==="read"){
  const plain=shaped.metrics["omp.spotlight.plain_tokens"];
  const size=inputBand(plain);
  const cohort={...dims,"omp.agent.role":agentKind==="sub"?"sub":"main","omp.spotlight.page_size":size,
  "omp.tool.outcome":valid?"success":"error"};
  recordMetrics({"omp.spotlight.followup.eligible":1},s.startTimeUnixNano,cohort,s.traceId);
  openFollow(s,cohort,entry.rank,entry.read,path,comparison?.hidden,!valid?"tool_error":multiple?"multiple_targets":undefined);
  }
  }
  addText(s,"output.value",visible);
  const duration=Math.max(0,Date.now()-Number(BigInt(s.startTimeUnixNano)/1000000n));
  recordMetrics({"omp.tools":1,"omp.tools.failed":failed?1:undefined,"omp.tool.duration_ms":duration,
  "omp.bash.background_launches":background?1:undefined},
  s.startTimeUnixNano,{"gen_ai.tool.name":name,...failure},s.traceId);
  finish(s,{"tool.name":name,"gen_ai.operation.name":"execute_tool","gen_ai.tool.name":name,"omp.tool.duration_ms":duration,...failure},failed);
  if((shaped||name==="find")&&++rankBatch>=32)pollRanks(ctx);
 });
 listen("turn_end",(e,ctx)=>{
  settleReply();pollRanks(ctx);
  const stop=e.message?.role==="assistant"&&stopLabel(e.message.stopReason)?e.message.stopReason:turnStop;
  const failed=stop==="error"||stop==="aborted";
  const data:Attr=stop?{"omp.stop_reason":stop}:{};
  if(failed&&terminalHttp!==undefined)data["http.response.status_code"]=terminalHttp;
  if(turn&&!stop)turn.status={code:0};
  finish(turn,data,failed);turn=undefined;
  if(Array.isArray(e.toolResults)&&e.toolResults.length){
  let text="",units=0,why="",limited=false;
  for(const result of e.toolResults){
  const elided=num(result?.collapsedAt)||num(result?.prunedAt);
  if(!elided&&Array.isArray(result?.content)&&result.content.length>256)limited=true;
  const part=elided?"":inputText(result?.content);
  if(!part){
  const reason=elided?"host_elided":result?.role==="toolResult"?emptyReason(result.content,"tool"):"host_omitted";
  why=why&&why!==reason?"host_omitted":reason;continue;
  }
  if(units){units++;if(text.length<cfg.caps.input)text+="\n";}
  units+=part.length;
  if(text.length<cfg.caps.input)text+=part.slice(0,cfg.caps.input-text.length);
  }
  currentInput(text,"tool_results",units);emptyInput=why;inputLimited=limited;
  }
 });
 function contextTokens(ctx:Ctx){
  try{return num(ctx.getContextUsage?.()?.tokens);}catch{return undefined;}
 }
 listen("auto_compaction_start",(e,ctx)=>{
  compact=start("agent.compact","CHAIN",run);
  const a=fields.get(compact)!;
  Object.assign(a,attributesForIds({"omp.compaction.reason":label(e.reason),"omp.compaction.action":label(e.action)}));
  if(e.action==="spotlight"||e.action==="shake"){
  const before=contextTokens(ctx);
  if(before!==undefined){
  a["omp.compaction.tokens_before"]=before;
  a["omp.compaction.before_source"]="context_sample";
  }
  }
 });
 function compactSizes(s:Span,entry:unknown){
  const row=objectFields(entry),a=fields.get(s)!;
  const method=label(row.method);
  if(method&&!a["omp.compaction.action"])a["omp.compaction.action"]=method;
  const before=num(row.tokensBefore),after=num(row.tokensAfter)??num(objectFields(row.details).tokensAfter);
  if(before!==undefined){
  a["omp.compaction.tokens_before"]=before;
  a["omp.compaction.before_source"]="entry";
  }
  if(after!==undefined)a["omp.compaction.tokens_after"]=after;
 }
 function measureCompact(s:Span,ctx:Ctx){
  const a=fields.get(s)!,before=num(a["omp.compaction.tokens_before"]);
  let after=num(a["omp.compaction.tokens_after"]);
  if(after===undefined){
  after=contextTokens(ctx);
  if(after!==undefined)a["omp.compaction.after_source"]="context_sample";
  }else a["omp.compaction.after_source"]="entry";
  if(after!==undefined)a["omp.compaction.tokens_after"]=after;
  const paired=before!==undefined&&after!==undefined;
  if(before!==undefined&&after!==undefined)a["omp.compaction.reclaimed_tokens"]=before-after;
  recordMetrics({"omp.compaction.before_tokens":before,"omp.compaction.after_tokens":after,
  "omp.compaction.paired":paired?1:undefined,"omp.compaction.paired_before_tokens":paired?before:undefined,
  "omp.compaction.paired_after_tokens":paired?after:undefined,"omp.compaction.completed":1},
  s.startTimeUnixNano,{"omp.compaction.action":label(a["omp.compaction.action"])??"manual",
  "omp.compaction.before_source":label(a["omp.compaction.before_source"])??"unknown",
  "omp.compaction.after_source":label(a["omp.compaction.after_source"])??"unknown"},s.traceId);
 }
 listen("session_compact",(e,ctx)=>{
  const c=compact??start("agent.compact","CHAIN",run),entry=e.compactionEntry;
  const a=fields.get(c)!;
  Object.assign(a,attributesForIds({"omp.entry.id":hostId(entry?.id),"omp.compaction.first_kept_id":hostId(entry?.firstKeptEntryId)}));
  compactSizes(c,entry);
  addText(c,"output.value",entry?.summary);
  if(!compact){measureCompact(c,ctx);recordMetrics({"omp.compactions":1},c.startTimeUnixNano,{},c.traceId);finish(c);}
 });
 listen("auto_compaction_end",(e,ctx)=>{
  const action=label(e.action)??"unknown",elision=action==="shake"||action==="spotlight";
  const message=e.errorMessage;
  const empty=e.skipped&&((elision&&message==="Auto-"+action+" found nothing eligible to drop; trying the next preferred compaction method.")||
  (action==="smolscan"&&message==="Auto-smolscan found fewer than 2 turns to compact; trying the next method."));
  const partial=!e.skipped&&elision&&message?.startsWith("Auto-"+action+" ")&&
  /^Auto-(?:shake|spotlight) reclaimed ~[0-9]+ tokens but context is still above the threshold; trying the next preferred compaction method\.$/.test(message);
  const outcome=e.aborted?"aborted":partial?"partial":message&&!empty?"failed":e.skipped?"skipped":"completed";
  const failed=outcome==="failed"||outcome==="aborted";
  if(compact&&outcome==="completed"){compactSizes(compact,e.result);measureCompact(compact,ctx);}
  const dims={"omp.compaction.action":action,"omp.compaction.outcome":outcome};
  recordMetrics({"omp.compaction.attempts":1,"omp.compactions":e.skipped?undefined:1},
  compact?.startTimeUnixNano??now(),dims,compact?.traceId);
  if(failed)addText(compact,"omp.error",message);
  finish(compact,{"omp.compaction.outcome":outcome,"omp.compaction.retry":!!e.willRetry,
  "omp.compaction.skipped":!!e.skipped},failed);compact=undefined;
 });
 listen("auto_retry_start",e=>{
  stats.retries++;
  finish(retry,{"omp.retry.recovered":false},true);
  if(Number.isSafeInteger(e.attempt)&&e.attempt>=1)attempt=e.attempt+1;
  retrySettled=false;
  retry=start("agent.retry","CHAIN",run);
  for(const k of ["attempt","maxAttempts","errorId","delayMs"] as const){
  const value=num(e[k]);if(value!==undefined)fields.get(retry)!["omp.retry."+k]=value;
  }
  recordMetrics({"omp.retries":1,"omp.auto_retry.delay_ms":num(e.delayMs)},retry.startTimeUnixNano,{},retry.traceId);
 });
 listen("auto_retry_end",e=>{
  finish(retry,{"omp.retry.recovered":e.success===true},e.success!==true);retry=undefined;
  if(e.success===true){
  if(terminal==="error"||terminal==="aborted"){terminal=undefined;retrySettled=true;}
  else attempt=1;
  }else if(terminal===undefined)terminal="error";
 });
 listen("retry_fallback_applied",e=>{
  stats.fallbacks++;
  fallbackApplied=true;
  const s=start("agent.fallback","CHAIN",retry||run);
  finish(s,attributesForIds({"omp.fallback.from":label(e.from),"omp.fallback.to":label(e.to),"omp.fallback.role":label(e.role)}));
  recordMetrics({"omp.fallbacks.applied":1},s.startTimeUnixNano,{},s.traceId);
 });
 listen("retry_fallback_succeeded",e=>{
  const s=start("agent.fallback.succeeded","CHAIN",run);
  finish(s,attributesForIds({"omp.fallback.model":label(e.model),"omp.fallback.role":label(e.role)}));
  recordMetrics({"omp.fallbacks.succeeded":1},s.startTimeUnixNano,{},s.traceId);
 });
 listen("cache_warming_decision",e=>{
  const s=start("cache.decision","CHAIN",run);
  const dims:Attr={"omp.cache.action":["warm","compact","stop"].includes(e.action)?e.action:"unknown",
  "omp.cache.method":e.method==="prewarm"||e.method==="replay"?e.method:"none"};
  const gauges={"omp.cache.warm_cost_usd":num(e.warmCost),"omp.cache.miss_cost_usd":num(e.missCost),
  "omp.cache.compact_cost_usd":num(e.compactCost),"omp.cache.spent_usd":num(e.spentCost),
  "omp.cache.continuation_probability":num(e.continuationProbability)};
  for(const [k,v] of Object.entries(gauges))if(v!==undefined)fields.get(s)![k]=v;
  finish(s,dims);
  recordMetrics({"omp.cache.decisions":1,...gauges},s.startTimeUnixNano,dims,s.traceId);
 });
 listen("before_subagent_spawn",e=>{
  stats.spawned++;
  const s=start("agent.spawn","CHAIN",turn||run);
  finish(s,attributesForIds({"omp.spawn.agent":label(e.agent),"omp.spawn.kind":label(e.invocationKind),
  "omp.spawn.role":label(e.modelRole),"omp.spawn.key":hostId(e.spawnKey),"omp.tool.parent_call_id":toolId(e.parentToolCallId)}));
  recordMetrics({"omp.agents.spawned":1},s.startTimeUnixNano,{},s.traceId);
 });
 listen("agent_end",(e,ctx)=>{
  settleReply();
  if(e.willContinue===true){
  const a=fields.get(run!)!;
  a["omp.run.continuations"]=(num(a["omp.run.continuations"])??0)+1;
  if(e.awaitingAsyncWork===true)a["omp.run.background_waits"]=(num(a["omp.run.background_waits"])??0)+1;
  pollRanks(ctx);return;
  }
  const messages=Array.isArray(e.messages)?e.messages:[];
  let outcome=terminal;
  for(let i=messages.length-1;i>=0;i--){
  const last=messages[i];
  if(last?.role==="user")break;
  if(last?.role!=="assistant")continue;
  if((last.stopReason==="error"||last.stopReason==="aborted")&&last.retryRecovery?.status==="recovered")continue;
  if(stopLabel(last.stopReason))outcome=last.stopReason;
  break;
  }
  terminal=outcome;
  journal(ctx);
  const totals=sessionTotals(ctx);
  if(run){
  if(spotlightSession){
  const a=fields.get(run)!,holdout=num(spotlightSession.holdout),scoreFree=num(spotlightSession.scoreFree);
  Object.assign(a,attributesForIds({"omp.spotlight.model":label(spotlightSession.model),
  "omp.spotlight.thinking":label(spotlightSession.thinking)}));
  if(holdout!==undefined)a["omp.spotlight.holdout_share"]=holdout;
  if(scoreFree!==undefined)a["omp.spotlight.score_free_share"]=scoreFree;
  }
  Object.assign(fields.get(run)!,totals);
  recordMetrics(totals,run.startTimeUnixNano,{},run.traceId,true);
  void sampleContext(ctx,run.traceId);
  }
  close(outcome==="error"||outcome==="aborted"?outcome:outcome==="toolUse"?"aborted":outcome?"ok":"unknown");void flush();
 });
 function owns(ctx:Ctx){
  try{return agentKind===ctx.agent?.kind&&agentId===hostId(ctx.agent?.id)&&
  parentAgentId===hostId(ctx.agent?.parentId)&&(!sid||sid===ctx.sessionManager.getSessionId());}
  catch{return false;}
 }
 return {handlers,advisor,handoff,identify,journal,suspend,pollIdle,pollRanks,close,discard:discardStream,recent,owns,sampleFollow,
  parallel:(count:number)=>{stats.peak=Math.max(stats.peak,count);},
  get agentId(){return agentId;},get agentKind(){return agentKind;},get run(){return runRef;},
  get sid(){return sid;},get usage(){return usage;},get runCount(){return runCount;},get lastRequest(){return lastRequest;}};
 }
 let primary=makeStream();
 const children=new Map<string,AgentStream>();
 function childId(ctx:Ctx){
  return ctx.agent?.kind==="sub"&&primary.agentKind!=="sub"?hostId(ctx.agent.id):undefined;
 }
 function openChild(id:string,ctx:Ctx){
  if(!active()||!allowed(ctx,cfg))return;
  if(children.size>=256&&!children.has(id)){dropped++;alert("too many active subagents");return;}
  const old=children.get(id);
  if(old){old.close("aborted",true);old.discard();}
  const child=makeStream();child.identify(ctx);child.journal(ctx,true);children.set(id,child);return child;
 }
 function closeSession(reload=false){
  sessionEpoch++;
  if(active()){
  for(const c of children.values())c.close("aborted",true);
  primary.close("aborted",true);
  }
  for(const c of children.values())c.discard(reload);
  primary.discard(reload);children.clear();primary=makeStream();probeId=lastProbe="";lastTrace="-";advisorToolEvents=0;
 }
 async function change(event:{type:string},ctx:Ctx){
  const child=childId(ctx);
  if(child&&primary.agentKind){openChild(child,ctx);return;}
  const prior=takeReload(ctx.sessionManager);
  const batch=event?.type==="session_start"&&!enabled&&!paused&&!closed?prior:undefined;
  if(enabled&&!allowed(ctx,cfg))stop("directory changed");
  closeSession();
  if(cfg.config&&ctx.cwd){
  let root:string;
  try{root=canon(ctx.cwd);}catch{stop("working directory unavailable");return;}
  const test=validationDirectory(root,cfg);
  const local=test?cfg.config.validationProject:cfg.config.project;
  const parent=ctx.agent?.kind==="sub"&&cfg.config.spotlightContent===true&&cfg.enabled&&allowed(ctx,cfg)
  ?spillLink(ctx,spillScope)?.proof.parent:undefined;
  const next=parent?.project??local;
  if(project!==next){
  await drain();
  if(queue.length||flight||pending.size)discard();
  interval.clear();sinceDelivery=now();
  project=projectAttribute.stringValue=next;lastPulse=undefined;
  }
  cfg={...cfg,cwd:root,project,reason:cfg.enabled?(next!==local?"delegated":test?"validation":"default"):cfg.reason};
  }
  primary.identify(ctx);
  if(active())primary.journal(ctx,true);else await enable(ctx,batch);
 }
 pi.on("session_start",change);pi.on("session_switch",change);pi.on("session_branch",change);
 pi.on("session_clear",(_event,ctx)=>{
  const child=childId(ctx),stream=child?children.get(child):primary;
  if(active()&&stream&&(!child||stream.owns(ctx))){stream.close("aborted",true);stream.discard();stream.identify(ctx);stream.journal(ctx,true);}
 });
 pi.on("assistant_message",(e,ctx)=>{
  try{
  if(!enabled||ctx.agent?.kind!=="sub"||!active()||!allowed(ctx,cfg))return;
  const child=childId(ctx);
  return (child?children.get(child):primary)?.handoff(e.message,ctx);
  }catch{warnings++;alert("delegated answer handoff warning");}
 });
 const observe=pi.on.bind(pi) as unknown as (name:string,observer:Observation)=>void;
 for(const name of Object.keys(primary.handlers)){
  observe(name,(e,ctx)=>{
  if(!enabled||!active())return;
  const child=childId(ctx);
  if((name==="tool_call"||name==="tool_result")&&ctx.agent?.kind==="sub"&&ctx.agent.id==="advisor"&&ctx.agent.depth===0){
  const owner=ctx.agent.parentId===primary.agentId?primary:children.get(ctx.agent.parentId??"");
  try{owner?.advisor(e,ctx);}catch{warnings++;alert("advisor event warning");}
  return;
  }
  if(name==="tool_result"&&e.type==="tool_result"&&!objectFields(e.details).spotlight&&
  !(testedDelivery&&e.toolName==="eval"))return;
  if(!child&&!allowed(ctx,cfg)){stop("context changed");return;}
  const stream=child?children.get(child)??(["agent_start","before_agent_start"].includes(name)?openChild(child,ctx):undefined):primary;
  if(!stream||!stream.owns(ctx))return;
  try{
  stream.handlers[name](e,ctx);
  if(child&&name==="agent_start"&&primary.run)primary.parallel(Array.from(children.values()).filter(v=>v.run?.traceId===primary.run?.traceId).length);
  }catch{warnings++;alert("event handler warning");}
  });
 }
 async function drain(limit=11500){
  const {promise,resolve}=Promise.withResolvers<void>();
  const timer=setTimeout(resolve,limit);
  const wait=async()=>{while(queue.length||flight||pending.size)await Promise.all([flush(),...pending]);};
  try{await Promise.race([wait(),promise]);}finally{clearTimeout(timer);}
 }
 pi.on("session_shutdown",async(_event,ctx)=>{
  const child=ctx&&childId(ctx);
  if(child){
  const stream=children.get(child);
  if(!stream?.owns(ctx))return;
  if(active()){stream.journal(ctx);stream.close("aborted",true);}
  stream?.discard();children.delete(child);return;
  }
  clearInterval(timer);closing.abort();
  const reload=(_event as {reason?:unknown})?.reason==="reload";
  if(ctx&&active()){
  primary.journal(ctx);
  if(reload)try{primary.suspend(ctx);}catch{warnings++;alert("Bash reload cutoff");}
  else takeReload(ctx.sessionManager);
  }
  const deadline=performance.now()+1500,epoch=sessionEpoch;
  if(!reload&&ctx&&cfg.config&&allowed(ctx,cfg)){
  finalReplay=(e,ms)=>sessionEpoch===epoch+1&&(e===epoch||e===sessionEpoch)&&
  deadline-performance.now()>ms+100&&allowed(ctx,cfg);
  }else cancelReplay.abort();
  closeSession(reload);await drain(deadline-performance.now());
  if(deadline-performance.now()>100&&ctx&&cfg.config&&active()&&allowed(ctx,cfg)&&
  [...interval.values()].some(r=>r.result!=="accepted")){
  heartbeat(dropped+metricDrops,uncertain.traces+uncertain.metrics);
  await drain(deadline-performance.now());
  }
  finalReplay=undefined;closed=true;stop("closed");
 });
 const state=()=>active()?"active":("off ("+reasonOff+")");
 const tell=(ctx:Ctx,message:string,level:"info"|"warning"|"error"="info")=>ctx.ui.notify(message,level);
 function nativeState(){
  if(process.env.OTEL_SDK_DISABLED?.toLowerCase()==="true"||process.env.OTEL_TRACES_EXPORTER==="none")return "disabled by environment";
  const hint=process.env.OTEL_EXPORTER_OTLP_TRACES_ENDPOINT||process.env.OTEL_EXPORTER_OTLP_ENDPOINT?
  "endpoint configured":"not detected in environment";
  return hint+"; independent route cannot be verified here. Verify the native Phoenix project, access and retention separately if enabled";
 }
 function reportArgs(args:string,daysDefault:number){
  if(!args.trim())return daysDefault;
  const raw=args.trim();return /^\d{1,2}$/.test(raw)&&Number(raw)>=1&&Number(raw)<=90?Number(raw):0;
 }
 function allowLocalReport(ctx:Ctx){
  active();
  return !!cfg.settingsFile&&allowed(ctx,cfg)&&!denial(cfg);
 }
 function reportRows(ctx:Ctx,days:number){
  if(!days){tell(ctx,"Use a window of 1–90 days.","warning");return;}
  if(!allowLocalReport(ctx)){
  tell(ctx,"Local reports require an installed client with valid settings and no persistent stop.","warning");return;
  }
  try{
  primary.journal(ctx);
  const rows=localUsage(cfg).rows,now=Date.now();
  usageState="ready";
  return rows.filter(row=>Date.parse(row.time)>=now-days*day);
  }catch(e){
  usageState=e instanceof UsageBusy?"busy":"unavailable";
  tell(ctx,"Local usage "+usageState+". Check state permissions; inspect usage.lock with OMP closed."+usageCoverage(),"error");
  }
 }
 const totals=(rows:UsageEvent[])=>{
  let usd=0,missingCost=0,missingTokens=0,tokens=0,failed=0;
  for(const row of rows){
  if(row.usd===undefined)missingCost++;else usd+=row.usd;
  if(row.tokens===undefined)missingTokens++;else tokens+=row.tokens;
  if(isFailure(row.status))failed++;
  }
  return {usd,missingCost,missingTokens,tokens,failed};
 };
 type Action={
  name:string;description:string;parameter?:"days"|"trace-id";modes?:Record<string,string>;
  run:(ctx:Ctx,arg:string)=>void|Promise<void>;
 };
 const actions:Action[]=[
  {name:"status",description:"Show delivery acknowledgments, queue and drops",run:showStatus},
  {name:"doctor",description:"Check settings and exporters without sending a probe",run:showDoctor},
  {name:"health",description:"Read independent backend storage health",run:showHealth},
  {name:"explain",description:"Explain capture, routing and retention",run:explain},
  {name:"session",description:"Show OMP identifiers and recent trace IDs",run:showSession},
  {name:"trace",parameter:"trace-id",description:"Link to the latest or a recent Phoenix trace",run:showTrace},
  {name:"request",description:"Show the last request, route and timing",run:showRequest},
  {name:"context",description:"Inspect the context window and token categories",run:showContext},
  {name:"usage",description:"Compare captured usage with OMP session totals",run:showUsage},
  {name:"cost",parameter:"days",description:"Estimate retained spend over 1–90 days (default 7)",run:showCost},
  {name:"budget",description:"Check daily and monthly UTC budgets",run:showBudget},
  {name:"compare",parameter:"days",description:"Compare models over 1–90 days (default 7)",run:compare},
  {name:"export",description:"Write a local usage snapshot in managed storage",run:exportUsage},
  {name:"test",description:"Send one synthetic trace and metric",run:probe,modes:{
  validate:"Send a probe and tag subsequent session telemetry",
  "end-to-end":"Send a probe and verify storage through the broker",
  }},
  {name:"off",description:"Pause managed capture for this session",run:pause,modes:{
  persistent:"Disable this installation until DISABLED is removed and OMP restarts",
  }},
  {name:"on",description:"Resume managed capture in this session",run:resume},
  {name:"help",description:"List commands and arguments",run:showHelp},
 ];
 function syntax(action:Action){
  const parameter=action.parameter??Object.keys(action.modes??{}).join("|");
  return "/otel "+action.name+(parameter?` [${parameter}]`:"");
 }
 function showHelp(ctx:Ctx){
  tell(ctx,actions.map(action=>`${syntax(action)} — ${action.description}`).join("\n"));
 }
 pi.registerCommand("otel",{
  description:"Inspect OMP telemetry, check delivery and control capture",
  getArgumentCompletions(prefix){
  const [name,part,extra]=prefix.trimStart().toLowerCase().split(/\s+/);
  if(extra!==undefined)return null;
  if(part===undefined){
  const matches=actions.filter(a=>a.name.startsWith(name));
  return matches.length?matches.map(a=>({value:a.name,label:a.name,description:a.description})):null;
  }
  const action=actions.find(a=>a.name===name);
  if(!action)return null;
  const choices=action.parameter==="trace-id"
  ?[...new Set([lastTrace,...primary.recent])].filter(hexId)
  :action.parameter==="days"?["1","7","14","30","90"]:Object.keys(action.modes??{});
  const matches=choices.filter(choice=>choice.startsWith(part));
  return matches.length?matches.map(choice=>({value:`${name} ${choice}`,label:choice,
  description:action.modes?.[choice]??action.description})):null;
  },
  async handler(args,ctx){
  let input=args.trim();
  if(!input){
  if(!ctx.hasUI||ctx.mode!=="tui")return showHelp(ctx);
  const options=actions.flatMap(({name,description,modes})=>[
  {label:name,description},
  ...Object.entries(modes??{}).map(([mode,description])=>({label:`${name} ${mode}`,description})),
  ]);
  const selected=await ctx.ui.select("OMP telemetry",options);
  if(!selected)return;
  input=selected;
  }
  const [name,arg="",extra]=input.split(/\s+/);
  const action=actions.find(a=>a.name===name);
  if(!action)return tell(ctx,"Unknown telemetry command. Use /otel help.","warning");
  if(extra!==undefined||(arg&&!action.parameter&&(!action.modes||!Object.hasOwn(action.modes,arg)))){
  return tell(ctx,`Usage: ${syntax(action)}`,"warning");
  }
  await action.run(ctx,arg);
  },
 });
 function showDoctor(ctx:Ctx){
  const local=cfg.config?"ready":"missing or invalid", central=control(cfg,cfg.source);
  tell(ctx,`OTel ${version} doctor • OMP ${ompVersion??"unknown"} • delivery evidence=${testedDelivery?"verified":"limited (unqualified native format)"} • installed settings=${local} (${cfg.reason}) • central control=${central} • exporter=${state()} • trace replay=${traceRetry()?"once":"off"} • native traces=${nativeState()} • usage=${usageState}${usageCoverage()} • Spotlight originals=${cfg.config?.spotlightContent?"enabled":"off"} • advisor usage=${cfg.config?.advisorUsage?"enabled":"off"} • delegated answer handoff=${repairEnabled()?"enabled (set delegatedAnswerHandoff to false to opt out)":"off"}. Use /otel health for storage monitoring or /otel test for transport.`);
 }
 function showHealth(ctx:Ctx){
  if(!cfg.controlDir){tell(ctx,"OTel backend health unavailable: central control not configured. /otel test checks transport only.","warning");return;}
  const central=control(cfg,cfg.source);
  if(!approvedControl.includes(central)){tell(ctx,"OTel backend health unavailable: "+central,"warning");return;}
  try{
  const health=join(directory(cfg.controlDir),"health");
  const body=statOrMissing(health)?readSmall(join(directory(health),"health.json"),4096,true):undefined;
  if(body===undefined){tell(ctx,"OTel backend health report missing.","warning");return;}
  const r=JSON.parse(body),at=isoTime(r?.checkedAt);
  if(!Number.isFinite(at)||at>Date.now()+60000||typeof r?.ok!=="boolean"||num(r.latencyMs)===undefined)throw Error();
  if(Date.now()-at>15*60000){tell(ctx,"OTel backend health report stale (more than 15 minutes old).","warning");return;}
  tell(ctx,`OTel backend ${r.ok?"healthy":"unhealthy"} • checked ${r.checkedAt} • ${r.latencyMs} ms`,r.ok?"info":"warning");
  }catch{tell(ctx,"OTel backend health report invalid or unreadable.","warning");}
 }
 function showTrace(ctx:Ctx,arg:string){
  if(!active()||!allowed(ctx,cfg)){tell(ctx,"Trace links require an active session.","warning");return;}
  const trace=arg||lastTrace;
  if(!hexId(trace)||(trace!==lastTrace&&trace!==lastProbe&&!primary.recent.includes(trace))){tell(ctx,"No matching local trace. Use /otel session for recent trace IDs.","warning");return;}
  const target=trace===lastProbe?validationProject():project;
  const projectId=cfg.config?.phoenixProjects?.[target], phoenix=cfg.config?.phoenixOrigin;
  const suffix=projectId?`/projects/${encodeURIComponent(projectId)}/traces/${trace}`:`/redirects/traces/${trace}`;
  tell(ctx,`OTel trace ${trace} • project=${target} • ${phoenix?phoenix+suffix+" (link does not verify storage)":"configure a trusted phoenixOrigin for a direct link"}.`);
 }
 function explain(ctx:Ctx){
  const why=denial(cfg)??cfg.reason;
  tell(ctx,`OTel ${state()} • full local capture • route=${why} • project=${project} • revision=${cfg.revision} • runtime=${runtime} • usage retention=${cfg.config?.retentionDays??30}d • native traces=${nativeState()}. OMP identifiers and text are recorded; the client sends content as is, including possible secrets. Server retention is independent.`);
 }
 function showCost(ctx:Ctx,args:string){
  const days=reportArgs(args,7),rows=reportRows(ctx,days);if(!rows)return;
  const s=totals(rows);
  const auxiliary=rows.filter(row=>row.purpose).length;
  tell(ctx,`OTel local estimated cost (${days}d) USD ${rows.length===s.missingCost?"unknown":s.usd.toFixed(6)} • responses=${rows.length-auxiliary} tokens=${rows.length===s.missingTokens?"unknown":s.tokens} auxiliary=${auxiliary} missingCost=${s.missingCost} missingTokens=${s.missingTokens} • retained rows only, not provider billing.${usageCoverage()}`);
 }
 function showBudget(ctx:Ctx){
  const limits=cfg.config?.budgets;
  if(!limits){tell(ctx,"OTel budgets not configured in the installed settings.");return;}
  const rows=reportRows(ctx,32);if(!rows)return;
  const date=new Date().toISOString();
  const lines=[["daily",date.slice(0,10),limits.dailyUSD],["monthly",date.slice(0,7),limits.monthlyUSD]].map(([period,prefix,limit])=>{
  const current=rows.filter(row=>row.time.startsWith(String(prefix))), s=totals(current);
  const oldest=current.reduce((first,row)=>row.time<first?row.time:first,date);
  const start=prefix+(period==="monthly"?"-01":"")+"T00:00:00.000Z";
  const status=s.usd>Number(limit)?"exceeded":s.missingCost||!current.length?"unknown":
  oldest>start?"incomplete coverage; below limit in retained rows only":"below limit in retained rows only";
  return `${period} ${status}: ${s.usd.toFixed(6)} / ${limit} USD estimated; missingCost=${s.missingCost}; oldest retained=${current.length?oldest:"none"}`;
  });
  tell(ctx,"OTel budget (UTC; advisory, local retained usage only) • "+lines.join(" • ")+usageCoverage());
 }
 function compare(ctx:Ctx,args:string){
  const days=reportArgs(args,7),rows=reportRows(ctx,days);if(!rows)return;
  const groups=new Map<string,UsageEvent[]>();
  for(const row of rows){
  if(row.purpose)continue;
  const key=row.provider+"/"+row.model,group=groups.get(key);if(group)group.push(row);else groups.set(key,[row]);
  }
  const items=[...groups].sort((a,b)=>b[1].length-a[1].length||a[0].localeCompare(b[0])).slice(0,20).map(([group,values])=>{
  const s=totals(values), durations=values.map(v=>v.durationMs!).sort((a,b)=>a-b);
  return `${group}: n=${values.length} errors/aborts=${s.failed} p50=${durations[Math.ceil(values.length/2)-1]}ms p95=${durations[Math.ceil(values.length*.95)-1]}ms estimatedUSD=${s.missingCost===values.length?"unknown":s.usd.toFixed(6)} missingCost=${s.missingCost}`;
  });
  tell(ctx,`OTel model comparison (${days}d, up to 20 models; observed, not controlled)${usageCoverage()}\n${items.join("\n")||"No retained responses."}`);
 }
 function exportUsage(ctx:Ctx){
  if(!allowLocalReport(ctx)){tell(ctx,"Export requires valid installed settings and no persistent stop.","warning");return;}
  try{
  primary.journal(ctx);
  const {filename,rows}=localUsage(cfg,undefined,true);
  usageState="ready";
  tell(ctx,`OTel wrote ${rows.length} sanitized usage rows to ${filename} in managed state. No upload performed.${usageCoverage()}`);
  }catch(e){
  usageState=e instanceof UsageBusy?"busy":"unavailable";
  tell(ctx,"Could not write local usage export: ledger "+usageState+"."+usageCoverage(),"error");
  }
 }
 async function resume(ctx:Ctx){
  if(!allowed(ctx,cfg)||ctx.isIdle?.()===false){tell(ctx,"Resume from an idle OMP session.","warning");return;}
  paused=false;await enable(ctx);tell(ctx,"OTel "+state());
 }
 function pause(ctx:Ctx,mode:string){
  if(mode==="persistent"){
  paused=true;stop("paused");
  try{
  stateDirectory(cfg);
  const file=emergency(cfg);
  if(!statOrMissing(file))writeFileSync(file,"disabled\n",{flag:"wx",mode:0o600});
  reasonOff="persistent disable";
  ctx.ui.notify("OTel disabled for this installation. Remove the local DISABLED file and restart OMP to resume. Separate native exporters are unaffected.","warning");
  }catch{ctx.ui.notify("Only this instance paused. Could not persist. Close OMP and check state directory permissions.","error");}
  return;
  }
  paused=true;stop("paused");ctx.ui.notify("OTel paused until /otel on or restart. In-flight requests may complete. Separate native exporters are unaffected.","info");
 }
 function showSession(ctx:Ctx){
  tell(ctx,`session=${primary.sid??"-"} agent=${primary.agentId??"-"} runs=${primary.runCount} advisorToolEvents=${advisorToolEvents} probe=${lastProbe||"-"} validation=${probeId||"-"} recent=${primary.recent.join(" ")}`);
 }
 function showRequest(ctx:Ctx){
  const r=primary.lastRequest;
  if(!r){tell(ctx,"No captured assistant response in this session.");return;}
  tell(ctx,`OTel request=${r.requestId??"-"} response=${r.responseId??"-"} trace=${r.trace} span=${r.spanId} entry=${r.entryId??"-"} • ${r.provider}/${r.requestedModel??r.model} • reported=${r.model} upstream=${r.upstreamProvider??"-"}/${r.upstreamModel??"-"} tier=${r.serviceTier??"-"} • ${r.status} ${r.durationMs}ms ttft=${r.ttftMs??"-"}ms retries=${r.providerRetries??"-"}`);
 }
 async function showContext(ctx:Ctx){
  const info=await contextInfo(ctx);
  if(!info||!Object.values(info.gauges).some(v=>v!==undefined)){tell(ctx,"OMP context usage unavailable.");return;}
  const g=info.gauges;
  tell(ctx,`OMP context • window=${g["omp.context.window_tokens"]??"-"} used=${g["omp.context.used_tokens"]??"-"} free=${g["omp.context.free_tokens"]??"-"} threshold=${g["omp.context.compact_threshold_tokens"]??"-"} • ${Array.from(info.categories,([id,tokens])=>id+"="+tokens).join(" ")}`);
 }
 function showUsage(ctx:Ctx){
  const native=Object.entries(sessionTotals(ctx)).map(([k,v])=>k.slice("omp.session.".length)+"="+v).join(" ");
  tell(ctx,"OMP captured usage "+Object.entries(primary.usage).map(([k,v])=>k+"="+(k==="usd"?v.toFixed(9):v)).join(" ")+
  "\nOMP session (includes child cost; not additive): "+(native||"unavailable"));
 }
 async function verifyStorage(sampleId:string,mark:AbortController,project:string){
  if(!cfg.controlDir)return "central broker not configured";
  try{
  const root=directory(cfg.controlDir);
  const reports=directory(join(root,"reports"));
  if(!active()||mark!==cancellation)return "capture stopped";
  publish(join(directory(join(root,"requests")),sampleId+".json"),JSON.stringify({id:sampleId,project,client:instance})+"\n",0o640);
  const deadline=performance.now()+45000;
  while(performance.now()<deadline){
  if(!active()||mark!==cancellation)return "capture stopped";
  const report=join(reports,sampleId+".json"),entry=statOrMissing(report);
  const body=entry?.nlink===2?undefined:readSmall(report,4096);
  if(body!==undefined){
  const r=JSON.parse(body);
  if(r?.id!==sampleId||r.project!==project||r.client!==instance||typeof r.stored!=="boolean"||
  !Number.isSafeInteger(r.traceCount)||r.traceCount<0||!Number.isSafeInteger(r.metricCount)||r.metricCount<0||num(r.latencyMs)===undefined)return "invalid broker report";
  if(r.stored===true&&r.traceCount===1&&r.metricCount===1)return {latency:r.latencyMs};
  return `broker reported stored=${r.stored} traces=${r.traceCount} metrics=${r.metricCount}`;
  }
  const {promise,resolve}=Promise.withResolvers<void>();
  setTimeout(resolve,Math.min(500,Math.max(0,deadline-performance.now())));
  await promise;
  }
  return "broker report timed out";
  }catch{return "broker request or report unavailable";}
 }
 async function probe(ctx:Ctx,mode:string){
  if(!active()||!allowed(ctx,cfg)||ctx.isIdle?.()===false||probing||primary.run||lastProbe){
  tell(ctx,"Use /otel test [validate|end-to-end] once per idle session with trace capture. Check /otel status.","warning");return;
  }
  const target=validationProject();
  if(mode==="validate"&&target!==project){
  tell(ctx,"Use /otel test validate in the validation project only. Ordinary /otel test checks delivery from here.","warning");return;
  }
  probing=true;
  try{
  const sampleId=protocolId(32,primary.sid), mark=cancellation;
  lastProbe=sampleId;
  if(mode==="validate")probeId=sampleId;
  const testResource={attributes:resource.attributes.map(a=>a.key==="openinference.project.name"
  ?{key:a.key,value:{stringValue:target}}:a)};
  const end=now(),at=attrs({"step9.run_id":sampleId,"step9.client":instance,"omp.runtime":runtime,"host.name":identity.device,"omp.project":target,"user.id":identity.user});
  const sample={name:"omp.transport.check",kind:1,traceId:sampleId,spanId:protocolId(16,primary.sid),startTimeUnixNano:(BigInt(end)-1000000n).toString(),endTimeUnixNano:end,
  attributes:at.concat(attrs({"openinference.span.kind":"CHAIN","omp.synthetic":true,"omp.extension.version":version,...(ompVersion?{"omp.version":ompVersion}:{})})),status:{code:1}};
  const metric={name:"lab.omp.transport.check",unit:"1",gauge:{dataPoints:[{asDouble:1,timeUnixNano:end,attributes:at}]}};
  const [t,m]=await Promise.all([post("traces",traceBody([sample],testResource),1),post("metrics",metricBody([metric],testResource),1)]);
  accepted+=t.accepted;points+=m.accepted;dropped+=t.rejected;metricDrops+=m.rejected;
  const ack=t.accepted===1&&m.accepted===1;
  if(mark===cancellation)lastTrace=sampleId;
  const detail=`${instance} traces=${t.accepted} (${t.result}) metrics=${m.accepted} (${m.result}) id=${sampleId} project=${target}`;
  if(mode!=="end-to-end"||!ack){tell(ctx,(ack?"ACCEPTED ":"CHECK ")+detail+(ack?" • transport ACK only":""),ack?"info":"error");return;}
  const verified=await verifyStorage(sampleId,mark,target);
  tell(ctx,typeof verified==="string"?`ACK ${detail} • storage not verified: ${verified}`:`VERIFIED ${detail} • stored one trace and metric • ${verified.latency} ms`,typeof verified==="string"?"warning":"info");
  }finally{probing=false;}
 }
 async function showStatus(ctx:Ctx){
  await drain();
  tell(ctx,instance+" "+version+" "+state()+" full project="+project+" service="+service+" | spans="+accepted+" metrics="+points+" queued="+queue.length+" dropped="+dropped+" metricDrops="+metricDrops+" warnings="+warnings+" unconfirmedSpans="+uncertain.traces+" unconfirmedMetrics="+uncertain.metrics+" pending="+(Number(!!flight)+pending.size+Number(probing))+" clipped="+cut+" fields="+([...clipped].join(",")||"-")+" trace="+lastTrace+" localUsageDeferred="+usageDeferred+" localUsageLost="+usageLost()+" localUsageWriteFailures="+usageWriteFailures+" localUsageSaturated="+usageSaturated+"\n"+issueSummary()+history.join(" | "));
 }
}
