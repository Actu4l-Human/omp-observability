import {execFile} from 'node:child_process';
import {promisify} from 'node:util';
import {join,resolve} from 'node:path';
import {tmpdir} from 'node:os';
import {realpath,mkdir,mkdtemp,writeFile,copyFile,rm} from 'node:fs/promises';
import assert from 'node:assert/strict';

// Windows TEMP may be a short 8.3 alias. Give OMP the canonical profile path.
const home=await realpath(await mkdtemp(join(process.env.RUNNER_TEMP||tmpdir(),'omp-observe-')));
const root=resolve(import.meta.dirname,'..');
const agent=join(home,'.omp','agent');
const workspace=join(home,'workspace');
const env=Object.fromEntries(Object.entries(process.env).filter(([k])=>/^(PATH|SYSTEMROOT|WINDIR|COMSPEC|PATHEXT)$/i.test(k)));
Object.assign(env,{HOME:home,USERPROFILE:home,TEMP:home,TMP:home,TMPDIR:home,APPDATA:home,LOCALAPPDATA:home,
  XDG_CONFIG_HOME:join(home,'config'),XDG_CACHE_HOME:join(home,'cache'),XDG_DATA_HOME:join(home,'data'),
  PI_TEST_RUNTIME:'1',PI_AI_CODEX_CLIENT_VERSION:'0.172.0',NODE_ENV:'test',CI:'1',DO_NOT_TRACK:'1',NO_COLOR:'1',TERM:'dumb',
  HTTPS_PROXY:'http://127.0.0.1:1',HTTP_PROXY:'http://127.0.0.1:1'});
async function doctor(expected){
  const job=promisify(execFile)(process.env.OMP_BIN||'omp',
    ['--offline','--no-lsp','--no-skills','--no-rules','--no-context-files','--no-session','--no-title',
     '--model','fixture/unused','-e',join(root,'index.ts'),'--mode','rpc'],
    {cwd:workspace,env,timeout:30000,maxBuffer:2000000});
  let out='';
  job.child.stdout.on('data',chunk=>{
    out+=chunk;
    if(out.includes('extension_ui_request')&&!job.child.stdin.writableEnded) job.child.stdin.end();
  });
  job.child.stdin.write(JSON.stringify({type:'prompt',message:'/otel doctor',id:'check'})+'\n');
  const {stdout}=await job;
  const replies=stdout.trim().split('\n').map(line=>JSON.parse(line)).filter(f=>f.method==='notify');
  assert.ok(replies.some(f=>f.message.includes(expected)),JSON.stringify(replies));
}
try{
  await mkdir(agent,{recursive:true});
  await mkdir(workspace);
  await writeFile(join(agent,'models.yml'),JSON.stringify({providers:{fixture:{
    baseUrl:'http://127.0.0.1:1',api:'openai-completions',apiKey:'fixture',models:[{id:'unused',name:'Fixture'}]
  }}}));
  await doctor('Observability disabled');
  const dir=join(agent,'observability');
  await mkdir(dir,{mode:0o700});
  await copyFile(join(root,'settings.example.json'),join(dir,'settings.json'));
  await writeFile(join(dir,'DISABLED'),'stop',{mode:0o600});
  await writeFile(join(dir,'connection.json'),JSON.stringify({instance:'demo',capture:'full',endpoint:'https://example.org',token:'a'.repeat(64)}),{mode:0o600});
  await doctor('persistent disable');
  console.log('PASS native OMP command and persistent stop');
}finally{
  await rm(home,{recursive:true,force:true,maxRetries:4});
}
