const {spawn}=require('node:child_process');
const index=process.env.INPUT_INDEX,phase=process.env.INPUT_PHASE;
if (!/^\d+$/.test(index||'') || !['crawl','db','pool-crawl','pool-db'].includes(phase)) throw Error('Invalid worker inputs');
const coordinator=phase.startsWith('pool-');
const env={...process.env};
if(env.FR_RUNNER_POOL_REPLACEMENT==='1' && !coordinator && !/^[1-9]\d*$/.test(env.FR_RUNNER_POOL_GENERATION||'')) throw Error('Missing Runner generation');
if (env.FR_QUEUE_BACKEND==='runner' && !coordinator) env.FR_RUNNER_POOL_WORKER=String(phase==='crawl'?Number(index)+1:Number(index));
if (coordinator) env.PYTHONPATH='src'+(env.PYTHONPATH?':'+env.PYTHONPATH:'');
const args=coordinator ? ['-m','runner_pool.service','--phase',phase.slice(5),'--pool',env.FR_RUNNER_POOL_FILE||'data/pool.sqlite'] : phase==='crawl' ? ['src/batch_crawl.py','live','--index',index,'--discovery-file','data/discovery/worker-roster.json.zst'] : ['src/fr_db/db_worker.py','live','--index',index,'--plan','data/frt-input/frt-db-plan.json'];
const child=spawn('python',args,{cwd:process.env.GITHUB_WORKSPACE,stdio:'inherit',env,detached:process.platform!=='win32'});
let stopping=false,killTimer;
function terminate(signal){
  if(!child.pid)return;
  try{if(process.platform==='win32')child.kill(signal);else process.kill(-child.pid,signal);}catch(e){if(e.code!=='ESRCH')throw e;}
}
function cancel(){
  if(stopping)return;
  stopping=true;
  // Do not let a Python executor wait for remaining crawl or upload work.
  terminate('SIGTERM');
  killTimer=setTimeout(()=>{terminate('SIGKILL');process.exit(130);},1500);
}
process.on('SIGINT',cancel);
process.on('SIGTERM',cancel);
child.on('error',error=>{console.error(error.message);process.exitCode=1;});
child.on('exit',(code,signal)=>{
  clearTimeout(killTimer);
  if(stopping){terminate('SIGKILL');process.exitCode=130;}
  else process.exitCode=code===null?1:code;
});
