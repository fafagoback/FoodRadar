const {spawnSync}=require('node:child_process');
const index=process.env.INPUT_INDEX,phase=process.env.INPUT_PHASE;
if (!/^\d+$/.test(index||'') || !['crawl','db'].includes(phase)) throw Error('Invalid worker inputs');
const args=phase==='crawl' ? ['src/batch_crawl.py','live','--index',index,'--discovery-file','data/discovery/worker-roster.json.zst'] : ['src/fr_db/db_worker.py','live','--index',index,'--plan','data/frt-input/frt-db-plan.json'];
const result=spawnSync('python',args,{cwd:process.env.GITHUB_WORKSPACE,stdio:'inherit',env:process.env});
if(result.error)throw result.error;
process.exitCode=result.status===null?1:result.status;
