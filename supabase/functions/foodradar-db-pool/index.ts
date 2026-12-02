import { createRemoteJWKSet, jwtVerify } from "npm:jose@5.10.0";

const issuer = "https://token.actions.githubusercontent.com";
const audience = "foodradar:db-pool";
const keys = createRemoteJWKSet(new URL(issuer + "/.well-known/jwks"));
const profiles: Record<string,{project:string;repo:string;workflow:string}> = {
  "1406536272": {project:"fr",repo:"fafagoback/FoodRadar",workflow:"crawl.yml"},
  "1346405360": {project:"frt",repo:"fafagoback/FoodRadar-TW",workflow:"crawl.yml"},
};
const reply = (value:unknown,status=200)=> new Response(JSON.stringify(value),{
 status,headers:{"Content-Type":"application/json","Cache-Control":"no-store"}
});
Deno.serve(async(req:Request)=>{
 if(req.method!=="POST")return reply({error:"method_not_allowed"},405);
 const raw=req.headers.get("x-fr-workflow-token");
 if(!raw)return reply({error:"missing_oidc_token"},401);
 let claims:Record<string,unknown>;
 try {
  const verified=await jwtVerify(raw,keys,{issuer,audience,algorithms:["RS256"],requiredClaims:["exp","iat","sub"]});
  claims=verified.payload as Record<string,unknown>;
 }catch{return reply({error:"invalid_oidc_token"},401);}
 const profile=profiles[String(claims.repository_id??"")];
 const run=String(claims.run_id??"");
 const attempt=Number(claims.run_attempt);
 if(!profile ||
  claims.ref!=="refs/heads/main" ||
  claims.repository!==profile.repo ||
  ![profile.workflow,...(profile.project==="fr"?["db-distributed.yml"]:["crawl.yml"])].some(w=>claims.workflow_ref===profile.repo+"/.github/workflows/"+w+"@refs/heads/main") ||
  (!["workflow_dispatch","schedule","push"].includes(String(claims.event_name)) && !(String(claims.event_name)==="workflow_run" && ((profile.project==="fr" && claims.workflow_ref==="fafagoback/FoodRadar/.github/workflows/db-distributed.yml@refs/heads/main") || (profile.project==="frt" && claims.workflow_ref==="fafagoback/FoodRadar-TW/.github/workflows/crawl.yml@refs/heads/main")))) ||
  !/^\d+$/.test(run) || !Number.isSafeInteger(attempt)||attempt<1)
  return reply({error:"workflow_not_authorized"},403);
 const url=Deno.env.get("SUPABASE_URL");
 const key=Deno.env.get("SUPABASE_SERVICE_ROLE_KEY");
 if(!url||!key)return reply({error:"pool_not_configured"},503);
 let body:{op?:string;args?:Record<string,unknown>};
 try{body=await req.json();}catch{return reply({error:"invalid_json"},400);}
 if(!["purge","seed","seed_from_crawl","finalize_batch","sources","requeue","retry_failed","claim","heartbeat","local_done","finish","fail","status","results","control"].includes(body.op??""))
  return reply({error:"invalid_operation"},400);
 // Scoped continuation of the verified, already stopped FRT DB stage.
 // Never permits requeue/claim or mutating arbitrary historical runs.
 const resumeTarget=body.args?.resume_target_run_id;
 const resume=resumeTarget!==undefined;
 if(resume && !(
   profile.project==="frt" &&
   claims.event_name==="push" &&
   String(resumeTarget)==="46377612279" &&
   ["finalize_batch","status","results","requeue","claim","fail"].includes(body.op??"")
 ))return reply({error:"unauthorized_resume_source"},403);
 const requestedRun=String(body.args?.pool_run_id??run);
 const requestedAttempt=Number(body.args?.pool_attempt??attempt);
 const crossRun=requestedRun!==run;
 const olderResume=crossRun && claims.event_name==="workflow_dispatch" && /^\d+$/.test(requestedRun) &&
  BigInt(requestedRun)<BigInt(run) &&
  ["seed","status","results","claim","finalize_batch","requeue","control","sources"].includes(body.op??"");
 if((crossRun&&!olderResume) || !Number.isSafeInteger(requestedAttempt) || requestedAttempt<1 ||
    (!crossRun&&requestedAttempt>attempt) || (body.op==="purge"&&(crossRun||requestedAttempt!==attempt||attempt!==1)))
    return reply({error:"invalid_pool_identity"},403);
 const effectiveRun=resume?"46377612279":requestedRun;
 const effectiveAttempt=resume?1:requestedAttempt;
 try {
  if(body.op==="control"){
    const response=await fetch(url+"/rest/v1/rpc/foodradar_live_pool_control",{
      method:"POST",headers:{"apikey":key,"Authorization":"Bearer "+key,"Content-Type":"application/json"},
      body:JSON.stringify({p_project:profile.project,p_phase:"db",p_run_id:effectiveRun,p_run_attempt:effectiveAttempt,p_action:body.args?.action,p_args:body.args??{}})
    });
    if(!response.ok){console.error("DB live pool rejected",response.status);return reply({error:"control_rejected"},response.status);}
    return reply(await response.json());
  }
  if(body.op==="seed_from_crawl"){
    const sourceRun=String(body.args?.source_run_id??"");
    const sourceAttempt=Number(body.args?.source_attempt??1);
    if(!/^\d+$/.test(sourceRun)||!Number.isSafeInteger(sourceAttempt)||sourceAttempt<1)
      return reply({error:"invalid_source_run"},400);
    const afterId=Number(body.args?.after_id??0);
    if(!Number.isSafeInteger(afterId)||afterId<0)
      return reply({error:"invalid_seed_cursor"},400);
    const seeded=await fetch(url+"/rest/v1/rpc/foodradar_db_pool_seed_page",{
      method:"POST",headers:{"apikey":key,"Authorization":"Bearer "+key,"Content-Type":"application/json"},
      body:JSON.stringify({p_project:profile.project,p_run_id:run,p_run_attempt:attempt,
        p_source_run_id:sourceRun,p_source_attempt:sourceAttempt,
        p_after_id:afterId,p_page_size:1000})
    });
    if(!seeded.ok){const errorBody=(await seeded.text()).slice(0,1000);console.error("DB pool seed rejected",profile.project,seeded.status,errorBody);
      return reply({error:"seed_rejected",status:seeded.status,detail:errorBody},seeded.status);}
    return reply(await seeded.json());
  }
  if(body.op==="sources"){
    const inventory=await fetch(url+"/rest/v1/rpc/foodradar_db_pool_sources",{
      method:"POST",headers:{"apikey":key,"Authorization":"Bearer "+key,"Content-Type":"application/json"},
      body:JSON.stringify({p_project:profile.project,p_run_id:effectiveRun,p_run_attempt:effectiveAttempt})
    });
    if(!inventory.ok){console.error("DB source inventory rejected",profile.project,inventory.status);
      return reply({error:"sources_rejected",status:inventory.status},inventory.status);}
    return reply(await inventory.json());
  }
  if(body.op==="retry_failed"){
    if(profile.project!=="frt")return reply({error:"FRT_only_operation"},403);
    const retried=await fetch(url+"/rest/v1/rpc/frt_db_pool_retry_failed",{
      method:"POST",headers:{"apikey":key,"Authorization":"Bearer "+key,"Content-Type":"application/json"},
      body:JSON.stringify({p_run_id:effectiveRun,p_run_attempt:effectiveAttempt})
    });
    if(!retried.ok){
      const detail=(await retried.text()).slice(0,800);
      console.error("FRT failed task retry rejected",retried.status,detail);
      return reply({error:"FRT_retry_rejected",status:retried.status},retried.status);
    }
    return reply(await retried.json());
  }
  if(body.op==="requeue"){
    const resumed=await fetch(url+"/rest/v1/rpc/foodradar_db_pool_requeue",{
      method:"POST",headers:{"apikey":key,"Authorization":"Bearer "+key,"Content-Type":"application/json"},
      body:JSON.stringify({p_project:profile.project,p_run_id:effectiveRun,p_run_attempt:effectiveAttempt})
    });
    if(!resumed.ok){console.error("DB recovery requeue rejected",profile.project,resumed.status);
      return reply({error:"requeue_rejected",status:resumed.status},resumed.status);}
    return reply(await resumed.json());
  }
  if(body.op==="heartbeat"){
    const worker=Number(body.args?.worker);
    if(!Number.isSafeInteger(worker)||worker<1)return reply({error:"invalid_worker"},400);
    const renewed=await fetch(url+"/rest/v1/rpc/foodradar_db_pool_heartbeat",{
      method:"POST",headers:{"apikey":key,"Authorization":"Bearer "+key,"Content-Type":"application/json"},
      body:JSON.stringify({p_project:profile.project,p_run_id:run,p_run_attempt:attempt,p_worker:worker})
    });
    if(!renewed.ok){console.error("DB pool heartbeat rejected",profile.project,renewed.status);
      return reply({error:"heartbeat_rejected",status:renewed.status},renewed.status);}
    return reply(await renewed.json());
  }
  if(body.op==="claim"){
    const worker=Number(body.args?.worker);
    if(!Number.isSafeInteger(worker)||worker<1)return reply({error:"invalid_worker"},400);
    const preferred=String(body.args?.preferred_artifact??"");
    const requestId=String(body.args?.request_id??"");
    if(requestId && !/^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(requestId))
      return reply({error:"invalid_claim_request_id"},400);
    const claimed=await fetch(url+"/rest/v1/rpc/"+(requestId?"foodradar_db_pool_claim_v2":"foodradar_db_pool_claim"),{
      method:"POST",headers:{"apikey":key,"Authorization":"Bearer "+key,"Content-Type":"application/json"},
      body:JSON.stringify({p_project:profile.project,p_run_id:effectiveRun,p_run_attempt:effectiveAttempt,
        p_worker:worker,p_preferred_artifact:preferred,...(requestId?{p_request_id:requestId}:{})})
    });
    if(!claimed.ok){const details=(await claimed.text()).slice(0,1200);
      console.error("DB pool claim rejected",profile.project,claimed.status,details);
      return reply({error:"claim_rejected",status:claimed.status},claimed.status);}
    return reply(await claimed.json());
  }
  if(body.op==="finalize_batch"){
    const worker=Number(body.args?.worker);
    const artifact=String(body.args?.artifact??"");
    const rows=body.args?.rows;
    if(!Number.isSafeInteger(worker)||!artifact||!Array.isArray(rows)||rows.length>1000)return reply({error:"invalid_batch"},400);
    const finalized=await fetch(url+"/rest/v1/rpc/foodradar_db_pool_finalize_batch",{
      method:"POST",headers:{"apikey":key,"Authorization":"Bearer "+key,"Content-Type":"application/json"},
      body:JSON.stringify({p_project:profile.project,p_run_id:effectiveRun,p_run_attempt:effectiveAttempt,
        p_worker:worker,p_artifact:artifact,p_rows:rows})
    });
    if(!finalized.ok){console.error("DB pool finalize rejected",profile.project,finalized.status);
      return reply({error:"finalize_rejected",status:finalized.status},finalized.status);}
    return reply(await finalized.json());
  }
  const upstream=await fetch(url+"/rest/v1/rpc/foodradar_db_pool_command",{
   method:"POST",headers:{"apikey":key,"Authorization":"Bearer "+key,"Content-Type":"application/json"},
   body:JSON.stringify({p_project:profile.project,p_run_id:effectiveRun,p_run_attempt:effectiveAttempt,p_op:body.op,p_args:body.args??{}})
  });
  if(!upstream.ok){const errorBody=(await upstream.text()).slice(0,1200);console.error("DB pool command failed",profile.project,body.op,upstream.status,errorBody);return reply({error:"pool_rpc_rejected",status:upstream.status,detail:errorBody},upstream.status);}
  return reply(await upstream.json());
 }catch(e){console.error("DB pool unavailable",e);return reply({error:"pool_unavailable"},503);}
});
