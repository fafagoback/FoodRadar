import { createRemoteJWKSet, jwtVerify } from "npm:jose@5.10.0";

const issuer = "https://token.actions.githubusercontent.com";
const audience = "foodradar-tw:task-pool";
const keys = createRemoteJWKSet(new URL(issuer + "/.well-known/jwks"));
const workflow = "fafagoback/FoodRadar-TW/.github/workflows/crawl.yml@refs/heads/main";
const json = (body: object, status = 200) => new Response(JSON.stringify(body), {
  status, headers: {"Content-Type":"application/json","Cache-Control":"no-store"}
});

Deno.serve(async (req) => {
  if (req.method !== "POST") return json({error:"method_not_allowed"},405);
  const token = req.headers.get("x-fr-workflow-token");
  if (!token) return json({error:"missing_workflow_token"},401);
  let claims;
  try {
    ({payload: claims} = await jwtVerify(token, keys, {
      issuer, audience, algorithms:["RS256"], requiredClaims:["exp","iat","sub"]
    }));
  } catch {
    return json({error:"invalid_workflow_token"},401);
  }
  const run = String(claims.run_id ?? "");
  const attempt = Number(claims.run_attempt);
  // Log safe rule names only. Never log or return bearer-token contents.
  const denied: string[] = [];
  if (String(claims.repository_id) !== "1346405360") denied.push("repository_id");
  if (claims.workflow_ref !== workflow) denied.push("workflow_ref");
  if (claims.ref !== "refs/heads/main") denied.push("ref");
  if (!["push","schedule","workflow_dispatch"].includes(String(claims.event_name)))
    denied.push("event_name");
  if (!/^\d+$/.test(run)) denied.push("run_id");
  if (!Number.isSafeInteger(attempt) || attempt < 1) denied.push("run_attempt");
  if (denied.length) {
    console.error("FRT_WORKFLOW_OIDC_DENIED", JSON.stringify({
      rules:denied, run_id:run, attempt,
    }));
    return json({error:"workflow_not_authorized"},403);
  }
  const url = Deno.env.get("SUPABASE_URL");
  const key = Deno.env.get("SUPABASE_SERVICE_ROLE_KEY");
  if (!url || !key) return json({error:"server_configuration_missing"},503);
  try {
    const body = await req.json();
    if (body.op === "threads_read" || body.op === "threads_write") {
      const write = body.op === "threads_write";
      const value = body.args?.optimal_threads;
      if (write && (!Number.isSafeInteger(value) || value < 1))
        return json({error:"invalid_thread_count"},400);
      const result = await fetch(url + "/rest/v1/FRT_crawl_settings?id=eq.1&select=optimal_threads", {
        method: write ? "PATCH" : "GET",
        headers: {"apikey":key,"Authorization":"Bearer "+key,"Content-Type":"application/json",
          "Prefer":"return=representation"},
        ...(write ? {body:JSON.stringify({optimal_threads:value})} : {})
      });
      if (!result.ok) return json({error:"thread_setting_unavailable"},503);
      const rows = await result.json();
      if (!Array.isArray(rows) || rows.length !== 1 || !Number.isSafeInteger(rows[0].optimal_threads) || rows[0].optimal_threads < 1)
        return json({error:"invalid_stored_thread_count"},503);
      return json(rows[0]);
    }
    if (!["seed","read","exchange","finalize","reset","cleanup","purge","control"].includes(body.op))
      return json({error:"invalid_operation"},400);
    const requestedRun=String(body.args?.pool_run_id??run);
    const requestedAttempt=Number(body.args?.pool_attempt??attempt);
    const crossRun=requestedRun!==run;
    const historicalRead=crossRun&&claims.event_name==="workflow_dispatch"&&/^\d+$/.test(requestedRun)&&BigInt(requestedRun)<BigInt(run)&&
      (body.op==="read"||(body.op==="control"&&body.args?.action==="status"));
    if((crossRun&&!historicalRead)||!Number.isSafeInteger(requestedAttempt)||requestedAttempt<1||(!crossRun&&requestedAttempt>attempt)||(requestedAttempt!==attempt&&["purge","cleanup"].includes(body.op)))return json({error:"invalid_pool_identity"},403);
    const control=body.op==="control";
    const response = await fetch(url + "/rest/v1/rpc/" + (control?"foodradar_live_pool_control":"frt_pool_command"), {
      method:"POST", headers:{"apikey":key,"Authorization":"Bearer "+key,
        "Content-Type":"application/json"},
      body:JSON.stringify(control?{p_project:"frt",p_phase:"crawl",p_run_id:requestedRun,p_run_attempt:requestedAttempt,p_action:body.args?.action,p_args:body.args??{}}:{p_run_id:requestedRun,p_run_attempt:requestedAttempt,p_op:body.op,p_args:body.args??{}})
    });
    if (!response.ok) {
      console.error("FR task pool RPC",body.op,response.status);
      const headers = {"Content-Type":"application/json","Cache-Control":"no-store"};
      const retry = response.headers.get("Retry-After");
      if (retry) headers["Retry-After"] = retry;
      return new Response(JSON.stringify({error:"pool_rpc_rejected",status:response.status}),{status:response.status,headers});
    }
    return json(await response.json());
  } catch {
    return json({error:"pool_unavailable"},503);
  }
});
