import { createRemoteJWKSet, jwtVerify } from "npm:jose@5.10.0";

const issuer = "https://token.actions.githubusercontent.com";
const audience = "foodradar-tw:task-pool-clear";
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
  if (String(claims.repository_id) !== "1346405360" ||
      claims.workflow_ref !== workflow || claims.ref !== "refs/heads/main" ||
      !["push","schedule","workflow_dispatch"].includes(String(claims.event_name)) ||
      !/^\d+$/.test(run) || !Number.isSafeInteger(attempt) || attempt < 1) {
    return json({error:"workflow_not_authorized"},403);
  }
  const url = Deno.env.get("SUPABASE_URL");
  const key = Deno.env.get("SUPABASE_SERVICE_ROLE_KEY");
  if (!url || !key) return json({error:"server_configuration_missing"},503);
  try {
    const response = await fetch(url + "/rest/v1/rpc/foodradar_clear_both_pools", {
      method:"POST", headers:{"apikey":key,"Authorization":"Bearer "+key,
        "Content-Type":"application/json"},
      body:JSON.stringify({p_project:"frt",p_run_id:run,p_run_attempt:attempt})
    });
    if (!response.ok) {
      console.error("FR pool reset RPC status",response.status);
      return json({error:"pool_reset_rejected"},409);
    }
    const result=await response.json();
    if (!Number.isSafeInteger(result.deleted) || !Number.isSafeInteger(result.deleted_db) || result.run_id!==run || result.run_attempt!==attempt) return json({error:"invalid_reset_result"},502);
    return json(result);
  } catch {
    return json({error:"pool_reset_unavailable"},503);
  }
});
