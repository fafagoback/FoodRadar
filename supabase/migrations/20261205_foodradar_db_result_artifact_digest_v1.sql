CREATE OR REPLACE FUNCTION public.foodradar_db_pool_command(p_project text, p_run_id text, p_run_attempt integer, p_op text, p_args jsonb DEFAULT '{}'::jsonb)
 RETURNS jsonb
 LANGUAGE plpgsql
 SET search_path TO 'public', 'pg_temp'
AS $function$
declare
 tab text;
 rec jsonb;
 response jsonb;
 n integer;
 worker integer;
 exp timestamptz;
 token uuid;
 row_id bigint;
 after_id bigint;
 candidate jsonb;
 batch jsonb;
begin
 if p_project not in ('fr','frt') or p_run_id !~ '^[0-9]+$'
   or p_run_attempt < 1 or p_run_attempt is null then
   raise exception 'invalid DB pool identity';
 end if;
 tab := case p_project when 'fr' then 'public."FR_db_task_pool"' else 'public."FRT_db_task_pool"' end;
 worker:=nullif(p_args->>'worker','')::int;
 if p_op = 'purge' then
   if p_run_attempt<>1 then raise exception 'rerun must retain DB pool'; end if;
   execute format('lock table %s in access exclusive mode',tab);
   execute format('select count(*) from %s where run_id::numeric>$1::numeric or (run_id=$1 and run_attempt>$2)',tab) into n using p_run_id,p_run_attempt;
   if n>0 then raise exception 'newer DB pool exists'; end if;
   execute format('select count(*) from %s',tab) into n;
   execute format('truncate table %s',tab);
   return jsonb_build_object('deleted',n);
 elsif p_op='seed' then
   execute format('lock table %s in share row exclusive mode',tab);
   execute format('select count(*) from %s where run_id<>$1 or run_attempt<>$2',tab) into n using p_run_id,p_run_attempt;
   if n>0 then raise exception 'DB pool belongs to another run; resume must not reseed or mix pools'; end if;
   if jsonb_typeof(p_args->'rows')!='array' or jsonb_array_length(p_args->'rows')>1000 then
     raise exception 'invalid seed batch';
   end if;
   if exists (select 1 from jsonb_array_elements(p_args->'rows') r
              where length(coalesce(r->>'store_uuid','')) not between 1 and 128
                 or coalesce(r->>'source','')='') then
      raise exception 'invalid store row';
   end if;
   execute format($q$
     insert into %s (run_id,run_attempt,store_uuid,source,priority)
     select $1,$2,r->>'store_uuid',r->'source',coalesce((r->>'priority')::int,0)
     from jsonb_array_elements($3) r
     on conflict (run_id,run_attempt,store_uuid) do nothing$q$,tab)
     using p_run_id,p_run_attempt,p_args->'rows';
   get diagnostics n=row_count;
   return jsonb_build_object('inserted',n);
 elsif p_op='claim' then
   if worker not between 1 and 10000 then raise exception 'invalid worker'; end if;
   execute format($q$
     with chosen as (
       select id from %s
       where run_id=$1 and run_attempt=$2
         and status='pending'
       order by (source->>'artifact' = $3) desc, priority desc, id
       for update skip locked limit 1
     ), change as (
       update %s t set status='running',worker_id=$4,lease_token=gen_random_uuid(),
         retry_count=t.retry_count+1,lease_expires_at=null,updated_at=now()
       from chosen c where t.id=c.id
       returning t.id,t.store_uuid,t.source,t.lease_token,t.retry_count,t.lease_expires_at
     ) select to_jsonb(change) from change$q$,tab,tab)
     into candidate using p_run_id,p_run_attempt,coalesce(p_args->>'preferred_artifact',''),worker;
   if candidate is not null then return jsonb_build_object('claimed',candidate,'drained',false); end if;
   execute format('select count(*) from %s where run_id=$1 and run_attempt=$2 and status not in (''completed'',''failed'')',tab)
      into n using p_run_id,p_run_attempt;
   return jsonb_build_object('claimed',null,'drained',n=0,'outstanding',n);
 elsif p_op='heartbeat' then
   raise exception 'DB heartbeat is disabled; claim and finish only';
 elsif p_op in ('local_done','finish','fail') then
   token=(p_args->>'token')::uuid;
   if worker not between 1 and 10000 or token is null then raise exception 'invalid completion identity'; end if;
   if p_op='local_done' then
     execute format('update %s set status=''local_done'',lease_expires_at=null,updated_at=now() where run_id=$1 and run_attempt=$2 and store_uuid=$3 and worker_id=$4 and lease_token=$5 and status in (''running'',''local_done'')',tab)
       using p_run_id,p_run_attempt,p_args->>'store_uuid',worker,token;
   else
     if p_op='finish' and (p_args->'result'->>'artifact') is null then
       raise exception 'durable artifact required for finish';
     end if;
     execute format('update %s set status=$6,result=$7,updated_at=now(),lease_expires_at=null where run_id=$1 and run_attempt=$2 and store_uuid=$3 and worker_id=$4 and lease_token=$5 and status in (''running'',''local_done'')',tab)
       using p_run_id,p_run_attempt,p_args->>'store_uuid',worker,token,
             case when p_op='finish' then 'completed' else 'failed' end,p_args->'result';
   end if;
   get diagnostics n=row_count;
   if n=0 then raise exception 'stale or unowned DB task'; end if;
   return jsonb_build_object('updated',n);
 elsif p_op='status' then
   execute format('select coalesce(jsonb_object_agg(status,n),''{}''::jsonb) from (select status,count(*) n from %s where run_id=$1 and run_attempt=$2 group by status) s',tab)
     into rec using p_run_id,p_run_attempt;
   return rec;
 elsif p_op='results' then
   -- Optional compact proof; legacy callers and per-row recovery stay compatible.
   IF p_args->>'mode'='artifact_digest_v1' THEN
     EXECUTE format($q$SELECT jsonb_build_object('mode','artifact_digest_v1','groups',
       coalesce(jsonb_agg(jsonb_build_object('artifact',artifact,'count',n,'sha256',digest) ORDER BY artifact COLLATE "C"),'[]'::jsonb))
       FROM (SELECT result->>'artifact' artifact,count(*) n,
       encode(sha256(convert_to(string_agg(store_uuid||':'||(result->>'sha256'),E'\n' ORDER BY store_uuid COLLATE "C"),'UTF8')),'hex') digest
       FROM %s WHERE run_id=$1 AND run_attempt=$2 AND status='completed' GROUP BY result->>'artifact') x$q$,tab)
       INTO rec USING p_run_id,p_run_attempt;
     RETURN rec;
   END IF;
   after_id=coalesce((p_args->>'after_id')::bigint,0);
   execute format('select coalesce(jsonb_agg(to_jsonb(r)),''[]''::jsonb) from (select id,store_uuid,status,result from %s where run_id=$1 and run_attempt=$2 and status in (''completed'',''failed'') and id>$3 order by id limit 1000) r',tab)
     into rec using p_run_id,p_run_attempt,after_id;
   return rec;
 else
   raise exception 'unsupported DB pool operation';
 end if;
end $function$
;
