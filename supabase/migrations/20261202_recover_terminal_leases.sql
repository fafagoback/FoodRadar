CREATE OR REPLACE FUNCTION public.foodradar_db_pool_requeue(p_project text, p_run_id text, p_run_attempt integer)
 RETURNS jsonb
 LANGUAGE plpgsql
 SET search_path TO 'public', 'pg_temp'
AS $function$
declare tab text; n integer; remaining integer;
begin
 if p_project not in ('fr','frt') or p_run_id !~ '^[0-9]+$'
  or p_run_attempt is null or p_run_attempt<1 then
  raise exception 'invalid DB recovery identity';
 end if;
 tab:=case p_project when 'fr' then 'public.fr_db_task_pool' else 'public.frt_db_task_pool' end;
 execute format($q$
   with limited as (
     select id from %s
     where run_id=$1 and run_attempt=$2 and status in ('running','local_done','failed')
     order by id for update skip locked limit 500
   )
   update %s t set status='pending',worker_id=null,lease_token=null,
      lease_expires_at=null,claim_request_id=null,retry_count=case when t.status='failed' then 0 else t.retry_count end,updated_at=now()
   from limited where t.id=limited.id
 $q$,tab,tab) using p_run_id,p_run_attempt;
 get diagnostics n=row_count;
 execute format($q$
   select count(*) from %s where run_id=$1 and run_attempt=$2
     and status in ('running','local_done','failed')
 $q$,tab) into remaining using p_run_id,p_run_attempt;
 return jsonb_build_object('requeued',n,'remaining',remaining);
end $function$;

CREATE OR REPLACE FUNCTION public.fr_pool_command(p_run_id text, p_run_attempt integer, p_op text, p_args jsonb)
 RETURNS jsonb
 LANGUAGE plpgsql
 SET search_path TO ''
AS $function$
declare n integer; slots integer; w integer; own text; request_id text; finished jsonb; claimed jsonb; parent public.fr_task_pool%rowtype; result_json jsonb; sec jsonb; 
begin
 if p_run_id is null or p_run_id !~ '^[0-9]+$' or p_run_attempt is null or p_run_attempt<1 or p_args is null then raise exception 'invalid run identity'; end if;
 if p_op='seed' then
  if jsonb_typeof(p_args->'rows') is distinct from 'array' or jsonb_array_length(p_args->'rows')>1000 then raise exception 'invalid seed batch'; end if;
  if exists(select 1 from public.fr_task_pool where run_id<>p_run_id or run_attempt<>p_run_attempt) then raise exception 'pool belongs to another run'; end if;
  insert into public.fr_task_pool(run_id,run_attempt,task_key,task_type,payload,priority)
  select p_run_id,p_run_attempt,r.sid,'store',jsonb_build_object('sid',r.sid,'epoch',p_args->>'epoch','source_sha',p_args->>'source_sha'),greatest(1,r.weight)
  from jsonb_to_recordset(p_args->'rows') as r(sid text,weight integer)
  on conflict(run_id,run_attempt,task_key) do nothing;
  get diagnostics n=row_count;
  return jsonb_build_object('inserted',n);
 elsif p_op='read' then
  select coalesce(jsonb_agg(to_jsonb(t) order by t.id),'[]'::jsonb) into result_json from
   (select id,task_key,task_type,parent_id,payload,priority,status,worker_id,lease_token,lease_expires_at,retry_count,result
    from public.fr_task_pool where run_id=p_run_id and run_attempt=p_run_attempt and id>coalesce((p_args->>'after')::bigint,0) order by id limit 1000) t;
  return result_json;
 elsif p_op='exchange' then
  w=(p_args->>'worker')::integer; own=p_args->>'owner'; slots=(p_args->>'slots')::integer; request_id=p_args->>'request_id'; finished=p_args->'finished';
  if w is null or w not between 1 and 15 or own is null or own !~ '^[0-9]+-[a-f0-9]{32}$' or slots is null or slots < 0 or request_id is null or request_id !~ '^[a-f0-9]{32}$' or jsonb_typeof(finished) is distinct from 'array' then raise exception 'invalid exchange'; end if;
  perform pg_advisory_xact_lock(hashtextextended(p_run_id||':'||p_run_attempt||':'||own,0));
  update public.fr_task_pool t set status='local_done',updated_at=now(),lease_expires_at=null
  from jsonb_to_recordset(finished) as f(task_key text,token uuid)
  where t.run_id=p_run_id and t.run_attempt=p_run_attempt and t.task_key=f.task_key and t.lease_token=f.token and t.worker_id=w and t.result->>'owner'=own and t.status in ('running','local_done');
  get diagnostics n=row_count;
  if n<>jsonb_array_length(finished) then raise exception 'invalid completion lease'; end if;
  -- Renew only when necessary, no repeated heartbeat writes per task.
  update public.fr_task_pool set lease_expires_at=now()+interval '3 minutes',updated_at=now()
   where run_id=p_run_id and run_attempt=p_run_attempt and worker_id=w and status='running' and result->>'owner'=own and lease_expires_at<now()+interval '2 minutes';
  select coalesce(jsonb_agg(to_jsonb(t)),'[]'::jsonb) into claimed from
   (select task_key,task_type,payload,lease_token,worker_id,retry_count,result,lease_expires_at from public.fr_task_pool
    where run_id=p_run_id and run_attempt=p_run_attempt and worker_id=w and status='running' and result->>'owner'=own and result->>'request_id'=request_id) t;
  if jsonb_array_length(claimed)=0 and slots>0 then
   with picked as (select id from public.fr_task_pool where run_id=p_run_id and run_attempt=p_run_attempt and status in ('pending','retry')
        order by priority desc,id for update skip locked limit slots),
    changed as (update public.fr_task_pool t set status='running',worker_id=w,lease_token=gen_random_uuid(),lease_expires_at=now()+interval '3 minutes',updated_at=now(),result=jsonb_build_object('owner',own,'request_id',request_id),retry_count=t.retry_count+1 from picked where t.id=picked.id
      returning t.task_key,t.task_type,t.payload,t.lease_token,t.worker_id,t.retry_count,t.result,t.lease_expires_at)
   select coalesce(jsonb_agg(to_jsonb(changed)),'[]'::jsonb) into claimed from changed;
  end if;
  return jsonb_build_object('finished',n,'claimed',claimed,'drained',not exists(select 1 from public.fr_task_pool where run_id=p_run_id and run_attempt=p_run_attempt and (status in ('pending','retry') or (status='running' and lease_expires_at>now()))));
 elsif p_op='split' then
  select * into parent from public.fr_task_pool where run_id=p_run_id and run_attempt=p_run_attempt
    and task_key=case when p_args->>'key' is null then p_args->>'sid' else (p_args->>'sid')||':section:'||(p_args->>'key') end
    and task_type=case when p_args->>'key' is null then 'store' else 'section' end for update;
  if not found or parent.status<>'running' or parent.lease_token is distinct from (p_args->>'token')::uuid then raise exception 'invalid parent lease'; end if;
  sec=p_args->'sections';
  if jsonb_typeof(sec) is distinct from 'array' or jsonb_array_length(sec) not between 1 and 1000 or (select count(distinct v) from jsonb_array_elements_text(sec) as s(v))<>jsonb_array_length(sec) then raise exception 'invalid section roster'; end if;
  if exists(select 1 from jsonb_array_elements_text(sec) s(v) where length(v)>128 or length(v)=0) then raise exception 'invalid native identity'; end if;
  if p_args->>'key' is not null and (jsonb_array_length(coalesce(parent.payload->'sub_path','[]'::jsonb))>=7 or exists(select 1 from jsonb_array_elements_text(sec) s(v) where v=parent.payload->>'section_uuid' or coalesce(parent.payload->'sub_path','[]'::jsonb) ? v)) then raise exception 'cyclic or too deep native partition'; end if;
  if exists(select 1 from public.fr_task_pool where parent_id=parent.id) then
   select jsonb_agg(case when parent.task_type='store' then payload->>'section_uuid' else payload->'sub_path'->>-1 end order by coalesce((payload->>'child_index')::integer,case when parent.task_type='store' then (payload->>'key')::integer else 0 end)) into result_json from public.fr_task_pool where parent_id=parent.id;
   if result_json is distinct from sec then raise exception 'section roster changed'; end if;
  else
   insert into public.fr_task_pool(run_id,run_attempt,task_key,task_type,parent_id,payload,priority)
   select p_run_id,p_run_attempt,case when parent.task_type='store' then parent.task_key||':section:'||(i-1) else parent.task_key||'.'||(i-1) end,'section',parent.id,
     case when parent.task_type='store' then jsonb_build_object('sid',parent.task_key,'key',(i-1)::text,'section_uuid',v,'child_index',i-1)
     else jsonb_build_object('sid',parent.payload->>'sid','key',(parent.payload->>'key')||'.'||(i-1),'section_uuid',parent.payload->>'section_uuid','sub_path',coalesce(parent.payload->'sub_path','[]'::jsonb)||jsonb_build_array(v),'child_index',i-1) end,
     greatest(1,coalesce((p_args->'weights'->>v)::integer, parent.priority/jsonb_array_length(sec)))
   from jsonb_array_elements_text(sec) with ordinality as s(v,i);
  end if;
  return jsonb_build_object('sections',jsonb_array_length(sec));
 elsif p_op='finalize' then
  own=p_args->>'owner'; finished=p_args->'finished';
  if own is null or jsonb_typeof(finished) is distinct from 'array' or jsonb_array_length(finished)>1000 or coalesce((p_args->>'artifact_id')::bigint,0)<=0 then raise exception 'invalid artifact'; end if;
  update public.fr_task_pool t set status='completed',updated_at=now(),lease_expires_at=null,result=t.result||jsonb_build_object('artifact_id',(p_args->>'artifact_id')::bigint,'batch_name',p_args->>'batch_name')
   from jsonb_to_recordset(finished) as f(task_key text,token uuid)
   where t.run_id=p_run_id and t.run_attempt=p_run_attempt and t.task_key=f.task_key and t.lease_token=f.token and t.result->>'owner'=own and (t.status in ('running','local_done') or (t.status='completed' and t.result->>'artifact_id'=p_args->>'artifact_id' and t.result->>'batch_name'=p_args->>'batch_name'));
  get diagnostics n=row_count;
  if n<>jsonb_array_length(finished) then raise exception 'invalid durable artifact lease'; end if;
  return jsonb_build_object('completed',n);
 elsif p_op='reset' then
  update public.fr_task_pool set status='pending',retry_count=case when status='failed' then 0 else retry_count end,worker_id=null,lease_token=null,lease_expires_at=null,result=null,updated_at=now()
   where run_id=p_run_id and run_attempt=p_run_attempt and status in ('running','local_done','failed');
  get diagnostics n=row_count; return jsonb_build_object('reset',n);
 elsif p_op in ('cleanup','purge') then
  if p_op='cleanup' and exists(select 1 from public.fr_task_pool where run_id=p_run_id and run_attempt=p_run_attempt and status<>'completed') then raise exception 'incomplete pool'; end if;
  delete from public.fr_task_pool where run_id=p_run_id and run_attempt=p_run_attempt;
  get diagnostics n=row_count; return jsonb_build_object('deleted',n);
 else raise exception 'invalid operation';
 end if;
end; $function$;

CREATE OR REPLACE FUNCTION public.frt_pool_command(p_run_id text, p_run_attempt integer, p_op text, p_args jsonb)
 RETURNS jsonb
 LANGUAGE plpgsql
 SET search_path TO ''
AS $function$
declare n integer; slots integer; w integer; own text; request_id text; finished jsonb; claimed jsonb; parent public.frt_task_pool%rowtype; result_json jsonb; sec jsonb; 
begin
 if p_run_id is null or p_run_id !~ '^[0-9]+$' or p_run_attempt is null or p_run_attempt<1 or p_args is null then raise exception 'invalid run identity'; end if;
 if p_op='seed' then
  if jsonb_typeof(p_args->'rows') is distinct from 'array' or jsonb_array_length(p_args->'rows')>1000 then raise exception 'invalid seed batch'; end if;
  if exists(select 1 from public.frt_task_pool where run_id<>p_run_id or run_attempt<>p_run_attempt) then raise exception 'pool belongs to another run; clear before seeding'; end if;
  insert into public.frt_task_pool(run_id,run_attempt,task_key,task_type,payload,priority)
  select p_run_id,p_run_attempt,r.sid,'store',jsonb_build_object('sid',r.sid,'epoch',p_args->>'epoch','source_sha',p_args->>'source_sha'),greatest(1,r.weight)
  from jsonb_to_recordset(p_args->'rows') as r(sid text,weight integer)
  on conflict(run_id,run_attempt,task_key) do nothing;
  get diagnostics n=row_count;
  return jsonb_build_object('inserted',n);
 elsif p_op='read' then
  select coalesce(jsonb_agg(to_jsonb(t) order by t.id),'[]'::jsonb) into result_json from
   (select id,task_key,task_type,parent_id,payload,priority,status,worker_id,lease_token,lease_expires_at,retry_count,result
    from public.frt_task_pool where run_id=p_run_id and run_attempt=p_run_attempt and id>coalesce((p_args->>'after')::bigint,0) order by id limit 1000) t;
  return result_json;
 elsif p_op='exchange' then
  w=(p_args->>'worker')::integer; own=p_args->>'owner'; slots=(p_args->>'slots')::integer; request_id=p_args->>'request_id'; finished=p_args->'finished';
  if w is null or w not between 1 and 15 or own is null or own !~ '^[0-9]+-[a-f0-9]{32}$' or slots is null or slots not between 0 and 12 or request_id is null or request_id !~ '^[a-f0-9]{32}$' or jsonb_typeof(finished) is distinct from 'array' or jsonb_array_length(finished)>100 then raise exception 'invalid exchange'; end if;
  perform pg_advisory_xact_lock(hashtextextended('frt:'||p_run_id||':'||p_run_attempt||':'||own,0));
  update public.frt_task_pool t set status='local_done',updated_at=now(),lease_expires_at=null
  from jsonb_to_recordset(finished) as f(task_key text,token uuid)
  where t.run_id=p_run_id and t.run_attempt=p_run_attempt and t.task_key=f.task_key and t.lease_token=f.token and t.worker_id=w and t.result->>'owner'=own and t.status in ('running','local_done');
  get diagnostics n=row_count;
  if n<>jsonb_array_length(finished) then raise exception 'invalid completion lease'; end if;
  -- Renew only when necessary, no repeated heartbeat writes per task.
  update public.frt_task_pool set lease_expires_at=now()+interval '3 minutes',updated_at=now()
   where run_id=p_run_id and run_attempt=p_run_attempt and worker_id=w and status='running' and result->>'owner'=own and lease_expires_at<now()+interval '2 minutes';
  select coalesce(jsonb_agg(to_jsonb(t)),'[]'::jsonb) into claimed from
   (select task_key,task_type,payload,lease_token,worker_id,retry_count,result,lease_expires_at from public.frt_task_pool
    where run_id=p_run_id and run_attempt=p_run_attempt and worker_id=w and status='running' and result->>'owner'=own and result->>'request_id'=request_id) t;
  if jsonb_array_length(claimed)=0 and slots>0 then
   with picked as (select id from public.frt_task_pool where run_id=p_run_id and run_attempt=p_run_attempt and status in ('pending','retry')
        order by priority desc,id for update skip locked limit slots),
    changed as (update public.frt_task_pool t set status='running',worker_id=w,lease_token=gen_random_uuid(),lease_expires_at=now()+interval '3 minutes',updated_at=now(),result=jsonb_build_object('owner',own,'request_id',request_id),retry_count=t.retry_count+1 from picked where t.id=picked.id
      returning t.task_key,t.task_type,t.payload,t.lease_token,t.worker_id,t.retry_count,t.result,t.lease_expires_at)
   select coalesce(jsonb_agg(to_jsonb(changed)),'[]'::jsonb) into claimed from changed;
  end if;
  return jsonb_build_object('finished',n,'claimed',claimed,'drained',not exists(select 1 from public.frt_task_pool where run_id=p_run_id and run_attempt=p_run_attempt and (status in ('pending','retry') or (status='running' and lease_expires_at>now()))));
 elsif p_op='split' then
  select * into parent from public.frt_task_pool where run_id=p_run_id and run_attempt=p_run_attempt
    and task_key=case when p_args->>'key' is null then p_args->>'sid' else (p_args->>'sid')||':section:'||(p_args->>'key') end
    and task_type=case when p_args->>'key' is null then 'store' else 'section' end for update;
  if not found or parent.status<>'running' or parent.lease_token is distinct from (p_args->>'token')::uuid then raise exception 'invalid parent lease'; end if;
  sec=p_args->'sections';
  if jsonb_typeof(sec) is distinct from 'array' or jsonb_array_length(sec) not between 1 and 1000 or (select count(distinct v) from jsonb_array_elements_text(sec) as s(v))<>jsonb_array_length(sec) then raise exception 'invalid section roster'; end if;
  if exists(select 1 from jsonb_array_elements_text(sec) s(v) where length(v)>128 or length(v)=0) then raise exception 'invalid native identity'; end if;
  if p_args->>'key' is not null and (jsonb_array_length(coalesce(parent.payload->'sub_path','[]'::jsonb))>=7 or exists(select 1 from jsonb_array_elements_text(sec) s(v) where v=parent.payload->>'section_uuid' or coalesce(parent.payload->'sub_path','[]'::jsonb) ? v)) then raise exception 'cyclic or too deep native partition'; end if;
  if exists(select 1 from public.frt_task_pool where parent_id=parent.id) then
   select jsonb_agg(case when parent.task_type='store' then payload->>'section_uuid' else payload->'sub_path'->>-1 end order by coalesce((payload->>'child_index')::integer,case when parent.task_type='store' then (payload->>'key')::integer else 0 end)) into result_json from public.frt_task_pool where parent_id=parent.id;
   if result_json is distinct from sec then raise exception 'section roster changed'; end if;
  else
   insert into public.frt_task_pool(run_id,run_attempt,task_key,task_type,parent_id,payload,priority)
   select p_run_id,p_run_attempt,case when parent.task_type='store' then parent.task_key||':section:'||(i-1) else parent.task_key||'.'||(i-1) end,'section',parent.id,
     case when parent.task_type='store' then jsonb_build_object('sid',parent.task_key,'key',(i-1)::text,'section_uuid',v,'child_index',i-1)
     else jsonb_build_object('sid',parent.payload->>'sid','key',(parent.payload->>'key')||'.'||(i-1),'section_uuid',parent.payload->>'section_uuid','sub_path',coalesce(parent.payload->'sub_path','[]'::jsonb)||jsonb_build_array(v),'child_index',i-1) end,
     greatest(1,coalesce((p_args->'weights'->>v)::integer, parent.priority/jsonb_array_length(sec)))
   from jsonb_array_elements_text(sec) with ordinality as s(v,i);
  end if;
  return jsonb_build_object('sections',jsonb_array_length(sec));
 elsif p_op='finalize' then
  own=p_args->>'owner'; finished=p_args->'finished';
  if own is null or jsonb_typeof(finished) is distinct from 'array' or jsonb_array_length(finished)>1000 or coalesce((p_args->>'artifact_id')::bigint,0)<=0 then raise exception 'invalid artifact'; end if;
  update public.frt_task_pool t set status='completed',updated_at=now(),lease_expires_at=null,result=t.result||jsonb_build_object('artifact_id',(p_args->>'artifact_id')::bigint,'batch_name',p_args->>'batch_name')
   from jsonb_to_recordset(finished) as f(task_key text,token uuid)
   where t.run_id=p_run_id and t.run_attempt=p_run_attempt and t.task_key=f.task_key and t.lease_token=f.token and t.result->>'owner'=own and (t.status in ('running','local_done') or (t.status='completed' and t.result->>'artifact_id'=p_args->>'artifact_id' and t.result->>'batch_name'=p_args->>'batch_name'));
  get diagnostics n=row_count;
  if n<>jsonb_array_length(finished) then raise exception 'invalid durable artifact lease'; end if;
  return jsonb_build_object('completed',n);
 elsif p_op='reset' then
  update public.frt_task_pool set status='pending',retry_count=case when status='failed' then 0 else retry_count end,worker_id=null,lease_token=null,lease_expires_at=null,result=null,updated_at=now()
   where run_id=p_run_id and run_attempt=p_run_attempt and status in ('running','local_done','failed');
  get diagnostics n=row_count; return jsonb_build_object('reset',n);
 elsif p_op in ('cleanup','purge') then
  if p_op='cleanup' and exists(select 1 from public.frt_task_pool where run_id=p_run_id and run_attempt=p_run_attempt and status<>'completed') then raise exception 'incomplete pool'; end if;
  delete from public.frt_task_pool where run_id=p_run_id and run_attempt=p_run_attempt;
  get diagnostics n=row_count; return jsonb_build_object('deleted',n);
 else raise exception 'invalid operation';
 end if;
end; $function$;