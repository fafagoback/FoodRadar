-- Read-only roster proof for the existing FR/FRT task pool RPCs.
-- Keep the old paginated read for seed verification and final assembly.
DO $migration$
DECLARE
  fn text;
  tab text;
  def text;
  marker constant text := 'elsif p_op=''read'' then';
  branch text;
BEGIN
  FOREACH fn IN ARRAY ARRAY['fr_pool_command','frt_pool_command'] LOOP
    tab := CASE fn WHEN 'fr_pool_command' THEN 'FR_task_pool' ELSE 'FRT_task_pool' END;
    SELECT pg_get_functiondef(to_regprocedure('public.' || fn || '(text,integer,text,jsonb)')) INTO def;
    IF def IS NULL OR strpos(def,marker)=0 THEN
      RAISE EXCEPTION 'Missing expected read branch: %',fn;
    END IF;
    IF strpos(def,'''roster_summary_v1''')>0 THEN CONTINUE; END IF;
    branch := format($branch$elsif p_op='read' then
  if p_args->>'mode'='roster_summary_v1' then
   select jsonb_build_object(
     'count',count(*),
     'digest',encode(sha256(convert_to(coalesce(string_agg(task_key,E'\n' order by task_key collate "C"),''),'UTF8')),'hex'),
     'identity_ok',coalesce(bool_and(coalesce(payload->>'epoch'=p_args->>'epoch' and payload->>'source_sha'=p_args->>'source_sha',false)),false)
   ) into result_json
   from public.%I where run_id=p_run_id and run_attempt=p_run_attempt and task_type='store';
   return result_json;
  end if;$branch$,tab);
    EXECUTE replace(def,marker,branch);
  END LOOP;
END
$migration$;
