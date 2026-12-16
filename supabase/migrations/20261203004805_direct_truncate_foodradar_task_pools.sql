CREATE OR REPLACE FUNCTION public.foodradar_clear_both_pools(p_project text,p_run_id text,p_run_attempt integer)
RETURNS jsonb LANGUAGE plpgsql SET search_path TO public,pg_temp AS $fn$
BEGIN
  IF p_run_id IS NULL OR p_run_id !~ '^[0-9]+$' OR p_run_attempt IS DISTINCT FROM 1 THEN
    RAISE EXCEPTION 'fresh first-attempt reset required';
  END IF;
  IF p_project = 'fr' THEN
    TRUNCATE TABLE public.fr_task_pool, public.fr_db_task_pool;
  ELSIF p_project = 'frt' THEN
    TRUNCATE TABLE public.frt_task_pool, public.frt_db_task_pool;
  ELSE
    RAISE EXCEPTION 'invalid project';
  END IF;
  RETURN jsonb_build_object('cleared',true,'run_id',p_run_id,'run_attempt',p_run_attempt);
END $fn$;
REVOKE ALL ON FUNCTION public.foodradar_clear_both_pools(text,text,integer) FROM PUBLIC,anon,authenticated;
GRANT EXECUTE ON FUNCTION public.foodradar_clear_both_pools(text,text,integer) TO service_role;
