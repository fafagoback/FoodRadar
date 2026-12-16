-- Rename only the project prefix; preserve table OIDs, rows, RLS, and grants.
SET LOCAL lock_timeout = '3s';
DO $rename$
DECLARE
  old_name text;
  new_name text;
  fn record;
  definition text;
  names text[] := ARRAY['fr_task_pool','fr_db_task_pool','frt_task_pool','frt_db_task_pool','frt_crawl_settings'];
BEGIN
  FOREACH old_name IN ARRAY names LOOP
    new_name := regexp_replace(old_name, '^frt?', upper(substring(old_name from '^frt?')));
    IF to_regclass(format('public.%I',old_name)) IS NULL THEN
      IF to_regclass(format('public.%I',new_name)) IS NULL THEN RAISE EXCEPTION 'Missing table %',old_name; END IF;
    ELSE
      IF to_regclass(format('public.%I',new_name)) IS NOT NULL THEN RAISE EXCEPTION 'Conflicting table %',new_name; END IF;
      EXECUTE format('ALTER TABLE public.%I RENAME TO %I',old_name,new_name);
    END IF;
  END LOOP;
  FOR fn IN SELECT p.oid, pg_get_functiondef(p.oid) AS definition
    FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
    WHERE n.nspname='public' AND p.prokind='f'
      AND p.prosrc ~ 'public\.(frt?_(db_task_pool|task_pool)|frt_crawl_settings)\y'
  LOOP
    definition := fn.definition;
    FOREACH old_name IN ARRAY names LOOP
      new_name := regexp_replace(old_name, '^frt?', upper(substring(old_name from '^frt?')));
      definition := regexp_replace(definition, 'public\.' || old_name || '\y', format('public.%I',new_name), 'g');
    END LOOP;
    EXECUTE definition;
  END LOOP;
  IF EXISTS(SELECT 1 FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
     WHERE n.nspname='public' AND p.prokind='f' AND p.prosrc ~ 'public\.(frt?_(db_task_pool|task_pool)|frt_crawl_settings)\y') THEN
    RAISE EXCEPTION 'Unmigrated function reference';
  END IF;
END
$rename$;
NOTIFY pgrst, 'reload schema';
