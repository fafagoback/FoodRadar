CREATE OR REPLACE FUNCTION public.foodradar_live_pool_control(p_project text, p_phase text, p_run_id text, p_run_attempt integer, p_action text, p_args jsonb)
 RETURNS jsonb
 LANGUAGE plpgsql
 SET search_path TO 'public', 'pg_temp'
AS $function$
DECLARE tab text; keycol text; w integer; own text; sid text; tok uuid; n integer; result_json jsonb; stale_sql text;
BEGIN
 IF p_project NOT IN ('fr','frt') OR p_phase NOT IN ('crawl','db') OR p_run_id !~ '^[0-9]+$'
    OR p_run_attempt IS NULL OR p_run_attempt<1 OR p_action NOT IN ('status','pulse','retry') THEN
   RAISE EXCEPTION 'invalid live-pool identity/action';
 END IF;
 tab=CASE WHEN p_phase='crawl' AND p_project='fr' THEN 'public."FR_task_pool"'
          WHEN p_phase='crawl' THEN 'public."FRT_task_pool"'
          WHEN p_project='fr' THEN 'public."FR_db_task_pool"' ELSE 'public."FRT_db_task_pool"' END;
 keycol=CASE p_phase WHEN 'crawl' THEN 'task_key' ELSE 'store_uuid' END;
 w=nullif(p_args->>'worker','')::integer;
 own=p_args->>'owner';
 IF p_action IN ('pulse','retry') THEN
   IF w IS NULL OR w NOT BETWEEN 1 AND 15 OR (p_phase='crawl' AND (own IS NULL OR own !~ '^[0-9]+-[a-f0-9]{32}$')) THEN
      RAISE EXCEPTION 'invalid live worker';
   END IF;
 END IF;
 IF p_action='retry' THEN
   sid=p_args->>'store_uuid';tok=(p_args->>'token')::uuid;
   IF sid IS NULL OR tok IS NULL THEN RAISE EXCEPTION 'missing lease identity'; END IF;
   stale_sql=CASE WHEN p_phase='db' THEN ',claim_request_id=null' ELSE '' END;
   EXECUTE format('UPDATE %s SET status=CASE WHEN retry_count>=5 THEN ''failed'' ELSE ''pending'' END,worker_id=null,lease_token=null,lease_expires_at=null,result=jsonb_build_object(''reason'',$6),updated_at=now()%s WHERE run_id=$1 AND run_attempt=$2 AND %I=$3 AND worker_id=$4 AND lease_token=$5 AND status in (''running'',''local_done'') AND ($7 IS NULL OR result->>''owner''=$7)',tab,stale_sql,keycol)
      USING p_run_id,p_run_attempt,sid,w,tok,left(coalesce(p_args->>'reason','retry'),512),CASE WHEN p_phase='crawl' THEN own ELSE NULL END;
   GET DIAGNOSTICS n=ROW_COUNT;
   RETURN jsonb_build_object('released',n);
 ELSIF p_action='pulse' THEN
   IF p_phase='db' THEN
     -- Renew only this worker's expiring leases, skipping rows already being finalized.
     EXECUTE format($q$WITH renewal AS (
         SELECT id FROM %s WHERE run_id=$1 AND run_attempt=$2 AND worker_id=$3
           AND status IN ('running','local_done') AND lease_expires_at>now()
           AND lease_expires_at<now()+interval '5 minutes'
         ORDER BY lease_expires_at FOR UPDATE SKIP LOCKED
       )
       UPDATE %s t SET lease_expires_at=now()+interval '10 minutes',updated_at=now()
       FROM renewal r WHERE t.id=r.id$q$,tab,tab)
       USING p_run_id,p_run_attempt,w;
     -- Only one concurrent sweep per run. Use the lease index instead of
     -- sorting/scanning the entire task roster by primary key on every pulse.
     IF pg_try_advisory_xact_lock(hashtextextended('foodradar-db-expired:'||p_project||':'||p_run_id||':'||p_run_attempt,0)) THEN
       EXECUTE format($q$WITH expired AS (
           SELECT id FROM %s WHERE run_id=$1 AND run_attempt=$2
             AND status IN ('running','local_done') AND lease_expires_at<=now()
           ORDER BY lease_expires_at LIMIT 500 FOR UPDATE SKIP LOCKED
         )
         UPDATE %s t SET status=CASE WHEN retry_count>=5 THEN 'failed' ELSE 'pending' END,
           worker_id=null,lease_token=null,lease_expires_at=null,claim_request_id=null,
           result=jsonb_build_object('reason','expired worker lease'),updated_at=now()
         FROM expired e WHERE t.id=e.id$q$,tab,tab)
         USING p_run_id,p_run_attempt;
       -- Legacy null leases remain recoverable, independently of the indexed time range.
       EXECUTE format($q$WITH expired AS (
           SELECT id FROM %s WHERE run_id=$1 AND run_attempt=$2
             AND status IN ('running','local_done') AND lease_expires_at IS NULL
             AND updated_at<now()-interval '10 minutes'
           LIMIT 500 FOR UPDATE SKIP LOCKED
         )
         UPDATE %s t SET status=CASE WHEN retry_count>=5 THEN 'failed' ELSE 'pending' END,
           worker_id=null,lease_token=null,lease_expires_at=null,claim_request_id=null,
           result=jsonb_build_object('reason','expired worker lease'),updated_at=now()
         FROM expired e WHERE t.id=e.id$q$,tab,tab)
         USING p_run_id,p_run_attempt;
     END IF;
   ELSE
     -- Renew this worker's unexpired leases, including those waiting for Artifact upload.
     EXECUTE format('UPDATE %s SET lease_expires_at=now()+interval ''10 minutes'',updated_at=now() WHERE run_id=$1 AND run_attempt=$2 AND worker_id=$3 AND status in (''running'',''local_done'') AND lease_expires_at>now() AND lease_expires_at<now()+interval ''5 minutes'' AND ($4 IS NULL OR result->>''owner''=$4)',tab)
        USING p_run_id,p_run_attempt,w,CASE WHEN p_phase='crawl' THEN own ELSE NULL END;
     stale_sql=CASE WHEN p_phase='db' THEN ',claim_request_id=null' ELSE '' END;
     EXECUTE format($q$WITH expired AS (SELECT id FROM %s WHERE run_id=$1 AND run_attempt=$2 AND status in ('running','local_done') AND (lease_expires_at<=now() OR (lease_expires_at IS NULL AND updated_at<now()-interval '10 minutes')) ORDER BY id LIMIT 500 FOR UPDATE SKIP LOCKED)
        UPDATE %s t SET status=CASE WHEN retry_count>=5 THEN 'failed' ELSE 'pending' END,worker_id=null,lease_token=null,lease_expires_at=null,result=jsonb_build_object('reason','expired worker lease'),updated_at=now()%s FROM expired e WHERE t.id=e.id$q$,tab,tab,stale_sql)
        USING p_run_id,p_run_attempt;
   END IF;
 END IF;
 EXECUTE format('SELECT coalesce(jsonb_object_agg(status,n),''{}''::jsonb) FROM (SELECT status,count(*) n FROM %s WHERE run_id=$1 AND run_attempt=$2 GROUP BY status) x',tab)
 INTO result_json USING p_run_id,p_run_attempt;
 RETURN result_json;
END $function$;
