SELECT job_id, status, needs_fence,
       CASE WHEN needs_fence THEN outcome_detail END,
       CASE WHEN needs_fence THEN member_pgt_ids END,
       CASE WHEN needs_fence THEN member_recovery_generations END
FROM (
    SELECT job_id, status, outcome_detail, member_pgt_ids, member_recovery_generations,
           status = 'PERMANENT_FAILED' AND NOT member_failure_recorded AS needs_fence
    FROM pgtrickle.pgt_scheduler_jobs
    WHERE job_id = ANY($1::bigint[])
) AS polled
