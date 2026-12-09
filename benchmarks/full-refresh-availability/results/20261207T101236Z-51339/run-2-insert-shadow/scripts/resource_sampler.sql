SET application_name = 'ffavail-resource-sampler';
SET max_parallel_workers_per_gather = 0;
SET auto_explain.log_min_duration = -1;
SELECT ffavail.sample_resources(:run_id);
