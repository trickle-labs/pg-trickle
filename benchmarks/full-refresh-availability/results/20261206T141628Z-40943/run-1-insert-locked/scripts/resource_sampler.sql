SET application_name = 'ffavail-resource-sampler';
SET auto_explain.log_min_duration = -1;
SELECT ffavail.sample_resources(:run_id);
