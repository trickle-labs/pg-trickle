SET application_name = 'ffavail-reader-silver';
SET auto_explain.log_min_duration = -1;
\set rowkey random(1, :rows)
\set company random(1, 500)
\set day random(20200101, 20200400)
SELECT satz_id, stat_menge FROM silver_3.umsatzstatistik WHERE satz_id = :rowkey;
SELECT sum(ges_wert) FROM silver_3.umsatzstatistik
 WHERE fa_nr_src = :company AND erst_ae_dat BETWEEN :day AND :day + 31;
