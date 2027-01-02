SET application_name = 'ffavail-reader-gold';
SET auto_explain.log_min_duration = -1;
\set company random(1, 500)
\set month random(202001, 202012)
\set account random(0, 199999)
\set kind random(0, 7)
SELECT * FROM gold_4.umsatz_kunde_monat
 WHERE fa_nr_src = :company AND jahrmonat = :month AND kto_nr = :account AND satz_art = :kind;
SELECT sum(wert) FROM gold_4.umsatz_kunde_monat
 WHERE fa_nr_src = :company AND jahrmonat BETWEEN :month AND :month + 2;
