options obs=100; /* cap input rows for the captured run */

/* Mock patient-measure population standing in for the `population`
   fact table the original SQL reads: one row per patient per
   PDC measure per performance period, with the computed PDC rate. */
data work.population;
  length patient_id $10 attributed_npi $10 measure_id $20 performance_period $3;
  length period_end 8 pdc_rate 8;
  format period_end yymmdd10.;
  input patient_id $ attributed_npi $ measure_id & $20. performance_period $ period_end : yymmdd10. pdc_rate;
  datalines;
PT0001 NPI001 Cholesterol PDC YTD 2024-06-30 0.92
PT0002 NPI001 Cholesterol PDC YTD 2024-06-30 0.65
PT0003 NPI002 RASA PDC        YTD 2024-06-30 0.81
PT0004 NPI002 Diabetes PDC    YTD 2024-06-30 0.75
PT0005 NPI001 Diabetes PDC    YTD 2024-06-30 0.88
PT0006 NPI003 RASA PDC        YTD 2024-09-30 0.90
PT0007 NPI003 Cholesterol PDC YTD 2024-09-30 0.55
PT0008 NPI002 Diabetes PDC    YTD 2024-09-30 0.83
;
run;

/* Mock NPI attribution table standing in for `store`. */
data work.store;
  length npic_nbr $10;
  input npic_nbr $;
  datalines;
NPI001
NPI002
NPI003
;
run;
