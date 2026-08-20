options obs=100; /* cap input rows for the captured run */

/* Mock CARRIER claims file standing in for claims._base_&data_version._carrier,
   shaped like the columns the original script reads: a principal diagnosis
   code plus 12 secondary diagnosis code slots (icd_dgns_cd1-12). Two of the
   five claims below carry an SUD-related ICD-10 code (F11 opioid dependence,
   F15 stimulant dependence) either as principal or secondary diagnosis. */
data work.claims_base_carrier;
  length clm_id $10 bene_id $10 clm_from_dt clm_thru_dt 8 prncpal_dgns_cd $7;
  array icd_dgns_cd{12} $7 icd_dgns_cd1-icd_dgns_cd12;
  format clm_from_dt clm_thru_dt yymmdd10.;
  input clm_id $ bene_id $ clm_from_dt : yymmdd10. clm_thru_dt : yymmdd10. prncpal_dgns_cd $ icd_dgns_cd1 $;
  datalines;
CLM0001 BENE001 2023-01-05 2023-01-05 E119 .
CLM0002 BENE002 2023-02-10 2023-02-10 F1120 .
CLM0003 BENE003 2023-03-14 2023-03-14 I10 F1520
CLM0004 BENE004 2023-04-02 2023-04-02 J45909 .
CLM0005 BENE005 2023-05-19 2023-05-19 M545 .
;
run;

/* Mock CARRIER_LINE claims file standing in for
   claims._base_&data_version._carrier_line, keyed by line-level diagnosis. */
data work.claims_base_carrier_line;
  length clm_id $10 bene_id $10 clm_thru_dt 8 line_icd_dgns_cd $7;
  format clm_thru_dt yymmdd10.;
  input clm_id $ bene_id $ clm_thru_dt : yymmdd10. line_icd_dgns_cd $;
  datalines;
CLM0006 BENE006 2023-06-01 F1220
CLM0007 BENE007 2023-06-08 K219
CLM0008 BENE008 2023-06-15 F1920
;
run;
