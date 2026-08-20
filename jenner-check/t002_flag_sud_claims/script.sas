/********************************************************************
 Adapted from "Flagging SUD claims in SAS.txt" (CARRIER + CARRIER_LINE
 sections) in JenniferDodge615/Jennifer-Dodge-Github.

 The original loops over several Medicare claims file types (carrier,
 carrier_line, dme, dme_line, hha, hospice, inpatient, outpatient,
 snf) held in a claims libname pointed at &myfiles_root, flags claims
 whose principal or secondary ICD diagnosis codes fall in a
 substance-use-disorder (SUD) code list, then unions the flagged claim
 IDs together. Neither the claims library nor &myfiles_root exist
 outside the author's environment, so this bundle substitutes a small
 inline CARRIER-shaped claims dataset and keeps the CARRIER +
 CARRIER_LINE diagnosis-flagging logic and the final union unmodified.
********************************************************************/

%let diag_codes = "F10", "F11", "F12", "F13", "F14", "F15",
"F16", "F18", "F19", "F55", "R78", "Z71";

/*CARRIER*/
data carrier_temp ;
set work.claims_base_carrier;
if substr(prncpal_dgns_cd,1,3) in (&diag_codes.) then sud=1;
array dx {12} icd_dgns_cd1 - icd_dgns_cd12;
do i=1 to 12;
if substr(dx{i},1,3) in (&diag_codes.) then sud=1;
end;
run;

data carrier_temp_id (keep=clm_id bene_id clm_from_dt clm_thru_dt);
set carrier_temp;
where sud= 1;
run;

/********************************************************************/
/*CARRIER_LINE*/

data carrier_line_temp ;
set work.claims_base_carrier_line;
if substr(line_icd_dgns_cd,1,3) in (&diag_codes.) then sud=1;
run;

data carrier_line_temp_id (keep=clm_id bene_id clm_thru_dt);
set carrier_line_temp;
where sud = 1;
run;

/*put this in the claims pull lib*/
proc sql;
create table sud_claims_r21 as
select distinct clm_id, bene_id, clm_thru_dt
from
	(select clm_id, bene_id, clm_thru_dt from carrier_temp_id
	union all
	select clm_id, bene_id, clm_thru_dt from carrier_line_temp_id);
	quit;

/* ORDER BY added for this bundle so the captured listing below is
   deterministic across runs; PROC SQL row order is otherwise
   unspecified without one. Not present in the original script. */
proc sql;
create table sud_claims_r21_sorted as
select * from sud_claims_r21 order by clm_id;
quit;

proc print data=sud_claims_r21_sorted noobs;
  format clm_thru_dt yymmdd10.;
run;
