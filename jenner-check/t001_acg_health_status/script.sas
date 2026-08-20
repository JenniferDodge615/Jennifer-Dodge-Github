/********************************************************************
 Adapted from "03 ACG Health Status.sas" (Part 1: % ACG measures Total
 VHCURES) in JenniferDodge615/Jennifer-Dodge-Github.

 The original reads a claims-derived analytic file (jdodge.samp) with
 member-month data joined to an ACG risk categorization (RUB) and a
 PROC FORMAT catalog (rub./bp./subpop.) maintained outside this repo.
 Neither the source library nor the format catalog is included in the
 repo, so this bundle substitutes:
   - a small inline `samp` dataset shaped like the columns Part 1
     actually reads (year, rub_num, mm_ave)
   - a PROC FORMAT block for `rub.` inferred from the RUB category
     labels ACG (Adjusted Clinical Groups) resource utility bands
     conventionally use (0-5, healthy to very high risk)
 The PROC SUMMARY / PROC SQL rate-construction logic below is
 unmodified from the original Part 1.
********************************************************************/

proc format;
  value rub
    0 = 'Non-User'
    1 = 'Healthy User'
    2 = 'Low Risk'
    3 = 'Moderate Risk'
    4 = 'High Risk'
    5 = 'Very High Risk';
run;

%let group_num=1;
%let group='STATEWIDE';
%let hsa_num=1;
%let hsa='ALL';

data samp (keep=year rub_num mm_ave);
  set work.samp_raw;
  where year in (2013,2019);
  rub_num=rub*1;
run;

/********************************************
Part 1: % ACG measures Total VHCURES
*********************************************/

/*create denominator total VHCURES and all subpops*/
proc summary data=samp NWAY MISSING sum;
class year;
var mm_ave;
output out=base (drop=_TYPE_ _FREQ_) sum=N;
run;

%macro acg1(rub=,measure_num=);

/*numerators by rub*/
proc summary data=samp NWAY MISSING sum;
class year rub_num;
var mm_ave;
where rub_num=&rub.;
output out=num_&rub. (drop=_TYPE_ _FREQ_) sum=N;
run;

/*create rate*/
 proc sql;
 create table rub_&rub. as
 select &measure_num. as measure_num, put(&rub.,rub.) as measure_name, a.year,a.N,a.N/b.N as rate
 from num_&rub. a
 left join base b on a.year=b.year;
 quit;

%mend;

%acg1(rub=1,measure_num=5);
%acg1(rub=2,measure_num=6);
%acg1(rub=3,measure_num=7);
%acg1(rub=4,measure_num=8);
%acg1(rub=5,measure_num=9);

data part1;
length measure_name bp_group_name subpopulation $100;
set rub_1 rub_2 rub_3 rub_4 rub_5;
LCL=.;
UCL=.;
group=&group.;
group_num=&group_num.;
hsa_num=&hsa_num.;
hsa=&hsa.;
bp_group=4;
bp_group_name='Total VHCURES (Excluding Self-Insured)';
subpopulation_num=1;
subpopulation='ALL';
run;

proc print data=part1 noobs;
  var year measure_num measure_name N rate;
run;
