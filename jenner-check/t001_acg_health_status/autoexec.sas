options obs=100; /* cap input rows for the captured run */

/* Mock member-month sample standing in for jdodge.samp, shaped like the
   columns "03 ACG Health Status.sas" Part 1 reads: one row per member
   per year with a RUB risk category (0-5) and member-months (mm_ave). */
data work.samp_raw;
  length year 8 rub 8 mm_ave 8;
  input year rub mm_ave;
  datalines;
2013 1 12
2013 1 11
2013 2 12
2013 2 9
2013 3 12
2013 3 6
2013 4 12
2013 4 4
2013 5 12
2013 5 3
2019 1 12
2019 1 12
2019 1 10
2019 2 12
2019 2 8
2019 3 12
2019 3 7
2019 4 12
2019 4 5
2019 5 12
2019 5 2
2015 1 12
2015 2 12
;
run;
