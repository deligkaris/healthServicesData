'''What the home health files hold for a claim's day span: HHSTRTDT, which base.add_admission_date_info makes the
ADMSN_DT that add_losDays starts the span from, against the dates of the revenue lines (REV_DT), the LDS files having
no claim from date; and, to choose the dates of a home health period, the through date against the last visit by
discharge status, the claim that follows, the gaps between visits, and the days each definition of a period gives.
Report-only: every measure goes into the metrics table, by THRU_DT_YEAR unless said otherwise. The periods
days at home counts, stays.get_hhaPeriods, are reported beside the definitions they were chosen from.'''
import shutil
from functools import reduce

import pytest
import pyspark.sql.functions as F
from pyspark.sql.window import Window

import cms.stays as staysF
import utilities as utilitiesF
from tests.data.checks import add_band_shares

claimKeys = ["DSYSRTKY", "CLAIMNO", "THRU_DT"]

#revenue centers: 0023 the HIPPS code line, 042x-044x the therapy visits, 055x-057x nursing, social work and aide
#functions, not columns: a column needs a running spark, which collecting the tests has not started
def hipps_line():
    return F.col("REV_CNTR") == 23

def visit_line():
    return F.col("REV_CNTR").between(420, 449) | F.col("REV_CNTR").between(550, 579)

def by_status(bands):
    '''bands, {label: condition}, split by the claim's STUS_CD: status 30, still a patient (its period ends and the
    next one follows), and discharged, any other code (20, died, included).'''
    still = F.coalesce(F.col("STUS_CD") == 30, F.lit(False))
    return {**{f"status 30 {label}": still & c for label, c in bands.items()},
            **{f"discharged {label}": ~still & c for label, c in bands.items()}}

def as_date(col):
    '''The yyyymmdd int as a date, null when it is no date; make_date rather than to_date, which raises on some
    strings under the default timeParserPolicy. A date outside the 2010-2028 day frame is kept.'''
    text = F.col(col).cast("string")
    return F.when(text.rlike(r"^\d{8}$"),
                  F.make_date(text.substr(1, 4).cast("int"), text.substr(5, 2).cast("int"),
                              text.substr(7, 2).cast("int")))

def get_hha_claims(hhaBase, hhaRevenue):
    '''One row per home health claim: its dates and VISITCNT, and the first and last visit dates, the number of days
    with a visit and the HIPPS line's date from its revenue lines (null for a claim with none).'''
    revDate = as_date("REV_DT")
    lines = (hhaRevenue.groupBy(*claimKeys)
                       .agg(F.min(F.when(visit_line(), revDate)).alias("firstVisit"),
                            F.max(F.when(visit_line(), revDate)).alias("lastVisit"),
                            F.countDistinct(F.when(visit_line(), revDate)).alias("visitDays"),
                            F.min(F.when(hipps_line(), revDate)).alias("hippsDate")))
    return (hhaBase.select(*claimKeys, "THRU_DT_YEAR", "THRU_DT_DAY", "ADMSN_DT_DAY", "HHSTRTDT", "VISITCNT", "STUS_CD")
                   .withColumn("thruDate", as_date("THRU_DT"))
                   .withColumn("startDate", as_date("HHSTRTDT"))
                   .join(lines, on=claimKeys, how="left_outer"))

def get_hha_visits(hhaRevenue):
    '''The distinct visit days of each claim: DSYSRTKY, visit (the date), the claim (CLAIMNO, THRU_DT, THRU_DT_YEAR).'''
    return (hhaRevenue.filter(visit_line())
                      .select("DSYSRTKY", "CLAIMNO", "THRU_DT", "THRU_DT_YEAR", as_date("REV_DT").alias("visit"))
                      .dropna(subset=["visit"])
                      .distinct())

def get_facility_admissions(cmsRaw):
    '''The distinct (DSYSRTKY, admission, setting) of the ip, snf and hospice claims: admission their ADMSN_DT as a
    date (hospice's is HSPCSTRT, the election, see base.add_admission_date_info), setting ip, snf or hospice.'''
    parts = {"ipBase": "ip", "snfBase": "snf", "hospBase": "hospice"}
    return (reduce(lambda x, y: x.unionByName(y),
                   [cmsRaw[part].select("DSYSRTKY", as_date("ADMSN_DT").alias("admission"), F.lit(setting).alias("setting"))
                    for part, setting in parts.items()])
            .dropna(subset=["admission"])
            .distinct())

def get_tmp_path(request, name):
    tmpPath = request.config.getoption("--tmp-path")
    if tmpPath is None:
        pytest.fail("--tmp-path is needed, a directory every spark node can write")
    return f"{tmpPath}/{name}"

@pytest.fixture(scope="module")
def hhaClaims(cmsRaw, request):
    '''get_hha_claims, computed once for the tests of this file: written and read back under --tmp-path, removed at
    the end.'''
    path = get_tmp_path(request, "hhaClaims")
    yield utilitiesF.write_and_read_parquet(get_hha_claims(cmsRaw["hhaBase"], cmsRaw["hhaRevenue"]), path)
    shutil.rmtree(path, ignore_errors=True)

@pytest.fixture(scope="module")
def facilityAdmissions(cmsRaw, request):
    '''get_facility_admissions, computed once as hhaClaims is.'''
    path = get_tmp_path(request, "facilityAdmissions")
    yield utilitiesF.write_and_read_parquet(get_facility_admissions(cmsRaw), path)
    shutil.rmtree(path, ignore_errors=True)

@pytest.fixture(scope="module")
def hhaVisits(cmsRaw, request):
    '''get_hha_visits, computed once as hhaClaims is.'''
    path = get_tmp_path(request, "hhaVisits")
    yield utilitiesF.write_and_read_parquet(get_hha_visits(cmsRaw["hhaRevenue"]), path)
    shutil.rmtree(path, ignore_errors=True)

def test_revenue_dates_filled(cmsRaw, hhaClaims, metricsTable):
    #whether REV_DT can give a claim its days: the lines and the share with a date, by line type, and the claims with
    #a dated visit line
    lineType = F.when(hipps_line(), "HIPPS 0023").when(visit_line(), "visit 042x-044x 055x-057x").otherwise("other")
    rows = (cmsRaw["hhaRevenue"].groupBy("THRU_DT_YEAR", lineType.alias("lineType"))
                                .agg(F.count("*").alias("lines"),
                                     F.avg(as_date("REV_DT").isNotNull().cast("int")).alias("filled"))
                                .collect())
    for r in sorted(rows, key=lambda r: (str(r["THRU_DT_YEAR"]), r["lineType"])):
        metricsTable.add("hha lines", r["lineType"], r["THRU_DT_YEAR"], r["lines"])
        metricsTable.add("hha REV_DT filled", r["lineType"], r["THRU_DT_YEAR"], r["filled"])
    add_band_shares(metricsTable, "hha claims dated visit", hhaClaims,
                    {"with a dated visit line": F.col("firstVisit").isNotNull(),
                     "without": F.col("firstVisit").isNull()})

def test_period_from_first_visit(hhaClaims, metricsTable):
    #whether first visit to through is the claim's period: in 2018-2019 a period is at most 60 days, a through date
    #at most 59 days after the first visit; and whether the HIPPS line's date marks where the period starts
    days = F.datediff("thruDate", "firstVisit")
    add_band_shares(metricsTable, "hha thru - 1st visit", hhaClaims,
                    {"no dated visit": F.col("firstVisit").isNull(),
                     "first visit after through": days < 0,
                     "0-29 days": days.between(0, 29),
                     "30-59 days": days.between(30, 59),
                     "60 days or more": days >= 60})
    add_band_shares(metricsTable, "hha last visit", hhaClaims,
                    {"no dated visit": F.col("lastVisit").isNull(),
                     "after through": F.col("lastVisit") > F.col("thruDate"),
                     "on or before through": F.col("lastVisit") <= F.col("thruDate")})
    hippsDays = F.datediff("firstVisit", "hippsDate")
    add_band_shares(metricsTable, "hha 1st visit - HIPPS", hhaClaims,
                    {"no HIPPS or no visit date": F.col("hippsDate").isNull() | F.col("firstVisit").isNull(),
                     "HIPPS date after first visit": hippsDays < 0,
                     "same day": hippsDays == 0,
                     "HIPPS date before first visit": hippsDays > 0})
    add_band_shares(metricsTable, "hha no visits", hhaClaims,
                    {"VISITCNT 0 or null": F.coalesce(F.col("VISITCNT"), F.lit(0)) == 0,
                     "VISITCNT over 0": F.col("VISITCNT") > 0})

def test_start_date_against_first_visit(hhaClaims, metricsTable):
    #HHSTRTDT is the date the plan of care was established or last reviewed: the period start, a date before it (an
    #old plan, possibly years back) or after it (a review during the period)
    days = F.datediff("firstVisit", "startDate")
    add_band_shares(metricsTable, "hha 1st visit - start", hhaClaims,
                    {"HHSTRTDT null or no date": F.col("startDate").isNull(),
                     "no dated visit": F.col("startDate").isNotNull() & F.col("firstVisit").isNull(),
                     "HHSTRTDT after first visit": days < 0,
                     "same day": days == 0,
                     "HHSTRTDT 1-59 days before": days.between(1, 59),
                     "HHSTRTDT 60-365 days before": days.between(60, 365),
                     "HHSTRTDT over 365 days before": days > 365})

def test_start_date_repeats(hhaClaims, metricsTable):
    #a HHSTRTDT that stays the same over a beneficiary's run of claims is the date the plan was established, one that
    #moves every claim the date it was last reviewed; and whether the periods follow one another without a gap
    previous = Window.partitionBy("DSYSRTKY").orderBy("thruDate", "CLAIMNO")
    df = (hhaClaims.withColumn("previousStart", F.lag("startDate").over(previous))
                   .withColumn("previousThru", F.lag("thruDate").over(previous)))
    first = F.col("previousThru").isNull()
    eitherNull = F.col("startDate").isNull() | F.col("previousStart").isNull()
    add_band_shares(metricsTable, "hha start vs previous", df,
                    {"first claim of the beneficiary": first,
                     "HHSTRTDT null in either": ~first & eitherNull,
                     "same HHSTRTDT": F.col("startDate") == F.col("previousStart"),
                     "different HHSTRTDT": F.col("startDate") != F.col("previousStart")})
    gap = F.datediff("firstVisit", "previousThru")
    add_band_shares(metricsTable, "hha gap from previous", df,
                    {"first claim of the beneficiary": first,
                     "no dated visit": ~first & F.col("firstVisit").isNull(),
                     "on or before previous through": gap <= 0,
                     "the day after": gap == 1,
                     "2-30 days after": gap.between(2, 30),
                     "over 30 days after": gap > 30})

def test_array_sizes(hhaClaims, metricsTable):
    #the days add_losDays would put in the claims' arrays: HHSTRTDT to through as it builds them now (a start outside
    #the day frame has no day number and gives the through day alone), first visit to through, first to last visit,
    #or the visit days
    asBuilt = (F.when(F.col("ADMSN_DT_DAY").isNull(), F.lit(1))
                .otherwise(F.abs(F.col("THRU_DT_DAY") - F.col("ADMSN_DT_DAY")) + 1))
    fromFirstVisit = F.when(F.datediff("thruDate", "firstVisit") >= 0, F.datediff("thruDate", "firstVisit") + 1)
    firstToLast = F.when(F.datediff("lastVisit", "firstVisit") >= 0, F.datediff("lastVisit", "firstVisit") + 1)
    options = {"HHSTRTDT to through": asBuilt, "first visit to through": fromFirstVisit,
               "first to last visit": firstToLast, "visit days": F.coalesce(F.col("visitDays"), F.lit(0))}
    rows = (hhaClaims.groupBy("THRU_DT_YEAR")
                     .agg(*[agg(c).alias(f"{name}{i}") for i, c in enumerate(options.values())
                            for (name, agg) in [("total", F.sum), ("mean", F.avg), ("longest", F.max)]])
                     .collect())
    for r in sorted(rows, key=lambda r: str(r["THRU_DT_YEAR"])):
        for i, option in enumerate(options):
            for name in ["total", "mean", "longest"]:
                metricsTable.add("hha array days", f"{option} {name}", r["THRU_DT_YEAR"], r[f"{name}{i}"])
    span = F.datediff("thruDate", "startDate")
    add_band_shares(metricsTable, "hha HHSTRTDT span", hhaClaims,
                    {"HHSTRTDT null or no date": F.col("startDate").isNull(),
                     "after through": span < 0,
                     "up to 365 days": span.between(0, 365),
                     "over 365 days": span > 365})

def test_through_after_last_visit(hhaClaims, metricsTable):
    #a discharge's through date should be its last visit, a continuing claim's (status 30) the end of its period: where
    #through is after the last visit, first visit to through and first to last visit differ
    days = F.datediff("thruDate", "lastVisit")
    add_band_shares(metricsTable, "hha thru - last visit", hhaClaims, by_status(
        {"no dated visit": F.col("lastVisit").isNull(),
         "last visit after through": days < 0,
         "same day": days == 0,
         "1-7 days": days.between(1, 7),
         "8-30 days": days.between(8, 30),
         "over 30 days": days > 30}))

def test_next_claim(hhaClaims, lastObservableDay, metricsTable):
    #whether a continuing claim (status 30) is followed by the next period without a gap, and a discharge by none; the
    #next claim of one near the end of the data may be in a year not loaded
    nextClaim = Window.partitionBy("DSYSRTKY").orderBy("thruDate", "CLAIMNO")
    df = (hhaClaims.withColumn("hasNext", F.lead("CLAIMNO").over(nextClaim).isNotNull())
                   .withColumn("nextFirstVisit", F.lead("firstVisit").over(nextClaim)))
    gap = F.datediff("nextFirstVisit", "thruDate")
    nearEnd = F.col("THRU_DT_DAY") > lastObservableDay - 60
    add_band_shares(metricsTable, "hha next claim", df, by_status(
        {"none, last 60 days of data": ~F.col("hasNext") & nearEnd,
         "none": ~F.col("hasNext") & ~nearEnd,
         "next without a dated visit": F.col("hasNext") & F.col("nextFirstVisit").isNull(),
         "on or before through": gap <= 0,
         "the day after": gap == 1,
         "2-7 days after": gap.between(2, 7),
         "8-30 days after": gap.between(8, 30),
         "over 30 days after": gap > 30}))

def test_gaps_between_visits(hhaVisits, metricsTable):
    #the days from each visit to the beneficiary's previous one, in the same claim or across claims: a break in them
    #would pick the gap that ends a period of care, and the gaps across claims show whether care runs on from one
    #period to the next. By the year of the visit's claim
    previous = Window.partitionBy("DSYSRTKY").orderBy("visit", "THRU_DT", "CLAIMNO")
    df = (hhaVisits.withColumn("previousVisit", F.lag("visit").over(previous))
                   .withColumn("sameClaim", (F.lag("CLAIMNO").over(previous) == F.col("CLAIMNO")) &
                                            (F.lag("THRU_DT").over(previous) == F.col("THRU_DT"))))
    gap = F.datediff("visit", "previousVisit")
    bands = {"0 days": gap == 0, "1 day": gap == 1, "2-3 days": gap.between(2, 3), "4-7 days": gap.between(4, 7),
             "8-14 days": gap.between(8, 14), "15-30 days": gap.between(15, 30), "31-60 days": gap.between(31, 60),
             "over 60 days": gap > 60}
    add_band_shares(metricsTable, "hha visit gaps", df,
                    {"first visit of the beneficiary": F.col("previousVisit").isNull(),
                     **{f"same claim {label}": F.col("sameClaim") & c for label, c in bands.items()},
                     **{f"across claims {label}": ~F.col("sameClaim") & c for label, c in bands.items()}})

#the definitions of a home health period test_days_by_definition compares: visits at most this many days apart are one
#period (0, every visit day its own); the claims' intervals, from the first visit to through or to the last visit;
#and the calendar weeks with a visit, consecutive weeks one period, counted whole
maxVisitGaps = {0: "visit days", 7: "visits <=7 days apart", 14: "visits <=14 days apart", 30: "visits <=30 days apart"}
claimEnds = {"thruDate": "claims 1st visit-thru", "lastVisit": "claims 1st-last visit"}

def get_claim_days(hhaClaims, end):
    '''Per claim with a dated visit, its interval from the first visit to end merged with the beneficiary's earlier
    ones: DSYSRTKY, year (the first visit's), days (those it adds to the earlier intervals) and new (1 if it starts a
    period, beginning more than a day after every earlier interval ended).'''
    order = Window.partitionBy("DSYSRTKY").orderBy("firstVisit", end, "CLAIMNO")
    reached = F.max(end).over(order.rowsBetween(Window.unboundedPreceding, -1))
    #greatest skips a null, the reached end of a beneficiary's first interval
    newDays = F.datediff(end, F.greatest("firstVisit", F.date_add("reached", 1))) + 1
    return (hhaClaims.filter(F.col(end) >= F.col("firstVisit"))
                     .withColumn("reached", reached)
                     .select("DSYSRTKY", F.year("firstVisit").alias("year"), F.greatest(newDays, F.lit(0)).alias("days"),
                             F.coalesce(F.datediff("firstVisit", "reached") > 1, F.lit(True)).cast("int").alias("new")))

def get_visit_days(hhaVisits):
    '''Per visit day of a beneficiary, for each maxVisitGaps g: days{g}, the days it adds (the gap from the previous
    visit when at most g, else 1, a new period) and new{g}; with DSYSRTKY and year (the visit's).'''
    gap = F.datediff("visit", F.lag("visit").over(Window.partitionBy("DSYSRTKY").orderBy("visit")))
    return (hhaVisits.select("DSYSRTKY", "visit").distinct()
                     .withColumn("gap", gap)
                     .select("DSYSRTKY", F.year("visit").alias("year"),
                             *[F.when(F.col("gap") <= g, F.col("gap")).otherwise(1).alias(f"days{g}") for g in maxVisitGaps],
                             *[F.coalesce(F.col("gap") > g, F.lit(True)).cast("int").alias(f"new{g}") for g in maxVisitGaps]))

def get_week_days(hhaVisits):
    '''Per calendar week (from Monday) with a visit of a beneficiary: DSYSRTKY, year (the Monday's), days (7) and new
    (1 if the week before has no visit).'''
    #dayofweek is 1 on Sunday, 2 on Monday
    week = F.date_sub("visit", (F.dayofweek("visit") + 5) % 7)
    weekBefore = F.datediff("week", F.lag("week").over(Window.partitionBy("DSYSRTKY").orderBy("week")))
    return (hhaVisits.select("DSYSRTKY", week.alias("week")).distinct()
                     .select("DSYSRTKY", F.year("week").alias("year"), F.lit(7).alias("days"),
                             F.coalesce(weekBefore > 7, F.lit(True)).cast("int").alias("new")))

def add_days(metrics, df, definitions, years):
    '''Records by year, the loaded years only, for each definition {name: (days column, new column)} of df: the days,
    the beneficiaries, the days per beneficiary, the periods and the days per period.'''
    #a year outside (a claim's first visit in the year before, a visit misdated after) holds a part of its claims only
    rows = (df.filter(F.col("year").isin(years)).groupBy("year")
              .agg(F.countDistinct("DSYSRTKY").alias("beneficiaries"),
                   *[F.sum(c).alias(f"{i}{c}") for i, cols in enumerate(definitions.values()) for c in cols])
              .collect())
    for r in sorted(rows, key=lambda r: str(r["year"])):
        for i, (name, (days, new)) in enumerate(definitions.items()):
            (total, periods) = (r[f"{i}{days}"], r[f"{i}{new}"])
            for (measure, value) in [("days", total), ("beneficiaries", r["beneficiaries"]),
                                     ("days/beneficiary", total / r["beneficiaries"] if r["beneficiaries"] else None),
                                     ("periods", periods), ("days/period", total / periods if periods else None)]:
                metrics.add("hha days by definition", f"{name} {measure}", r["year"], value)

def test_days_by_definition(hhaClaims, hhaVisits, yearList, metricsTable):
    #the home health days of each definition of a period, overlaps counted once, by the year the claim interval, visit
    #or week that adds them starts in (a period across new year splits its days between the two)
    for end, name in claimEnds.items():
        add_days(metricsTable, get_claim_days(hhaClaims, end), {name: ("days", "new")}, yearList)
    add_days(metricsTable, get_visit_days(hhaVisits),
             {name: (f"days{g}", f"new{g}") for g, name in maxVisitGaps.items()}, yearList)
    add_days(metricsTable, get_week_days(hhaVisits), {"visit weeks": ("days", "new")}, yearList)

def test_start_date_and_the_2020_payment_change(hhaClaims, metricsTable):
    #CMS left HHSTRTDT empty from 1/1/2020 to 10/2/2023 (CCW codebook of the Original Medicare claims, page 54), when
    #the 30-day periods of the new payment model began: whether the claims that still have it are those of care that
    #began before 2020, as the first visit dates it, and so whether its absence is CMS's change and not our reading
    filled = F.col("HHSTRTDT").isNotNull().cast("int")
    before = F.col("firstVisit") < F.make_date(F.lit(2020), F.lit(1), F.lit(1))
    rows = (hhaClaims.filter(F.col("firstVisit").isNotNull())
                     .groupBy("THRU_DT_YEAR")
                     .agg(F.avg(before.cast("int")).alias("1st visit before 2020, share"),
                          F.avg(F.when(before, filled)).alias("1st visit before 2020, filled"),
                          F.avg(F.when(~before, filled)).alias("1st visit from 2020, filled"))
                     .collect())
    for r in sorted(rows, key=lambda r: str(r["THRU_DT_YEAR"])):
        for label in ("1st visit before 2020, share", "1st visit before 2020, filled", "1st visit from 2020, filled"):
            metricsTable.add("hha start by 1st visit", label, r["THRU_DT_YEAR"], r[label])

def test_periods_days_at_home_counts(cmsRaw, yearList, metricsTable):
    #stays.get_hhaPeriods, the periods homeDaysIndependent counts: the visits <=14 days apart above, split at an ip, snf
    #or hospice admission, a still a patient claim's care to its through date. By the year of the period's first visit,
    #which holds the whole period (the other definitions split a period across new year)
    first = F.col("ADMSN_DT_DAY")
    year = reduce(lambda later, yearPrior: F.when(first > yearPrior[1], yearPrior[0]).otherwise(later),
                  sorted(utilitiesF.daysInYearsPriorDict.items()), F.lit(None))
    periods = staysF.get_hhaPeriods(cmsRaw).select("DSYSRTKY", year.alias("year"),
                                                   (F.col("THRU_DT_DAY") - first + 1).alias("days"), F.lit(1).alias("new"))
    add_days(metricsTable, periods, {"get_hhaPeriods": ("days", "new")}, yearList)

def test_still_a_patient(hhaClaims, facilityAdmissions, metricsTable):
    #a status 30 claim's care runs to its through date: how often measuring the 14-day gap to the next claim's first
    #visit from the through date, not the last visit, joins the two (and whether an ip, snf or hospice admission
    #between the last visit and through would stop it), and the days that adds
    nextClaim = Window.partitionBy("DSYSRTKY").orderBy("thruDate", "CLAIMNO")
    claims = (hhaClaims.withColumn("hasNext", F.lead("CLAIMNO").over(nextClaim).isNotNull())
                       .withColumn("nextFirstVisit", F.lead("firstVisit").over(nextClaim))
                       .filter(F.col("STUS_CD") == 30))
    admitted = (claims.select(*claimKeys, "lastVisit", "thruDate")
                      .join(facilityAdmissions.select("DSYSRTKY", "admission"), on="DSYSRTKY")
                      .filter((F.col("admission") > F.col("lastVisit")) & (F.col("admission") <= F.col("thruDate")))
                      .select(*claimKeys).distinct()
                      .withColumn("admittedBeforeThru", F.lit(True)))
    df = claims.join(admitted, on=claimKeys, how="left_outer").fillna(False, subset=["admittedBeforeThru"])
    (fromLast, fromThru) = (F.datediff("nextFirstVisit", "lastVisit"), F.datediff("nextFirstVisit", "thruDate"))
    joinedOnly = (fromLast > 14) & (fromThru <= 14)
    dated = F.col("lastVisit").isNotNull()
    add_band_shares(metricsTable, "hha still a patient", df,
                    {"no dated visit": ~dated,
                     "no next claim": dated & ~F.col("hasNext"),
                     "next without a dated visit": dated & F.col("hasNext") & F.col("nextFirstVisit").isNull(),
                     "next <=14 days after last visit": fromLast <= 14,
                     "joined only by through, no admission": joinedOnly & ~F.col("admittedBeforeThru"),
                     "joined only by through, admission": joinedOnly & F.col("admittedBeforeThru"),
                     "next >14 days after through": (fromLast > 14) & (fromThru > 14)})
    #the days the rule adds: the gap of a claim it joins to the next, and the days from the last visit to through of
    #one it joins to none, where no admission stops it
    notFollowed = dated & ~F.coalesce(fromThru <= 14, F.lit(False)) & ~F.coalesce(fromLast <= 14, F.lit(False))
    rows = (df.filter(~F.col("admittedBeforeThru"))
              .groupBy("THRU_DT_YEAR")
              .agg(F.sum(F.when(joinedOnly, fromLast - 1)).alias("joined"),
                   F.sum(F.when(notFollowed, F.greatest(F.datediff("thruDate", "lastVisit"), F.lit(0)))).alias("toThru"))
              .collect())
    for r in sorted(rows, key=lambda r: str(r["THRU_DT_YEAR"])):
        metricsTable.add("hha still a patient", "days added, gap joined", r["THRU_DT_YEAR"], r["joined"])
        metricsTable.add("hha still a patient", "days added, last visit to through", r["THRU_DT_YEAR"], r["toThru"])

def test_facility_stays_between_visits(hhaVisits, facilityAdmissions, metricsTable):
    #how often a gap of at most 14 days between two visits, which the gap rule joins, holds an ip, snf or hospice
    #admission, which the facility stay rule would split: a beneficiary's visits and admissions in day order, an
    #admission on a visit's day after that visit, and a gap holds one when a running count of the admissions grew
    #since the previous visit. By the year of the visit's claim
    settings = ["ip", "snf", "hospice"]
    visits = hhaVisits.groupBy("DSYSRTKY", "visit").agg(F.min("THRU_DT_YEAR").alias("THRU_DT_YEAR"))
    events = (visits.select("DSYSRTKY", F.col("visit").alias("day"), F.lit(0).alias("order"), "THRU_DT_YEAR",
                            *[F.lit(0).alias(s) for s in settings])
                    .unionByName(facilityAdmissions.select("DSYSRTKY", F.col("admission").alias("day"),
                                                           F.lit(1).alias("order"),
                                                           F.lit(None).cast("int").alias("THRU_DT_YEAR"),
                                                           *[(F.col("setting") == s).cast("int").alias(s) for s in settings])))
    upToHere = Window.partitionBy("DSYSRTKY").orderBy("day", "order").rowsBetween(Window.unboundedPreceding, 0)
    previous = Window.partitionBy("DSYSRTKY").orderBy("day")
    df = (events.select("*", *[F.sum(s).over(upToHere).alias(f"{s}SoFar") for s in settings])
                .filter(F.col("order") == 0)
                .select("*", F.datediff("day", F.lag("day").over(previous)).alias("gap"),
                        *[(F.col(f"{s}SoFar") > F.lag(f"{s}SoFar").over(previous)).alias(f"{s}Between") for s in settings]))
    (joined, ip, snf, hospice) = (F.col("gap") <= 14, F.col("ipBetween"), F.col("snfBetween"), F.col("hospiceBetween"))
    add_band_shares(metricsTable, "hha stays in visit gaps", df,
                    {"first visit of the beneficiary": F.col("gap").isNull(),
                     "<=14 days, ip admission between": joined & ip,
                     "<=14 days, snf admission between": joined & ~ip & snf,
                     "<=14 days, hospice election between": joined & ~ip & ~snf & hospice,
                     "<=14 days, none between": joined & ~ip & ~snf & ~hospice,
                     "over 14 days": F.col("gap") > 14})
    rows = (df.groupBy("THRU_DT_YEAR")
              .agg(F.sum(F.when(joined & (ip | snf | hospice), F.col("gap") - 1)).alias("days"))
              .collect())
    for r in sorted(rows, key=lambda r: str(r["THRU_DT_YEAR"])):
        metricsTable.add("hha stays in visit gaps", "days in the gaps split", r["THRU_DT_YEAR"], r["days"])
