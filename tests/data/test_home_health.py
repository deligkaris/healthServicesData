'''What the home health files hold for a claim's day span: HHSTRTDT, which base.add_admission_date_info makes the
ADMSN_DT that add_losDays starts the span from, against the dates of the revenue lines (REV_DT), the LDS files having
no claim from date. Report-only: every measure goes into the metrics table, by THRU_DT_YEAR.'''
import shutil

import pytest
import pyspark.sql.functions as F
from pyspark.sql.window import Window

import utilities as utilitiesF

claimKeys = ["DSYSRTKY", "CLAIMNO", "THRU_DT"]

#revenue centers: 0023 the HIPPS code line, 042x-044x the therapy visits, 055x-057x nursing, social work and aide
#functions, not columns: a column needs a running spark, which collecting the tests has not started
def hipps_line():
    return F.col("REV_CNTR") == 23

def visit_line():
    return F.col("REV_CNTR").between(420, 449) | F.col("REV_CNTR").between(550, 579)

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
    return (hhaBase.select(*claimKeys, "THRU_DT_YEAR", "THRU_DT_DAY", "ADMSN_DT_DAY", "HHSTRTDT", "VISITCNT")
                   .withColumn("thruDate", as_date("THRU_DT"))
                   .withColumn("startDate", as_date("HHSTRTDT"))
                   .join(lines, on=claimKeys, how="left_outer"))

def add_band_shares(metrics, check, df, bands):
    '''Records by year the share of df's claims in each band, {label: condition}; the conditions exclude each other
    and cover every claim, a null condition counting as false.'''
    rows = (df.groupBy("THRU_DT_YEAR")
              .agg(*[F.avg(F.coalesce(c, F.lit(False)).cast("int")).alias(label) for label, c in bands.items()])
              .collect())
    for r in sorted(rows, key=lambda r: str(r["THRU_DT_YEAR"])):
        for label in bands:
            metrics.add(check, label, r["THRU_DT_YEAR"], r[label])

@pytest.fixture(scope="module")
def hhaClaims(cmsRaw, request):
    '''get_hha_claims, computed once for the tests of this file: written and read back under --tmp-path, removed at
    the end.'''
    tmpPath = request.config.getoption("--tmp-path")
    if tmpPath is None:
        pytest.fail("--tmp-path is needed, a directory every spark node can write")
    path = tmpPath + "/hhaClaims"
    yield utilitiesF.write_and_read_parquet(get_hha_claims(cmsRaw["hhaBase"], cmsRaw["hhaRevenue"]), path)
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
    #the day frame has no day number and gives the through day alone), first visit to through, or the visit days
    asBuilt = (F.when(F.col("ADMSN_DT_DAY").isNull(), F.lit(1))
                .otherwise(F.abs(F.col("THRU_DT_DAY") - F.col("ADMSN_DT_DAY")) + 1))
    fromFirstVisit = F.when(F.datediff("thruDate", "firstVisit") >= 0, F.datediff("thruDate", "firstVisit") + 1)
    options = {"HHSTRTDT to through": asBuilt, "first visit to through": fromFirstVisit,
               "visit days": F.coalesce(F.col("visitDays"), F.lit(0))}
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
