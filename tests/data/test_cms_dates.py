'''The CMS dates against the day-number frame of utilities.py and the admission <= through <= death order the
length of stay, days at home and mortality code assumes.'''
import pytest
import pyspark.sql.functions as F

import cms.base as baseF
import cms.mbsf as mbsfF
from utilities import daysInYearsPriorDict, get_dayNumber
from tests.data.checks import add_band_shares, get_counts, get_examples, check_rates

#(claimTypePart, raw date, the day number derived from it): a date that does not parse as YYYYMMDD, or falls outside
#daysInYearsPriorDict, gets a null day number
dateDays = ([(part, "THRU_DT", "THRU_DT_DAY") for part in ["ipBase", "opBase", "snfBase", "hhaBase", "hospBase", "carBase",
                                                             "ipRevenue", "opRevenue", "carLine"]] +
            [("ipBase", "ADMSN_DT", "ADMSN_DT_DAY"), ("ipBase", "DSCHRGDT", "DSCHRGDT_DAY"),
             ("snfBase", "ADMSN_DT", "ADMSN_DT_DAY"), ("hospBase", "HSPCSTRT", "ADMSN_DT_DAY")])
#the hha claims get no admission date, see base.add_admission_date_info
stayBases = ["ipBase", "snfBase", "hospBase"]

@pytest.mark.parametrize("part, dateCol, dayCol", dateDays, ids=[f"{p}-{d}" for p, d, _ in dateDays])
def test_date_without_day_number_is_outside_the_frame(cmsRaw, metricsTable, part, dateCol, dayCol):
    #a date with no day number should be a real date of a year daysInYearsPriorDict does not number (eg the admission
    #of a long stay begun before 2010), not a malformed one or one of a numbered year; the dates with no day number, by
    #year (malformed for the ones that are no date), go into the metrics table
    df = cmsRaw[part]
    text = F.col(dateCol).cast("string")
    (year, month, day) = (text.substr(1, 4).cast("int"), text.substr(5, 2).cast("int"), text.substr(7, 2).cast("int"))
    #make_date rather than to_date, which raises on some strings under the default timeParserPolicy
    valid = text.rlike(r"^\d{8}$") & F.make_date(year, month, day).isNotNull()
    rows = (df.filter(F.col(dateCol).isNotNull() & F.col(dayCol).isNull())
              .groupBy(F.when(valid, year).alias("year"))
              .count()
              .collect())
    for r in rows:
        metricsTable.add("no day number", f"{part}.{dateCol}", r["year"] if r["year"] is not None else "malformed",
                         r["count"])
    unexplained = {r["year"] if r["year"] is not None else "malformed": r["count"] for r in rows
                   if r["year"] is None or r["year"] in daysInYearsPriorDict}
    assert not unexplained, (f"{part}: {dateCol} with no {dayCol} that are not dates of a year outside "
                             f"{min(daysInYearsPriorDict)}-{max(daysInYearsPriorDict)} (year: dates): {unexplained}")

def test_valid_death_date_has_a_day_number(cmsRaw):
    df = cmsRaw["mbsf"]
    lost = (F.col("V_DOD_SW") == "V") & F.col("DEATH_DT").isNotNull() & F.col("DEATH_DT_DAY").isNull()
    number = get_counts(df, {"lost": lost})["lost"]
    assert number == 0, f"mbsf: {number} valid DEATH_DT with no DEATH_DT_DAY, eg {get_examples(df, lost, ['DEATH_DT'])}"

def test_death_date_is_not_zero(cmsRaw):
    #mbsf.add_willDie counts any non-null DEATH_DT as a death
    number = get_counts(cmsRaw["mbsf"], {"zero": F.col("DEATH_DT") == 0})["zero"]
    assert number == 0, f"mbsf: {number} DEATH_DT == 0"

def test_part_ab_months_before_death(cmsRaw):
    #mbsf.add_allPartAB slices the months from the first Part A/B month to the death month and raises on a death
    #before that first month; evaluating it on every row is the test
    mbsf = mbsfF.add_allPartAB(cmsRaw["mbsf"])
    mbsf.agg(F.sum("allPartAB")).collect()

def test_one_death_date_per_beneficiary(cmsRaw, metricsTable):
    #base.add_death_date_info keeps the latest RFRNC_YR's date when the years disagree; reported, not failed
    deaths = cmsRaw["mbsf"].filter(F.col("V_DOD_SW") == "V").select("DSYSRTKY", "DEATH_DT").distinct()
    number = deaths.groupBy("DSYSRTKY").count().filter(F.col("count") > 1).count()
    metricsTable.add("death dates disagree", "mbsf", None, number)

@pytest.mark.parametrize("part", stayBases)
def test_admission_on_or_before_through(cmsRaw, metricsTable, part):
    #get_cms_data drops these (cleanThroughDates); a growing share points at a date field read wrongly
    rows = (cmsRaw[part].filter(F.col("ADMSN_DT_DAY").isNotNull())
            .groupBy("THRU_DT_YEAR")
            .agg(F.avg((F.col("ADMSN_DT_DAY") <= F.col("THRU_DT_DAY")).cast("int")).alias("rate"))
            .collect())
    check_rates(metricsTable, "admission <= through", part, {r["THRU_DT_YEAR"]: r["rate"] for r in rows})

@pytest.mark.parametrize("part", ["ipBase", "opBase", "snfBase", "hhaBase", "hospBase", "carBase"])
def test_through_on_or_before_death(cmsRaw, metricsTable, part):
    #clean_through_dates drops the ip, snf, hha and hospice claims dated after death, op and carrier are kept as they are
    df = baseF.add_death_date_info(cmsRaw[part].select("DSYSRTKY", "THRU_DT_YEAR", "THRU_DT_DAY"), cmsRaw["mbsf"])
    rows = (df.filter(F.col("DEATH_DT_DAY").isNotNull())
              .groupBy("THRU_DT_YEAR")
              .agg(F.avg((F.col("THRU_DT_DAY") <= F.col("DEATH_DT_DAY")).cast("int")).alias("rate"))
              .collect())
    check_rates(metricsTable, "through <= death", part, {r["THRU_DT_YEAR"]: r["rate"] for r in rows})

#the start dates of the hha and hospice claims, HSPCSTRT the hospice ADMSN_DT (base.add_admission_date_info, which
#gives the hha claims none). The CCW codebook of the Original
#Medicare claims (references/sources.csv ccw-codebook-ffs-claims) says the hha one is empty from 1/1/2020 to 10/2/2023
#(page 54) and the hospice one no longer filled from 2020 (page 75); our files end in 2022
startDates = {"hhaBase": "HHSTRTDT", "hospBase": "HSPCSTRT"}

@pytest.mark.parametrize("part", list(startDates))
def test_start_date_filled(cmsRaw, metricsTable, part):
    #what it holds, against the claims' visit dates, is measured by test_home_health for hha and
    #test_hospice_claim_start_rebuilt for hospice
    rows = (cmsRaw[part].groupBy("THRU_DT_YEAR")
            .agg(F.avg(F.col(startDates[part]).isNotNull().cast("int")).alias("rate"))
            .collect())
    check_rates(metricsTable, f"{startDates[part]} filled", part, {r["THRU_DT_YEAR"]: r["rate"] for r in rows})

@pytest.mark.parametrize("part", list(startDates))
def test_start_date_filled_by_month(cmsRaw, metricsTable, part):
    #the month the start date stops being filled: January 2020 points at CMS's change, not at our reading (no value
    #turns null when the files are typed, test_no_value_lost_when_typed)
    column = startDates[part]
    month = (F.col("THRU_DT") / 100).cast("int") % 100
    rows = (cmsRaw[part].groupBy("THRU_DT_YEAR", month.alias("month"))
            .agg(F.avg(F.col(column).isNotNull().cast("int")).alias("rate"))
            .collect())
    for r in rows:
        if r["month"] is not None:
            metricsTable.add(f"{column} filled by month", part, f"{r['THRU_DT_YEAR']}-{r['month']:02d}", r["rate"])

def test_hospice_claim_start_rebuilt(cmsRaw, metricsTable):
    #whether a hospice claim's first day can be rebuilt without HSPCSTRT, to date the hospice stays of 2020 on. A
    #hospice claim covers one calendar month at most (Medicare Claims Processing Manual ch. 11 section 90, page 64), so
    #its first day is the election (HSPCSTRT) when that falls in the through date's month, else the month's first day.
    #On the claims with HSPCSTRT, how often each candidate gives that day; on every claim, how often it can be computed
    claimKeys = ["DSYSRTKY", "CLAIMNO", "THRU_DT"]
    revDay = get_dayNumber("REV_DT")
    lines = (cmsRaw["hospRevenue"].groupBy(*claimKeys)
                                  .agg(F.min(revDay).alias("firstLine"),
                                       F.min(F.when(F.col("REV_CNTR").between(650, 659), revDay)).alias("firstCareLine")))
    df = (cmsRaw["hospBase"].select(*claimKeys, "THRU_DT_YEAR", "THRU_DT_DAY", "ADMSN_DT_DAY", "UTIL_DAY")
                            .join(lines, on=claimKeys, how="left_outer"))
    monthStart = F.col("THRU_DT_DAY") - F.col("THRU_DT") % 100 + 1
    start = F.col("ADMSN_DT_DAY")
    expected = F.when(start.between(monthStart, F.col("THRU_DT_DAY")), start).when(start < monthStart, monthStart)
    candidates = {"thru - UTIL_DAY + 1": F.col("THRU_DT_DAY") - F.col("UTIL_DAY") + 1,
                  "first line": F.col("firstLine"), "first 065x line": F.col("firstCareLine")}
    for name, candidate in candidates.items():
        off = F.abs(candidate - expected)
        add_band_shares(metricsTable, "hospice claim start", df.filter(expected.isNotNull()),
                        {f"{name} exact": off == 0, f"{name} 1 day off": off == 1, f"{name} more off": off > 1,
                         f"{name} null": candidate.isNull()})
        add_band_shares(metricsTable, "hospice claim start", df, {f"{name} computable": candidate.isNotNull()})

def test_line_date(cmsRaw, metricsTable):
    #EXPNSDT2, the last expense date of a carrier line, is to date a line inside a stay, and the claim's THRU_DT when it
    #cannot; no code reads it yet. The share equal to THRU_DT shows how much the line date adds to the claim's
    text = F.col("EXPNSDT2").cast("string")
    valid = (text.rlike(r"^\d{8}$")
             & F.make_date(text.substr(1, 4).cast("int"), text.substr(5, 2).cast("int"), text.substr(7, 2).cast("int"))
                .isNotNull())
    rows = (cmsRaw["carLine"].groupBy("THRU_DT_YEAR")
            .agg(F.avg(F.coalesce(valid, F.lit(False)).cast("int")).alias("valid"),
                 F.avg(F.when(valid, (F.col("EXPNSDT2") <= F.col("THRU_DT")).cast("int"))).alias("onOrBefore"),
                 F.avg(F.when(valid, (F.col("EXPNSDT2") == F.col("THRU_DT")).cast("int"))).alias("equal"))
            .collect())
    for r in rows:
        metricsTable.add("line date = through", "carLine", r["THRU_DT_YEAR"], r["equal"])
    check_rates(metricsTable, "line date valid", "carLine", {r["THRU_DT_YEAR"]: r["valid"] for r in rows})
    #a year with no valid line date has no share to check here, its valid rate above is 0
    check_rates(metricsTable, "line date <= through", "carLine",
                {r["THRU_DT_YEAR"]: r["onOrBefore"] for r in rows if r["onOrBefore"] is not None})
