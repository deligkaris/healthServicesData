'''The code values cms/*.py tests for, against the values in the CMS files: formats, the codes themselves, and how
often each flag fires from year to year.'''
import warnings
from functools import reduce

import pytest
import pyspark.sql.functions as F

import cms.base as baseF
import cms.revenue as revenueF
import cms.line as lineF
import cms.comorbidities as comorbiditiesF
from utilities import icd10Day
from tests.data.checks import (get_counts, get_examples, check_rates, examplesShown, get_part_shown,
                               read_hcpcs_inventory, get_hcpcs_years, get_hcpcs_findings, get_grouped_cells)
from tests.data.thresholds import keyFormatExceptions, icdFormatExceptions, prevalenceJumpsAllowed, prevalenceYearRatio

ccn = r"^[0-9A-Z]{6}$"
npi = r"^\d{10}$"
facilityBases = ["ipBase", "opBase", "snfBase", "hhaBase", "hospBase"]

#(claimTypePart, column, format) of the claim side of the joins and code lookups
claimFormats = ([(part, "PROVIDER", ccn) for part in facilityBases] +
                [(part, "ORGNPINM", npi) for part in facilityBases] +
                [(part, "ssaCounty", r"^\d{5}$") for part in facilityBases + ["carBase", "mbsf"]] +
                [("carLine", "PRF_NPI", npi), ("carLine", "HCPCS_CD", r"^[0-9A-Z]{5}$"),
                 ("ipRevenue", "HCPCS_CD", r"^[0-9A-Z]{5}$"), ("opRevenue", "HCPCS_CD", r"^[0-9A-Z]{5}$"),
                 ("ipRevenue", "REV_CNTR", r"^[1-9]\d{0,3}$"), ("opRevenue", "REV_CNTR", r"^[1-9]\d{0,3}$")])

#every code list matches by exact value or prefix, so a dot, a space or a lower case letter would match nothing
icdFormats = {**{f"ICD_DGNS_CD{x}": r"^[A-Z][0-9][0-9A-Z]{1,5}$" for x in range(1, 26)},
              "PRNCPAL_DGNS_CD": r"^[A-Z][0-9][0-9A-Z]{1,5}$",
              **{f"ICD_PRCDR_CD{x}": r"^[0-9A-Z]{7}$" for x in range(1, 26)}}

#(claimTypePart, column, values, where): each value the code compares the column with, written as the code writes
#it; a tuple is satisfied by any of its values
valuesTested = [("ipBase", "STUS_CD", [1, 2, 5, 20], "base.add_diedInVisit, add_transferToIn, get_homeDays"),
                ("ipBase", "SRC_ADMS", [4], "base.add_transferFromDifferentFacility"),
                ("ipBase", "FAC_TYPE", [1], "base.add_hospitalFromClaim"),
                ("ipBase", "DRG_CD", [61, 62, 63, 23, 24], "base.add_ishStrokeDrg, add_evtDrg"),
                ("carBase", "PMTDNLCD", [("0", "00")], "base.add_denied"),
                ("carLine", "PRCNGIND", ["A", "R", "S"], "line.add_allowed"),
                #C7 starts in October 2017
                ("carLine", "HCFASPCL", ["01", "06", "08", "11", "13", "21", "38", "62", "68", "86", "C3", "C7"],
                 "line.add_pcp ... add_geriatric, add_cardiology"),
                #POS 10 starts in 2022
                ("carLine", "PLCSRVC", [2, 12, 13, 14, 33, 55], "line.add_telehealth, add_homeEmService, add_domiciliaryEmService"),
                ("mbsf", "V_DOD_SW", ["V"], "mbsf.add_death_date_info"),
                ("mbsf", "SAMPLE_GROUP", [1, 4], "mbsf.add_fivePercentSample"),
                ("mbsf", "BUYIN1", ["3", "C"], "mbsf.add_allPartAB"),
                ("mbsf", "HMO_MO", [0], "mbsf.add_hmo"),
                ("mbsf", "DUAL_01", [(1, 2, 3, 4, 5, 6, 8)], "mbsf.add_medicaidEver"),
                ("mbsf", "ESRD_IND", ["Y"], "mbsf.add_anyEsrd"),
                ("mbsf", "OREC", [2, 3], "mbsf.add_anyEsrd"),
                ("mbsf", "MDCR_STUS_CD_01", [11, 21, 31], "mbsf.add_anyEsrd")]

#the flags whose prevalence is followed from year to year, by the file they are computed on
ipFlags = ["ishStroke", "ichStroke", "tiaStroke", "septicShock", "shockDgns", "acuteRespiratoryFailure",
           "acuteNeurologicalFailure", "coagulopathy", "acuteHepaticInjuryFailure", "acuteRenalInjuryFailure",
           "acidosis", "imv", "ecmo", "rrt", "endoscopy", "intubation", "tracheostomy", "peg", "parkinsons"]
revenueFlags = {"ipRevenue": ["ed", "icu", "mri", "ct"], "opRevenue": ["ed", "mri", "ct", "echo"]}
lineFlags = ["pcp", "cardiology", "neurology", "neuropsychiatry", "geriatric", "officeEmService", "hospitalEmService",
             "domiciliaryEmService", "homeEmService", "telehealth", "neurologyHospitalEmService",
             "cardiologyHospitalEmService", "ct", "mri", "nptesService"]

#the national place of service code set and the year each code took effect, None for the codes in effect on and before
#January 1, 2003, which the manual gives no date: Medicare Claims Processing Manual, Chapter 26, section 10.5, PDF pages
#22-31 (Rev. 14466), https://www.cms.gov/Regulations-and-Guidance/Guidance/Manuals/downloads/clm104c26.pdf; the manual
#writes the codes with 2 digits (02), the schema reads PLCSRVC as the number the files store (2)
placeOfServiceCodes = {1: 2005, 2: 2017, 3: 2003, 4: 2003, 5: 2003, 6: 2003, 7: 2003, 8: 2003, 9: 2006, 10: 2022, 11: None,
                       12: None, 13: 2003, 14: 2003, 15: 2003, 16: 2008, 17: 2010, 18: 2013, 19: 2016, 20: 2003, 21: None,
                       22: None, 23: None, 24: None, 25: None, 26: None, 27: 2023, 31: None, 32: None, 33: None, 34: None,
                       41: None, 42: None, 49: 2003, 50: None, 51: None, 52: None, 53: None, 54: None, 55: None, 56: None,
                       57: 2003, 58: 2020, 60: None, 61: None, 62: None, 65: None, 66: None, 71: None, 72: None, 81: None,
                       99: None}

def code_range(first, last):
    return [str(code) for code in range(first, last + 1)]

#(name, HCPCS codes, the places of service CMS ties them to): Medicare Claims Processing Manual, Chapter 12, PDF pages of
#Rev. 13753, https://www.cms.gov/Regulations-and-Guidance/Guidance/Manuals/downloads/clm104c12.pdf, unless noted
placeOfServiceExpected = [
    #section 30.6.11, p54
    ("ed", code_range(99281, 99285), [23]),
    #section 30.6.9, p46-52; inpatient only before 2023, when observation care joined these codes
    ("inpatient", code_range(99221, 99223) + code_range(99231, 99233) + code_range(99238, 99239), [21]),
    #section 30.6.12, p56
    ("criticalCare", code_range(99291, 99292), [21, 23]),
    #"apply only to the specific 2-digit POS 12 (Home)", the 2020 edition (Rev. 4339), section 30.6.14, p81,
    #https://www.cms.gov/sites/default/files/2020-05/clm104c12_0.pdf
    ("home", code_range(99341, 99345) + code_range(99347, 99350), [12]),
    #section 30.6.14, p67
    ("domiciliary", code_range(99324, 99328) + code_range(99334, 99337), [13, 14, 33, 55]),
    #section 30.6.7, p41, office or other outpatient (on and off campus outpatient hospital, Chapter 26 section 10.5)
    ("office", code_range(99201, 99205) + code_range(99211, 99215), [11, 19, 22]),
    #"must be billed with POS 02", section 190.3.2, p171; POS 02 starts in 2017 (Chapter 26), so 2016 shows what came before
    ("telehealthConsult", ["G0406", "G0407", "G0408", "G0425", "G0426", "G0427"], [2])]

def by_col(claimTypePart):
    return "RFRNC_YR" if claimTypePart == "mbsf" else "THRU_DT_YEAR"

def icd10_claims(df):
    '''The claims coded in ICD-10, which started on October 1 2015.'''
    return df.filter(F.col("THRU_DT_DAY") >= icd10Day)

def matching(regexp):
    #F.exists reads the lambda's arity, so the pattern cannot ride in as a default argument
    return lambda x: x.rlike(regexp)

def check_prevalence(name, prevalence):
    '''prevalence is {year: {flag: share of rows}}; every flag fires every year and changes little between years.'''
    years = sorted(prevalence)
    never = {year: [f for f, p in prevalence[year].items() if not p] for year in years}
    never = {year: flags for year, flags in never.items() if flags}
    jumps = {}
    for (y0, y1) in zip(years, years[1:]):
        for f, p1 in prevalence[y1].items():
            p0 = prevalence[y0][f]
            allowed = (y0, y1) in prevalenceJumpsAllowed.get((name, f), set())
            if p0 and p1 and max(p0 / p1, p1 / p0) > prevalenceYearRatio and not allowed:
                jumps[f"{f} {y0}->{y1}"] = f"{p0:.2e}->{p1:.2e}"
    assert not never and not jumps, f"{name}: never fire {never}; change over {prevalenceYearRatio}x {jumps}"

@pytest.mark.parametrize("part, column, pattern", claimFormats, ids=[f"{p}-{c}" for p, c, _ in claimFormats])
def test_claim_key_format(cmsRaw, yearList, part, column, pattern):
    df = cmsRaw[part]
    value = F.col(column).cast("string")
    bad = value.isNotNull() & ~value.rlike(pattern)
    number = get_counts(df, {"bad": bad})["bad"]
    allowed = keyFormatExceptions.get((part, column), 0) * len(yearList)
    examples = get_examples(df, bad, [column]) if number > allowed else []
    assert number <= allowed, f"{part}.{column}: {number} values not {pattern}, eg {examples}"

@pytest.mark.parametrize("part", facilityBases)
def test_provider_keeps_leading_zero(cmsRaw, metricsTable, part):
    #a CCN starts with the provider's 2 digit state code, the claim's PRSTATE; one stored as a number loses the leading 0
    #of states 01-09, which shows as a 5 digit PROVIDER whose state code, once 0-padded, is PRSTATE. How often a 6
    #character PROVIDER starts with PRSTATE is the baseline that comparison is read against
    df = cmsRaw[part]
    six = F.col("PROVIDER").rlike(ccn)
    five = F.col("PROVIDER").rlike(r"^\d{5}$")
    fiveLostZero = five & (F.lpad(F.col("PROVIDER"), 6, "0").substr(1, 2) == F.col("PRSTATE"))
    counts = get_counts(df, {"six": six, "sixState": six & (F.col("PROVIDER").substr(1, 2) == F.col("PRSTATE")),
                             "five": five, "fiveLostZero": fiveLostZero})
    metricsTable.add("PROVIDER 5 digits", part, None, counts["five"])
    for (key, n, agree) in [("6 chars", "six", "sixState"), ("5 digits 0-padded", "five", "fiveLostZero")]:
        if counts[n]:
            metricsTable.add("PROVIDER state=PRSTATE", f"{part} {key}", None, counts[agree] / counts[n])
    examples = get_examples(df, fiveLostZero, ["PROVIDER", "PRSTATE"]) if counts["fiveLostZero"] else []
    assert counts["fiveLostZero"] == 0, (f"{part}: {counts['fiveLostZero']} of {counts['five']} 5 digit PROVIDER have "
                                         f"PRSTATE as their state code once 0-padded, a CCN that lost its leading 0, "
                                         f"eg {examples}")

@pytest.mark.parametrize("part", ["ipBase", "opBase"])
def test_icd_code_format(cmsRaw, yearList, part):
    df = icd10_claims(cmsRaw[part])
    cols = [c for c in icdFormats if c in df.columns]
    bad = get_counts(df, {c: F.col(c).isNotNull() & ~F.col(c).rlike(icdFormats[c]) for c in cols})
    bad = {c: n for c, n in bad.items() if n}
    allowed = icdFormatExceptions.get(part, 0) * len(yearList)
    if sum(bad.values()) <= allowed:
        return
    first = next(iter(bad))
    examples = get_examples(df, F.col(first).isNotNull() & ~F.col(first).rlike(icdFormats[first]), [first])
    assert not bad, (f"{part}: {sum(bad.values())} ICD codes, {allowed} allowed, not in the unpunctuated upper case format: "
                     f"{bad}, eg {examples}")

@pytest.mark.parametrize("part", ["ipBase", "opBase"])
def test_principal_is_first_diagnosis(cmsRaw, metricsTable, part):
    #comorbidities.get_dayDgnsDF takes ICD_DGNS_CD1 as the principal diagnosis
    rows = (icd10_claims(cmsRaw[part]).filter(F.col("PRNCPAL_DGNS_CD").isNotNull())
            .groupBy("THRU_DT_YEAR")
            .agg(F.avg((F.col("PRNCPAL_DGNS_CD") == F.col("ICD_DGNS_CD1")).cast("int")).alias("rate"))
            .collect())
    check_rates(metricsTable, "principal is dgns 1", part, {r["THRU_DT_YEAR"]: r["rate"] for r in rows})

@pytest.mark.parametrize("part, column, values, where", valuesTested, ids=[f"{p}-{c}" for p, c, _, _ in valuesTested])
def test_tested_values_occur(cmsRaw, yearList, part, column, values, where):
    #a value the code tests for that never occurs is a code the data spells differently (eg "1" for "01")
    groups = [v if isinstance(v, tuple) else (v,) for v in values]
    by = by_col(part)
    #== as the code compares: a string column against an int casts the column, isin would cast the int
    rows = (cmsRaw[part].groupBy(by)
            .agg(*[F.sum(reduce(lambda x, y: x | y, [F.col(column) == v for v in g]).cast("int")).alias(f"g{i}")
                   for i, g in enumerate(groups)])
            .collect())
    never = {r[by]: [groups[i] for i in range(len(groups)) if not r[f"g{i}"]] for r in rows}
    never = {year: g for year, g in never.items() if g}
    assert not never, f"{part}.{column} never equals, by year: {never} (tested in {where})"

def test_place_of_service_valid(cmsRaw, metricsTable):
    #no code reads PLCSRVC yet; the stay flags and the home and domiciliary services are to be told apart by it
    df = cmsRaw["carLine"]
    pos = F.col("PLCSRVC")
    valid = F.coalesce(reduce(lambda x, y: x | y,
                              [(pos == code) & (F.lit(True) if start is None else F.col("THRU_DT_YEAR") >= start)
                               for code, start in placeOfServiceCodes.items()]),
                       F.lit(False))
    rows = (df.groupBy("THRU_DT_YEAR")
              .agg(F.avg(valid.cast("int")).alias("valid"), F.avg(pos.isNull().cast("int")).alias("null"))
              .collect())
    for r in rows:
        metricsTable.add("place of service null", "carLine", r["THRU_DT_YEAR"], r["null"])
    #the most common values that are no code in force, so a low rate shows what the file holds instead
    for r in (df.filter(pos.isNotNull() & ~valid).groupBy("PLCSRVC").count()
                .orderBy(F.desc("count")).limit(examplesShown).collect()):
        metricsTable.add("place of service invalid", r["PLCSRVC"], None, r["count"])
    check_rates(metricsTable, "place of service valid", "carLine", {r["THRU_DT_YEAR"]: r["valid"] for r in rows})

@pytest.mark.parametrize("name, codes, places", placeOfServiceExpected, ids=[n for n, _, _ in placeOfServiceExpected])
def test_place_of_service_matches_hcpcs(cmsRaw, metricsTable, name, codes, places):
    #from March 1, 2020 to the end of the public health emergency, telehealth was billed with the place of service of an
    #in person visit and modifier 95, MLN Matters SE20011 (revised May 12, 2023), p9,
    #https://www.cms.gov/files/document/se20011.pdf, which may move the rates of 2020-2022
    rows = (cmsRaw["carLine"].filter(F.col("HCPCS_CD").isin(codes))
            .groupBy("THRU_DT_YEAR")
            .agg(F.avg(F.coalesce(F.col("PLCSRVC").isin(places), F.lit(False)).cast("int")).alias("rate"))
            .collect())
    check_rates(metricsTable, "place of service matches hcpcs", name, {r["THRU_DT_YEAR"]: r["rate"] for r in rows})

#the telehealth modifiers of line.telehealthCond
telehealthModifiers = ["95", "GT", "GQ", "G0", "93", "FQ"]

def test_telehealth_markers(cmsRaw, metricsTable):
    #which of line.add_telehealth's markers each year uses: the places of service, and the modifiers in either of the
    #line's 2 modifier columns; recorded, not checked
    df = cmsRaw["carLine"]
    markers = {**{f"POS {p}": F.col("PLCSRVC") == p for p in [2, 10]},
               **{f"modifier {m}": (F.col("MDFR_CD1") == m) | (F.col("MDFR_CD2") == m) for m in telehealthModifiers}}
    rows = (df.groupBy("THRU_DT_YEAR")
              .agg(*[F.avg(F.coalesce(c, F.lit(False)).cast("int")).alias(name) for name, c in markers.items()])
              .collect())
    for r in rows:
        for name in markers:
            metricsTable.add("telehealth marker", name, r["THRU_DT_YEAR"], r[name])

#the line processing indicators of a line CMS accepted, as line.add_allowed: allowed, reprocessed (adjusted), secondary
#payer; CCW Technical Guidance: Getting Started with CMS Medicare Administrative Research Files, version 2.9, section
#3.3.4.3, page 43
acceptedIndicators = ["A", "R", "S"]

def get_consultation_counts(lineDF):
    '''By year, of the carrier lines of line.add_hospitalEmService: emLines, and of those with an inpatient consultation
    code 99251-99255: lines, allowed (line processing indicator A, R or S) and otherPayer (a primary payer code, Medicare
    secondary). lineDF with level1HCPCS_CD.'''
    consultation = F.col("level1HCPCS_CD").between(99251, 99255)
    count = lambda condition: F.sum(F.coalesce(condition, F.lit(False)).cast("int"))
    rows = (lineF.add_hospitalEmService(lineDF).filter(F.col("hospitalEmService") == 1)
                 .groupBy("THRU_DT_YEAR")
                 .agg(F.count("*").alias("emLines"), count(consultation).alias("lines"),
                      count(consultation & F.trim(F.col("PRCNGIND")).isin(acceptedIndicators)).alias("allowed"),
                      count(consultation & (F.trim(F.col("LPRPAYCD")) != "")).alias("otherPayer"))
                 .collect())
    return {r["THRU_DT_YEAR"]: r.asDict() for r in rows}

def test_inpatient_consultation_lines(cmsRaw, metricsTable):
    #line.add_hospitalEmService keeps 99251-99255, which Medicare has not paid since 2010 (status I in the relative
    #value files, codes/library_hcpcs.csv): how many lines carry them, whether Medicare allowed them (LINE_PRCSG_IND_CD
    #A, R or S, CCW Medicare FFS Claims codebook version L, V 1.18, page 238) or another payer was primary (LINE_BENE_PRMRY_PYR_CD
    #not blank, page 213), and their share of the flag's lines; recorded, not checked
    counts = get_consultation_counts(lineF.add_level1HCPCS_CD(cmsRaw["carLine"]))
    for year, c in counts.items():
        metricsTable.add("inpatient consultation", "lines 99251-99255", year, c["lines"])
        metricsTable.add("inpatient consultation", "allowed", year, get_part_shown(c["allowed"], c["lines"]))
        metricsTable.add("inpatient consultation", "another primary payer", year,
                         get_part_shown(c["otherPayer"], c["lines"]))
        #the share with the flag's line count gives the count
        share = "masked" if 1 <= c["lines"] <= 10 else c["lines"] / c["emLines"]
        metricsTable.add("inpatient consultation", "share of hospitalEmService lines", year, share)

consultationCodes = ["99251", "99252", "99253", "99254", "99255"]

def get_indicator_counts(lineDF):
    '''{year: ({line processing indicator: lines}, the same of the lines with an inpatient consultation code)} of the
    carrier lines, the indicator trimmed, "null" and "blank" for none.'''
    indicator = F.trim(F.col("PRCNGIND"))
    indicator = F.when(indicator.isNull(), "null").when(indicator == "", "blank").otherwise(indicator)
    rows = (lineDF.groupBy("THRU_DT_YEAR", indicator.alias("indicator"),
                           F.coalesce(F.col("HCPCS_CD").isin(consultationCodes), F.lit(False)).alias("consultation"))
                  .count().collect())
    counts = {}
    for r in rows:
        (every, consultation) = counts.setdefault(r["THRU_DT_YEAR"], ({}, {}))
        every[r["indicator"]] = every.get(r["indicator"], 0) + r["count"]
        if r["consultation"]:
            consultation[r["indicator"]] = r["count"]
    return counts

def test_line_processing_indicators(cmsRaw, metricsTable):
    #how many carrier lines CMS accepted (A, R, S, the lines of line.add_allowed, of which A alone was the rule until
    #December 2026) and how many it did not, and the indicator of the lines with an inpatient consultation code 99251-99255 (codebook
    #version L, V 1.18, page 238: S is Medicare paying as the secondary payer, the MSP cost avoided values are denials);
    #recorded, not checked, the small cells merged into "other" so that none can be worked out from the rest
    for year, (every, consultation) in get_indicator_counts(cmsRaw["carLine"]).items():
        (cells, merged) = get_grouped_cells(every, other=[name for name in every if name not in acceptedIndicators])
        for name, lines in cells.items():
            #an accepted indicator merged with the others is named
            also = [m for m in merged if m in acceptedIndicators]
            key = f"carLine other{' with ' + ' '.join(also) if also else ''}" if name == "other" else f"carLine {name}"
            metricsTable.add("processing indicator", key, year, lines)
        (cells, merged) = get_grouped_cells(consultation)
        for name, lines in cells.items():
            key = f"99251-99255 other: {' '.join(merged)}" if name == "other" else f"99251-99255 {name}"
            metricsTable.add("processing indicator", key, year, lines)

#where the HCPCS lists of each module are matched: the carrier lines, and the outpatient revenue lines revenue.add_echo
#runs on (revenueFlags)
hcpcsParts = {"cms/line.py": "carLine", "cms/revenue.py": "opRevenue"}

def test_hcpcs_lists_have_a_part():
    #the lists of a module not in hcpcsParts would not be counted below
    unassigned = sorted({row["file"] for row in read_hcpcs_inventory()[0]} - set(hcpcsParts))
    assert not unassigned, f"modules with HCPCS lists in codes/library_hcpcs.csv and no part in hcpcsParts: {unassigned}"

def get_hcpcs_counts(df, codes):
    '''{(HCPCS code, THRU_DT_YEAR): lines of df} of the codes.'''
    rows = df.filter(F.col("HCPCS_CD").isin(sorted(codes))).groupBy("THRU_DT_YEAR", "HCPCS_CD").count().collect()
    return {(r["HCPCS_CD"], r["THRU_DT_YEAR"]): r["count"] for r in rows if r["THRU_DT_YEAR"] is not None}

@pytest.mark.parametrize("file, part", list(hcpcsParts.items()), ids=list(hcpcsParts.values()))
def test_hcpcs_codes_by_year(cmsRaw, yearList, metricsTable, file, part):
    #each HCPCS code of the library against the calendar years CMS's relative value files list it in
    #(codes/library_hcpcs.csv), by the claim's through year, the one the library's year conditions use: a flag of
    #several codes fires even when one of them matches nothing. Recorded and reported, not failed: a rare code can be
    #absent from the 5% carrier file and still be right
    (rows, first, newest) = read_hcpcs_inventory()
    codeYears = get_hcpcs_years(rows, newest).get(file, {})
    #a year of data the relative value files read do not reach says nothing about a code
    loaded = [year for year in yearList if first <= year <= newest]
    counts = get_hcpcs_counts(cmsRaw[part], codeYears)
    (absent, outside) = get_hcpcs_findings(counts, codeYears, loaded)
    lists = {}
    for row in rows:
        if row["file"] == file:
            lists.setdefault(row["list"], set()).add(row["code"])
    totals = {(name, year): sum(counts.get((code, year), 0) for code in codes)
              for name, codes in lists.items() for year in loaded}
    for (name, year), total in totals.items():
        metricsTable.add("hcpcs code lines", f"{part} {name}", year, total)
    for (code, year), lines in outside.items():
        #masked when it, or the rest of a list's total, is a small cell
        parts = [get_part_shown(lines, totals[(name, year)]) for name, codes in lists.items() if code in codes]
        metricsTable.add("hcpcs code lines", f"{part} {code} outside its years", year,
                         "masked" if "masked" in parts else lines)
    if absent:
        warnings.warn(f"{part}: HCPCS codes of the library with no line in a year the relative value files list them "
                      f"(code, year): {absent}")

def test_ip_flag_prevalence(cmsRaw):
    df = baseF.add_prcdrCodeAll(baseF.add_dgnsCodeAll(icd10_claims(cmsRaw["ipBase"])))
    for flag in ipFlags:
        df = getattr(baseF, f"add_{flag}")(df)
    rows = df.groupBy("THRU_DT_YEAR").agg(*[F.avg(F.col(f)).alias(f) for f in ipFlags]).collect()
    check_prevalence("ipBase", {r["THRU_DT_YEAR"]: {f: r[f] for f in ipFlags} for r in rows})

@pytest.mark.parametrize("part", list(revenueFlags))
def test_revenue_flag_prevalence(cmsRaw, part):
    df = cmsRaw[part]
    for flag in revenueFlags[part]:
        df = getattr(revenueF, f"add_{flag}")(df)
    rows = df.groupBy("THRU_DT_YEAR").agg(*[F.avg(F.col(f)).alias(f) for f in revenueFlags[part]]).collect()
    check_prevalence(part, {r["THRU_DT_YEAR"]: {f: r[f] for f in revenueFlags[part]} for r in rows})

def test_line_flag_prevalence(cmsRaw):
    df = lineF.add_level1HCPCS_CD(cmsRaw["carLine"])
    for flag in lineFlags:
        df = getattr(lineF, f"add_{flag}")(df)
    rows = df.groupBy("THRU_DT_YEAR").agg(*[F.avg(F.col(f)).alias(f) for f in lineFlags]).collect()
    check_prevalence("carLine", {r["THRU_DT_YEAR"]: {f: r[f] for f in lineFlags} for r in rows})

def test_comorbidity_prevalence(cmsRaw):
    codesRegexp = comorbiditiesF.get_codes_regexp(comorbiditiesF.get_codes())
    df = baseF.add_dgnsCodeAll(icd10_claims(cmsRaw["ipBase"]))
    rows = (df.groupBy("THRU_DT_YEAR")
              .agg(*[F.avg(F.exists("dgnsCodeAll", matching(regexp)).cast("int")).alias(c)
                     for c, regexp in codesRegexp.items()])
              .collect())
    check_prevalence("ipBase comorbidities", {r["THRU_DT_YEAR"]: {c: r[c] for c in codesRegexp} for r in rows})

def test_comorbidity_codes_found(cmsRaw):
    #reported, not failed: a rare code can be absent from a few years of data and still be right
    dgnsCols = [f"ICD_DGNS_CD{x}" for x in range(1, 26)]
    codes = (icd10_claims(cmsRaw["ipBase"]).select(*dgnsCols)
             .unionByName(icd10_claims(cmsRaw["opBase"]).select(*dgnsCols))
             .select(F.explode(F.array(*dgnsCols)).alias("code"))
             .dropna()
             .distinct())
    found = {r["code"] for r in codes.collect()}
    unmatched = [f"{condition}:{code}" for condition, codeList in comorbiditiesF.get_codes().items()
                 for code in codeList if not any(c.startswith(code.rstrip("X")) for c in found)]
    if unmatched:
        warnings.warn(f"comorbidity codes matching no ip/op diagnosis: {unmatched}")
