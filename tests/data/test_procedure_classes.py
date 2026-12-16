'''The HCUP Procedure Classes Refined file (get_data's procedureClasses) that base.add_majorDiagnosticOrTherapeuticOrProcedures
reads, against CMS's ICD-10-PCS codes (codes/icd10pcs.csv) and the procedure codes of the claims: a code the file lacks,
or whose class is not written as the function compares it, is never a major procedure, and its claim gets 0. The data
side of tests/cms/test_code_lists.py, which cannot read the file.'''
import importlib.util
from pathlib import Path

import pytest
import pyspark.sql.functions as F

import cms.base as baseF
from utilities import icd10Day
from tests.data.checks import check_rates, examplesShown

repoRoot = Path(__file__).parents[2]
#HCUP's classes: 1 minor diagnostic, 2 minor therapeutic, 3 major diagnostic, 4 major therapeutic
classes = {"1", "2", "3", "4"}
prcdrCols = [f"ICD_PRCDR_CD{x}" for x in range(1, 26)]

def get_pcs_table():
    '''({code: fiscal years it is valid in}, the newest fiscal year) of codes/icd10pcs.csv, read as
    scripts/07_library_codes.py reads it.'''
    spec = importlib.util.spec_from_file_location("library_codes", repoRoot / "scripts" / "07_library_codes.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    (years, _, newest) = module.get_tables()["pcs"]
    return years, newest

@pytest.fixture(scope="module")
def pcsTable():
    return get_pcs_table()

@pytest.fixture(scope="module")
def classOfCode(externalData):
    '''{code: class as text} of the file as get_data loads it.'''
    df = externalData["procedureClasses"]
    return {r[0]: r[1] for r in df.select("ICD-10-PCS-CODE", F.col("PROCEDURE-CLASS").cast("string")).collect()}

def test_the_classes_are_1_to_4(classOfCode):
    #get_data reads the class as text, which the function's isin([3, 4]) compares as text: a "3.0" or " 3" is never major
    found = set(classOfCode.values())
    assert found <= classes and {"3", "4"} <= found, f"procedureClasses: classes {sorted(found, key=str)}, not 1 to 4"

def test_the_flag_follows_the_classes(spark, externalData):
    #every code of the file on a claim of its own, through the function: 1 exactly for the classes 3 and 4
    classesDF = externalData["procedureClasses"]
    df = classesDF.select("ICD-10-PCS-CODE", F.trim(F.col("PROCEDURE-CLASS").cast("string")).alias("class"),
                          F.array("ICD-10-PCS-CODE").alias("prcdrCodeAll"))
    out = baseF.add_majorDiagnosticOrTherapeuticOrProcedures(df, classesDF, spark)
    wrong = out.filter(F.col("majorDiagnosticOrTherapeuticOrProcedures") != F.col("class").isin("3", "4").cast("int"))
    examples = [tuple(r) for r in wrong.select("ICD-10-PCS-CODE", "class").limit(examplesShown).collect()]
    assert not examples, f"majorDiagnosticOrTherapeuticOrProcedures not 1 exactly for classes 3 and 4, eg {examples}"

def test_every_code_is_a_pcs_code(classOfCode, pcsTable):
    (years, newest) = pcsTable
    unknown = sorted(code for code in classOfCode if code not in years)
    assert not unknown, (f"procedureClasses: {len(unknown)} codes in no fiscal year of codes/icd10pcs.csv (FY2016-"
                         f"FY{newest}), eg {unknown[:examplesShown]}; a code of a newer fiscal year needs it added to "
                         f"scripts/06_icd10_codes.py")

def test_every_pcs_code_of_the_claim_years_has_a_class(classOfCode, pcsTable, yearList):
    #a claim of year Y falls in fiscal year Y (January to September) or Y+1 (October to December)
    (years, newest) = pcsTable
    fiscalYears = set(range(max(yearList[0], 2016), min(yearList[-1] + 1, newest) + 1))
    missing = {}
    for code in set(years) - set(classOfCode):
        for fy in years[code] & fiscalYears:
            missing.setdefault(fy, []).append(code)
    counts = {fy: f"{len(codes)}, eg {sorted(codes)[:examplesShown]}" for fy, codes in sorted(missing.items())}
    assert not missing, f"procedureClasses lacks valid ICD-10-PCS codes, never major on a claim, by fiscal year: {counts}"

@pytest.mark.parametrize("part", ["ipBase", "opBase"])
def test_claim_procedure_codes_have_a_class(cmsRaw, externalData, pcsTable, metricsTable, part):
    #the share of the claims' procedure codes the file classes, by year; a valid code it lacks fails, a code valid in no
    #fiscal year (eg truncated, see thresholds.icdFormatExceptions) is the claim's problem, not the file's
    (years, _) = pcsTable
    codes = (cmsRaw[part].filter(F.col("THRU_DT_DAY") >= icd10Day)
             .select("THRU_DT_YEAR", F.explode(F.array(*prcdrCols)).alias("code"))
             .dropna())
    classed = (externalData["procedureClasses"].select(F.col("ICD-10-PCS-CODE").alias("code")).distinct()
               .withColumn("classed", F.lit(1)))
    joined = codes.join(F.broadcast(classed), on="code", how="left_outer")
    rates = {r[0]: r[1] for r in joined.groupBy("THRU_DT_YEAR").agg(F.avg(F.coalesce("classed", F.lit(0)))).collect()}
    check_rates(metricsTable, "procedure codes classed", part, rates)
    unclassed = {r["code"]: r["count"] for r in joined.filter(F.col("classed").isNull()).groupBy("code").count().collect()}
    metricsTable.add("procedure codes no class", f"{part} not ICD-10-PCS", None,
                     sum(n for code, n in unclassed.items() if code not in years))
    valid = sorted(((code, n) for code, n in unclassed.items() if code in years), key=lambda x: -x[1])
    assert not valid, (f"{part}: {len(valid)} valid ICD-10-PCS codes on the claims without a class, never major; "
                       f"(code, times on the claims) eg {valid[:examplesShown]}")
