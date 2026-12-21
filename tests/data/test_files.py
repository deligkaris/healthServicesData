'''The CMS files against cms/schemas.py and cms/longToShortXW.py: what read_data would silently drop, null or truncate.'''
import os
import re

import pytest
import pyspark.sql.functions as F
from pyspark.sql.types import NumericType, StringType

import cms.utilities as cmsUtilitiesF
from cms.schemas import schemas
from cms.longToShortXW import longToShortXW
from tests.data.checks import get_counts
from tests.data.thresholds import (castLossAllowed, castLossAllowedValues, columnsMissingSomeYears, ftsRowCountMismatch,
                                   ftsRowCountTolerance, storedAsNumber)

#the DUAL_01-DUAL_12 values mbsf.add_medicaidEver counts as a dual month
dualCodes = (1, 2, 3, 4, 5, 6, 8)

#the widths pad_zeros left-pads to; lpad also cuts a longer value down to them
padWidths = {"STATE_CD": 2, "CNTY_CD": 3, "PRSTATE": 2, **{f"STATE_CNTY_FIPS_CD_{m:02d}": 5 for m in range(1, 13)}}

def read_named(spark, claimTypePart, path):
    '''The file as stored, with the short column names read_and_prep_dataframe gives it.'''
    df = spark.read.parquet(path)
    if "DESY_SORT_KEY" in df.columns:
        (claimType, claimPart) = cmsUtilitiesF.get_claimType_claimPart(claimTypePart)
        df = cmsUtilitiesF.enforce_short_names(df, claimType=claimType, claimPart=claimPart)
    return df

def test_file_has_rows(spark, cmsFile):
    (claimTypePart, year, path) = cmsFile
    assert os.path.exists(path), f"{path} missing"
    assert spark.read.parquet(path).head(1), f"{path} has no rows"

def test_rows_match_the_fts(spark, cmsFile, ftsRowCounts):
    #CMS's File Transfer Summary gives each file's row count as delivered: a file that lost or gained rows on the way to
    #parquet differs (02-write-parquet.ipynb found three of 2015 off); count() reads the parquet footers
    (claimTypePart, year, path) = cmsFile
    key = (re.sub(r"_\d{4}$", "", os.path.basename(path.rstrip("/")).removesuffix(".parquet")).lower(), year)
    assert key in ftsRowCounts, f"{path}: no File Transfer Summary for {key}, eg of those found: {sorted(ftsRowCounts)[:5]}"
    (expected, rows) = (ftsRowCounts[key], spark.read.parquet(path).count())
    allowed = expected * ftsRowCountTolerance if (claimTypePart, year) in ftsRowCountMismatch else 0
    assert abs(rows - expected) <= allowed, (f"{claimTypePart} {year}: {rows} rows, the File Transfer Summary {expected} "
                                             f"({(rows - expected) / max(expected, 1):+.4%})")

#the column checks read only the parquet footers, so they run on every file from 2016 on (cmsFileOnDisk, conftest.py),
#whatever --years loads; the J format files of 2015 are left out while no analysis loads them

def test_long_names_have_a_crosswalk(spark, cmsFileOnDisk):
    (claimTypePart, year, path) = cmsFileOnDisk
    columns = spark.read.parquet(path).columns
    if "DESY_SORT_KEY" not in columns:
        return
    assert claimTypePart in longToShortXW, f"{claimTypePart} {year} has long names, longToShortXW has no {claimTypePart}"
    unmapped = sorted(set(columns) - set(longToShortXW[claimTypePart]))
    assert not unmapped, f"{claimTypePart} {year}: {len(unmapped)} long names not in longToShortXW, eg {unmapped[:5]}"

def test_columns_are_in_schema(spark, cmsFileOnDisk):
    #enforce_schema keeps only the schema's columns, so any other column is dropped without a word; after
    #rename_long_names, as read_and_prep_dataframe reads it (carLine's LINE_NUM of 2018-2019 is CLM_LN)
    (claimTypePart, year, path) = cmsFileOnDisk
    (claimType, claimPart) = cmsUtilitiesF.get_claimType_claimPart(claimTypePart)
    named = cmsUtilitiesF.rename_long_names(read_named(spark, claimTypePart, path), claimType, claimPart)
    extra = sorted(set(named.columns) - set(schemas[claimTypePart].fieldNames()))
    assert not extra, f"{claimTypePart} {year}: {len(extra)} columns not in schemas, dropped on read: {extra[:10]}"

def test_columns_present_every_year(spark, claimTypePartOnDisk):
    #unionByName(allowMissingColumns=True) fills a column a year's file lacks with nulls, for every claim of that year;
    #over every year on disk, so a column some K format years lack shows too
    (claimTypePart, paths) = claimTypePartOnDisk
    if len(paths) < 2:
        pytest.skip("one year on disk")
    schemaColumns = set(schemas[claimTypePart].fieldNames())
    columns = {path: set(read_named(spark, claimTypePart, path).columns) & schemaColumns for path in paths}
    allColumns = set.union(*columns.values())
    allowed = columnsMissingSomeYears.get(claimTypePart, set())
    missing = {path.rsplit("/", 1)[-1]: sorted(allColumns - cols - allowed) for path, cols in columns.items()}
    missing = {k: v for k, v in missing.items() if v}
    assert not missing, f"{claimTypePart}: columns missing from some years, all null there: {missing}"

def test_no_value_lost_when_typed(spark, cmsFile):
    #with ANSI off a value that does not cast becomes null (eg an NPI over 2^31-1 cast to IntegerType)
    (claimTypePart, year, path) = cmsFile
    (claimType, claimPart) = cmsUtilitiesF.get_claimType_claimPart(claimTypePart)
    named = read_named(spark, claimTypePart, path)
    stored = named.select("*", *[F.col(c).alias(f"stored{c}") for c in named.columns])
    prepped = cmsUtilitiesF.fix_year(cmsUtilitiesF.pad_zeros(stored, claimType, claimPart), claimType, claimPart)
    fields = [f for f in schemas[claimTypePart].fields if f.name in named.columns]
    #typed as enforce_schema types them, so a date stored as a date (the snf files of 2019) is not lost, and less the
    #values thresholds.castLossAllowedValues lets turn null
    allowedValues = castLossAllowedValues.get(claimTypePart, {})
    def lost_value(f):
        lost = F.col(f"stored{f.name}").isNotNull() & cmsUtilitiesF.get_typed_column(prepped, f).isNull()
        values = allowedValues.get(f.name)
        return (lost & ~F.col(f"stored{f.name}").cast("string").isin(*values)) if values else lost
    failing = {f.name: lost_value(f) for f in fields}
    lost = get_counts(prepped, failing)
    allowed = castLossAllowed.get((claimTypePart, year), {})
    lost = {c: n for c, n in lost.items() if n > allowed.get(c, 0)}
    if not lost:
        return
    #the type the file stores each column as, and the smallest and largest of its values that fail, which show the
    #format the file uses; one more pass, taken only on a failure
    row = prepped.agg(*[agg(F.when(failing[c], F.col(f"stored{c}"))).alias(f"{name}{c}")
                        for c in lost for (name, agg) in [("min", F.min), ("max", F.max)]]).first()
    formats = {c: (named.schema[c].dataType.simpleString(), row[f"min{c}"], row[f"max{c}"]) for c in lost}
    assert not lost, (f"{claimTypePart} {year}: rows that turn null when typed: {lost}; "
                      f"stored as (type, smallest, largest failing value): {formats}")

def test_dual_values(spark, cmsFile, metricsTable):
    #DUAL_01-DUAL_12 are typed int, so a stored value with a letter or symbol in it turns null (spaces and decimals do
    #not), and mbsf.add_medicaidEver reads that month as not dual. Every value the file holds, pooled over the months,
    #goes into the metrics table: the numbers by their value, the ones lost to the cast as stored, each with its
    #beneficiary months and the share of them with the state buy-in (BUYIN A, B or C), which the dual codes mostly
    #have. The test fails on a lost value whose digits are a dual code (eg Q02), a dual month the cast drops
    (claimTypePart, year, path) = cmsFile
    if claimTypePart != "mbsf":
        return
    named = read_named(spark, claimTypePart, path)
    months = [m for m in range(1, 13) if f"DUAL_{m:02d}" in named.columns and f"BUYIN{m}" in named.columns]
    monthly = (named.select(F.explode(F.array(*[F.struct(F.col(f"DUAL_{m:02d}").cast("string").alias("dual"),
                                                         F.col(f"BUYIN{m}").cast("string").alias("buyin"))
                                                for m in months])).alias("month"))
                    .select("month.*"))
    typed = F.col("dual").cast("int")
    rows = (monthly.groupBy(F.coalesce(typed.cast("string"), F.col("dual")).alias("value"),
                            (F.col("dual").isNotNull() & typed.isNull()).alias("lost"))
                   .agg(F.count("*").alias("months"),
                        F.avg(F.col("buyin").isin("A", "B", "C").cast("int")).alias("buyIn"))
                   .collect())
    for r in sorted(rows, key=lambda r: (r["lost"], str(r["value"]))):
        key = f"{r['value']!r}{' lost' if r['lost'] else ''}"
        metricsTable.add("DUAL value months", key, year, r["months"])
        metricsTable.add("DUAL value buy-in share", key, year, r["buyIn"])
    lost = {r["value"]: r["months"] for r in rows if r["lost"]}
    hidden = {v: n for v, n in lost.items() if re.sub(r"\D", "", v) and int(re.sub(r"\D", "", v)) in dualCodes}
    assert not hidden, f"mbsf {year}: DUAL values lost when typed that hold a dual code (value: months): {hidden}"

def test_padded_codes_fit_their_width(spark, cmsFile):
    (claimTypePart, year, path) = cmsFile
    named = read_named(spark, claimTypePart, path)
    cols = [c for c in padWidths if c in named.columns]
    if not cols:
        return
    #pad_zeros casts to int first, so a value is cut when its digits outnumber the width
    cut = get_counts(named, {c: F.length(F.col(c).cast("int").cast("string")) > padWidths[c] for c in cols})
    cut = {c: n for c, n in cut.items() if n}
    assert not cut, f"{claimTypePart} {year}: values longer than pad_zeros keeps: {cut}"

def test_text_columns_stored_as_text(spark, cmsFileOnDisk):
    #a column the schemas read as text keeps a leading 0 (PROVIDER's 077166, PLCSRVC's 02) only if the file stores it as
    #text: one stored as a number reads as 77166 or 2, or 2.0 for a float, and no value turns null, so
    #test_no_value_lost_when_typed does not see it. The columns pad_zeros pads come out of it as text, as they do in
    #read_and_prep_dataframe (test_provider_keeps_leading_zero and the pad width test check them). Only the footer is read
    (claimTypePart, year, path) = cmsFileOnDisk
    (claimType, claimPart) = cmsUtilitiesF.get_claimType_claimPart(claimTypePart)
    named = cmsUtilitiesF.rename_long_names(read_named(spark, claimTypePart, path), claimType, claimPart)
    named = cmsUtilitiesF.pad_zeros(named, claimType=claimType, claimPart=claimPart)
    text = [f.name for f in schemas[claimTypePart].fields if isinstance(f.dataType, StringType) and f.name in named.columns]
    asNumber = {c: named.schema[c].dataType.simpleString() for c in text
                if isinstance(named.schema[c].dataType, NumericType)
                and year not in storedAsNumber.get((claimTypePart, c), set())}
    assert not asNumber, f"{claimTypePart} {year}: read as text but stored as a number (column: type): {asNumber}"

def test_rows_belong_to_the_file_year(spark, cmsFile):
    #get_firstObservableDay and the year-keyed joins assume a year's file holds that through/reference year only
    (claimTypePart, year, path) = cmsFile
    df = cmsUtilitiesF.read_and_prep_dataframe(path, claimTypePart, spark)
    yearCol = F.col("RFRNC_YR") if claimTypePart == "mbsf" else F.substring(F.col("THRU_DT").cast("string"), 1, 4).cast("int")
    counts = get_counts(df, {"otherYear": yearCol != year, "noYear": yearCol.isNull()})
    assert counts == {"otherYear": 0, "noYear": 0}, f"{claimTypePart} {year}: {counts}"

def test_beneficiary_id_present(cmsRaw, claimTypePart):
    #the files from 2015 and earlier began with several all-zero DSYSRTKY rows (see the notes in cms/mbsf.py)
    counts = get_counts(cmsRaw[claimTypePart], {"null": F.col("DSYSRTKY").isNull(), "zero": F.col("DSYSRTKY") == 0})
    assert counts == {"null": 0, "zero": 0}, f"{claimTypePart}: DSYSRTKY {counts}"
