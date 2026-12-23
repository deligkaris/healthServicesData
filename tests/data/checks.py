'''Helpers the data tests share: each measures one property of a dataframe and returns numbers plus a few examples,
so a failure message fits on one line.'''
import csv
import importlib.util
import os
import re
from pathlib import Path

import pyspark.sql.functions as F

from tests.data.thresholds import get_floor

examplesShown = 5
repoRoot = Path(__file__).resolve().parents[2]

class Metrics:
    '''The rates the data tests measure, printed as one table at the end of the run (see conftest.py) so the floors
    in thresholds.py can be set from a run.'''
    def __init__(self):
        self.rows = []

    def add(self, check, key, year, value, floor=None):
        self.rows.append((check, key, year, value, floor))
        return value

def get_fts_row_counts(folder):
    '''{(file name less its year, year): rows} of CMS's File Transfer Summaries in folder, eg ("hha_claimsk", 2019), and
    ("mbsf", 2019) for the mbsf, whose second name part is lds: the number ending the line that holds "Exact File
    Quantity (Rows):". A .fts file without that line is left out.'''
    counts = {}
    for name in os.listdir(folder):
        #.fts or .FTS, as the folder's own name is FTS at OSC
        match = re.fullmatch(r"([A-Za-z]+)_([A-Za-z]+)_(.*)_(\d{4})\.fts", name, re.IGNORECASE)
        if not match:
            continue
        (kind, part, _, year) = match.groups()
        key = kind.lower() if part.lower() == "lds" else f"{kind}_{part}".lower()
        with open(os.path.join(folder, name), encoding="latin-1") as f:
            rows = [line.split()[-1].replace(",", "") for line in f if "Exact File Quantity (Rows):" in line]
        if rows:
            counts[(key, int(year))] = int(rows[0])
    return counts

def get_duplicate_keys(df, keys):
    '''Returns how many key values sit on more than one row of df, and a few of them.'''
    duplicates = df.groupBy(*keys).count().filter(F.col("count") > 1)
    number = duplicates.count()
    examples = [tuple(r[k] for k in keys) for r in duplicates.limit(examplesShown).collect()] if number else []
    return number, examples

def get_match_rate(df, keys, refDF, refKeys, byCol):
    '''Returns {byCol value: share of the df rows with a non-null key whose key is in refDF}.'''
    ref = (refDF.select(*[F.col(r).alias(k) for k, r in zip(keys, refKeys)])
                .dropna()
                .distinct()
                .withColumn("matchedInRef", F.lit(1)))
    rows = (df.select(byCol, *keys)
              .dropna(subset=keys)
              .join(ref, on=keys, how="left_outer")
              .groupBy(byCol)
              .agg(F.avg(F.coalesce(F.col("matchedInRef"), F.lit(0))).alias("rate"))
              .collect())
    return {r[byCol]: r["rate"] for r in rows}

def get_filled_rate(df, keyCol, valueCol, byCol):
    '''Returns {byCol value: share of the rows with a non-null keyCol that also have a non-null valueCol}, ie the
    match rate of a left join that brought valueCol in on keyCol.'''
    rows = (df.filter(F.col(keyCol).isNotNull())
              .groupBy(byCol)
              .agg(F.avg(F.col(valueCol).isNotNull().cast("int")).alias("rate"))
              .collect())
    return {r[byCol]: r["rate"] for r in rows}

def get_null_rates(df, cols, byCol):
    '''Returns {byCol value: {column: share of null rows}}.'''
    rows = df.groupBy(byCol).agg(*[F.avg(F.col(c).isNull().cast("int")).alias(c) for c in cols]).collect()
    return {r[byCol]: {c: r[c] for c in cols} for r in rows}

def get_counts(df, conditions):
    '''Returns {name: rows of df where the condition is true} for a dict of named boolean columns, in one pass.'''
    row = df.agg(*[F.sum(F.coalesce(c, F.lit(False)).cast("int")).alias(name) for name, c in conditions.items()]).first()
    return {name: (row[name] or 0) for name in conditions}

def get_examples(df, condition, cols):
    '''Returns a few rows of df (cols only) where the condition is true.'''
    return [tuple(r) for r in df.filter(condition).select(*cols).limit(examplesShown).collect()]

def add_band_shares(metrics, check, df, bands):
    '''Records by year the share of df's claims in each band, {label: condition}; the conditions exclude each other
    and cover every claim, a null condition counting as false.'''
    rows = (df.groupBy("THRU_DT_YEAR")
              .agg(*[F.avg(F.coalesce(c, F.lit(False)).cast("int")).alias(label) for label, c in bands.items()])
              .collect())
    for r in sorted(rows, key=lambda r: str(r["THRU_DT_YEAR"])):
        for label in bands:
            metrics.add(check, label, r["THRU_DT_YEAR"], r[label])

def check_rates(metrics, check, key, rates):
    '''Records {year: rate} in metrics and fails on a rate below the floor thresholds.py sets for (check, key).'''
    floor = get_floor(check, key)
    for year, rate in rates.items():
        metrics.add(check, key, year, rate, floor)
    #a rate of None (eg every claim of a year with no through date, the snf files of 2019 once) fails, it does not crash
    low = {year: (None if rate is None else round(rate, 4)) for year, rate in rates.items() if rate is None or rate < floor}
    assert not low, f"{check} {key}: {low} below the floor {floor}"

def check_band(metrics, check, key, values, band):
    '''Records the lowest and highest of values ({(year, label): value}, None for no data) by year in metrics and returns
    a failure message for the values outside band (low, high), None if there are none.'''
    values = {k: v for k, v in values.items() if v is not None}
    for year in sorted({year for (year, _) in values}):
        inYear = [v for (y, _), v in values.items() if y == year]
        metrics.add(check, f"{key} lowest", year, min(inYear))
        metrics.add(check, f"{key} highest", year, max(inYear))
    #a label can be None (eg beneficiaries with no state), which does not sort with the others
    inOrder = sorted(values.items(), key=lambda item: (str(item[0][0]), str(item[0][1])))
    outside = [f"{year} {label} {value:.4g}" for (year, label), value in inOrder if not band[0] <= value <= band[1]]
    if not values:
        return f"{check} {key}: nothing to compare"
    if outside:
        return f"{check} {key}: {len(outside)} outside {band}, eg {outside[:examplesShown]}"
    return None

def get_part_shown(count, total):
    '''A count that is part of a printed total, as the metrics table may print it: "masked" when it or the rest of the
    total is from 1 to 10, since either gives the other.'''
    return "masked" if 1 <= count <= 10 or 1 <= total - count <= 10 else count

def read_hcpcs_inventory():
    '''(the rows of codes/library_hcpcs.csv, the first and the newest calendar year of the relative value files it was
    written from, codes/hcpcs_sources.csv).'''
    with open(repoRoot / "codes" / "library_hcpcs.csv", newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    with open(repoRoot / "codes" / "hcpcs_sources.csv", newline="", encoding="utf-8") as f:
        years = [int(row["year"]) for row in csv.DictReader(f)]
    return rows, min(years), max(years)

def get_hcpcs_years(rows, newest):
    '''{file: {code: the calendar years the inventory lists it in}} of the rows of codes/library_hcpcs.csv, the years
    read as scripts/07_library_codes.py reads them ("2016-2018;2021-" with newest 2026), none the empty set.'''
    spec = importlib.util.spec_from_file_location("library_codes", repoRoot / "scripts" / "07_library_codes.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    codeYears = {}
    for row in rows:
        years = set() if row["years"] == "none" else module.get_years(row["years"], newest)
        codeYears.setdefault(row["file"], {})[row["code"]] = years
    return codeYears

def get_hcpcs_findings(counts, codeYears, yearList):
    '''(absent, outside) of counts {(code, year): lines} against codeYears {code: its years}, in the years of
    yearList: absent the sorted (code, year) the inventory lists with no line, outside {(code, year): lines} of the
    codes with lines in a year it does not list them.'''
    absent = sorted((code, year) for code, years in codeYears.items() for year in yearList
                    if year in years and not counts.get((code, year)))
    outside = {(code, year): lines for (code, year), lines in counts.items()
               if lines and code in codeYears and year in yearList and year not in codeYears[code]}
    return absent, outside

def get_grouped_cells(counts, other=()):
    '''(cells, merged) of counts {name: rows} that add up to a printed total, as the metrics table may print them:
    the names of other, and the smallest cells while any cell left or their group is from 1 to 10 (one small cell alone
    would be given by the rest), are merged into the cell "other"; merged is the sorted names that went in. A total
    from 1 to 10 leaves one cell, which the table masks.'''
    cells = {name: rows for name, rows in counts.items() if name not in other and rows}
    merged = [name for name, rows in counts.items() if name in other and rows]
    group = sum(counts[name] for name in merged)
    small = lambda rows: 1 <= rows <= 10
    while cells and (small(group) or any(small(rows) for rows in cells.values())):
        name = min(cells, key=lambda n: (cells[n], n))
        group += cells.pop(name)
        merged.append(name)
    if merged:
        cells["other"] = group
    return cells, sorted(merged)
