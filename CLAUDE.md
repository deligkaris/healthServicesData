# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

PySpark function library for processing CMS (Centers for Medicare & Medicaid Services) Medicare claims data and integrating it with 20+ external health/socioeconomic datasets (AHA, Census ACS, SDOH, NPI, ACGME, ADI, etc.). Pure Python, no build system or CI/CD -- this is a library of functions imported into analysis projects.

## Dependencies

- PySpark (pyspark.sql.functions, pyspark.sql.types, pyspark.sql.window)
- Python standard library only otherwise (urllib, json, re, itertools, functools)
- No requirements.txt or package manager -- PySpark must be available in the runtime environment

## Architecture

### Data Flow

```
Raw files (20+ sources) 
  -> utilities.get_filenames() / read_data() / get_data()
  -> utilities.prep_*() standardizes each source
  -> cms.schemas provides PySpark StructType schemas for loading
  -> cms.longToShortXW converts long CMS field names to short names
  -> Processing modules (base, mbsf, revenue, line, claims, comorbidities, stays, transfers)
  -> Enriched PySpark DataFrames
```

### Key Modules

- **utilities.py** -- Global constants (yearMin/yearMax, FIPS codes, leap year maps), data file path mappings (`get_filenames()`), data loading (`read_data()`, `get_data()`), and `prep_*()` functions that standardize each external data source
- **cms/base.py** -- Core claim processing: admission/discharge date enrichment, diagnosis/procedure aggregations, day-of-year calculations, prior year lookups. Days at home take the claims dict (`get_cms_data`'s or `get_lookups`') and build the home health periods of care from the visit lines themselves (`get_hhaPeriods`), the hha claims getting no `ADMSN_DT` (their `HHSTRTDT`, the start of care, is empty from 2020).
- **cms/schemas.py** -- Static PySpark StructType schema definitions for all claim types (IP, OP, SNF, HHA, Hospice, Carrier) supporting CMS versions J and K
- **cms/longToShortXW.py** -- Static dictionaries mapping long CMS field names to short names
- **cms/mbsf.py** -- Medicare Beneficiary Summary File: enrollment tracking, death date processing, residency, demographics
- **cms/comorbidities.py** -- ICD-10 code mappings for comorbidity flags (Glasheen2019, Quan2005)
- **cms/transfers.py** -- Patient transfer analysis: linking related claims, temporal matching, provider-to-provider patterns
- **cms/stays.py** -- Provider-level aggregations (stroke volume, capabilities, treatment metrics)
- **cms/line.py** -- Line-level claim processing: HCPCS codes, PCP identification, provider specialty
- **cms/revenue.py** -- Revenue center flags: ICU, ED, MRI, CT with claim-level vs line-level aggregation
- **cms/claims.py** -- Joins base claims with summarized revenue/line data

### ICD-10 code tables

`codes/icd10cm.csv` and `codes/icd10pcs.csv` hold every valid ICD-10-CM (diagnosis) and ICD-10-PCS (procedure) code of FY2016-FY2027 (ICD-10-PCS to FY2026 until its FY2027 file is added), with the fiscal years it was valid in and its long title, from CMS's order files. The years are ranges (`2016-2018`), left open (`2016-`) when the code is valid in the table's newest fiscal year, the last one `scripts/06_icd10_codes.py` lists (FY2027 for CM, FY2026 for PCS): `2016-` is valid through that year, not necessarily today. Check a code list against them rather than against a paper: a code in no year can never match a claim, and a code valid only in some years (eg `5A15223`, ECMO until FY2018) marks the claims of those years only. Each October add the new fiscal year's CMS urls to the script and rerun; the diff of the csv files is then what CMS changed that year.

`codes/library_codes.csv` is the inventory of every ICD-10 code the library matches claims on (file, function, list, exact or prefix, years, title), read off the source by `scripts/07_library_codes.py`. Rerun it after changing a code list (`tests/cms/test_code_lists.py` fails until it is current); the diff then shows the change with its titles. Write a new list as a tuple named `...PrcdrCodes` or `...DgnsCodes`, the form the script reads best.

`codes/library_hcpcs.csv` is the same inventory for the HCPCS codes (CPT codes included) the library matches lines on (file, function, list, exact or range or prefix, code, years, status), with the calendar years each code is in CMS's Physician Fee Schedule relative value files and its status there (`A` active, `I` not valid for Medicare, `C` priced by the contractor): a code deleted on a January 1 (`99201` in 2021) matches no line from then on. The relative value files hold the AMA's CPT descriptors, so they stay outside the repo and the csv carries no description: `scripts/09_hcpcs_codes.py --rvu FOLDER` reads them from a folder (its docstring has the cms.gov page; `codes/hcpcs_sources.csv` lists the files read, 2016-2026). Rerun it after changing an HCPCS list (`tests/cms/test_hcpcs_codes.py` fails until it is current) and each January with the new year's file. The files are the physician fee schedule's: a code on an outpatient revenue line (`revenue.add_echo`) is checked against them too, not against the outpatient payment system's.

### Reference documents

`references/` lists the public documents the definitions rest on, and on a machine where `scripts/08_references.py` ran also holds them: the CMS manuals (Claims Processing, Benefit Policy), the CCW codebooks and technical guidance, the ICD-10 coding guidelines of each fiscal year, measure specifications, the DUA and cell size suppression policy, reporting guidelines, and the documentation of the external datasets. `references/README.md` is the index, with the functions citing each source. Before writing or changing a definition, search `references/text/` (the plain text of each document, a `===== page N =====` line before each page of a pdf) rather than recalling the rule, and cite the document, its revision, section and page in the docstring, as `line.add_telehealth` does. `references/documents/` has the files as published. Neither folder is in git (`.gitignore`): the repo carries the list, the manifest (revision, dates and sha256 of each file downloaded) and the index, and `python scripts/08_references.py` downloads the documents on a new clone, saying which are no longer the file the manifest records.

`references/sources.csv` is the hand-written list (id, group, title, publisher, url, license, also, note) and `scripts/08_references.py` downloads it: add a row and run the script; `--update` downloads again and prints what changed (CMS revises its manuals in place; the text before is overwritten, copy it first to compare); `--index` rewrites the index after a citation was added to the code. Every url in the code must be in `sources.csv` (`tests/cms/test_references.py` fails until it is, and until the index is current). Only `public-domain` (US government) and `cc-by` sources are downloaded, a copyrighted one is listed as `link`. A site that refuses the script (ahrq.gov, hhs.gov) is saved with a browser and taken with `--add ID FILE`.

## Column Naming Conventions

Raw CMS columns keep their CMS Field Short Name, which is always UPPERCASE (`REV_CNTR`, `HCPCS_CD`, `DSYSRTKY` -- every one of the ~1000 fields in `cms/schemas.py`). Every column this codebase adds starts with a LOWERCASE character (`ed`, `icu`, `ishStroke`, `providerAnnualVolume`).

The case is therefore what distinguishes a raw CMS field from an enricher-added one, and code may rely on it to select "the columns we added" by regex rather than by a hand-maintained list (see `revenue.get_revenue_summary` / `line.get_line_summary`). Do not add a column whose name starts with an uppercase letter.

The one exception: the date components derived from a CMS date field keep that field's uppercase name as their prefix (`THRU_DT_YEAR`, `ADMSN_DT_DAY`, `DEATH_DT_MONTH`, ... -- see `base.add_admission_date_info`), because they belong to the raw field rather than being a new measure. They are uppercase precisely so that the lowercase-means-ours rule keeps working: anything selecting "our" columns wants the flags and aggregations, not the date parts.

## Function Naming Conventions

Function names encode their behavior:

- **`add_x(df)`** -- adds exactly 1 column named `x`
- **`add_x_info(df)`** -- adds multiple columns (use `printSchema()` to see what was added)
- **`get_x()`** -- returns `x` without modifying input DataFrames
- **`add_x(df, inClaim=True/False)`** -- revenue/line functions: `inClaim=True` adds both `x` and `xInClaim` columns; `inClaim=False` adds only `x`
- **Complex names like `add_pcpHomeEmService`** -- imply AND condition (pcp AND home E/M service)

### Single vs Multiple DataFrame Arguments

- **One DF arg** -> uses `withColumn()` (no shuffle, lighter computation)
- **Multiple DF args** -> uses `join()` (requires shuffle, heavier computation)

Example: `add_death_date_info(mbsfDF)` enriches in-place; `add_death_date_info(baseDF, mbsfDF)` joins mbsfDF data onto baseDF.

## Window Function Patterns

- Provider-level: `Window.partitionBy(["ORGNPINM","THRU_DT_YEAR"])`
- Claim-level: `Window.partitionBy(["DSYSRTKY","CLAIMNO","THRU_DT"])`

## Tests

- `tests/cms/` -- unit tests on synthetic rows, run locally with `pytest` (Spark 3.5 defaults, see `tests/conftest.py`)
- `tests/cms/test_end_to_end.py` -- the whole chain, `get_data` to `get_transfers`, on invented files that `tests/cms/synthetic.py` writes to a temporary folder (no real data needed), checked against answers worked out by hand from its small cohort. Its external files are made from `utilities.get_filenames`, so a new source needs an entry there
- `tests/cms/test_invariants.py` -- properties that must hold for any input: the same output whatever the row order and partitioning (`in_every_order`, on inputs with ties built in). `test_end_to_end.py` checks the whole chain the same way (a second run on the files shuffled), and that enrichers keep every row and raw value and each `add_x` adds exactly `x`. Known failures are strict xfails that name the code
- `tests/cms/test_code_lists.py` -- the library's ICD-10 code lists against `codes/`: a code in no fiscal year, a diagnosis code in a procedure list (or the reverse), a prefix matching nothing, and a code valid in some years only, which fails until acknowledged in the test with the reason it is right (a code CMS added is fine; one that replaced another needs the other in the list too). Also that `codes/library_codes.csv` is current and that no string shaped like a code sits outside the lists the script reads. Quan2005 is not checked (written for WHO ICD-10). The HCUP procedure classes `base.add_majorDiagnosticOrTherapeuticOrProcedures` reads from a file at OSC are checked by the data test `tests/data/test_procedure_classes.py`: classes 1 to 4 as the function compares them, every code a valid ICD-10-PCS code, every code of the claim years and of the ip and op claims classed
- `tests/cms/test_hcpcs_codes.py` -- the library's HCPCS code lists against `codes/library_hcpcs.csv`: a code in no relative value file, a code not active (status `A`) in every calendar year 2016-2026, which fails until acknowledged in the test with the reason it is right, a comparison with an HCPCS column in a form `scripts/09_hcpcs_codes.py` does not read, and that the csv covers the lists as written (a code or range added or taken out fails until the script is rerun). No Spark, no relative value files. At OSC the data test `test_cms_values.test_hcpcs_codes_by_year` counts each code's lines by through year and reports, without failing, a code with no line in a year the csv lists it and a code with lines in a year it does not (an old code on a claim ending in the year its replacement started)
- `tests/cms/test_references.py` -- `references/` against `references/sources.csv`: every url the code cites is listed, the index is current, no document or text is tracked by git, and the files on this machine are the ones `manifest.csv` records (sha256) each with its text and its pages marked (nothing to check on a clone without the documents), none listed as `link` or over 50 MB. No download, no Spark
- `tests/data/test_regression.py` -- regression snapshot, run at OSC with the data tests: aggregates of every column of every output of `tests/chain.py` (the chain the end-to-end test also runs) by year, on the beneficiary sample, saved under `--snapshot-path` (never in the repo or git) and compared with the snapshot before (`tests/data/snapshots.py`). It reports what changed and does not fail on it; the printed report hides counts below 11, two counts that differ by less than 11 and every min and max, and so does the full list of changes it writes to the job folder (`<name>_vs_<baseline>_masked.csv`); the unmasked comparison stays beside the snapshots, at OSC
- `tests/data/test_benchmarks.py` -- the library against figures CMS publishes, at OSC with the data tests: the Medicare Geographic Variation PUF by state (an extract in `tests/data/benchmarks/`, rebuilt by `scripts/05_geographic_variation.py`), the July MA penetration by county, the hospitals of the POS file (and, recorded only, those with no ip claim by when they began, whether terminated now and whether they billed op claims). The Geographic Variation comparisons use CMS's Original Medicare definition rebuilt from the mbsf (`tests/data/benchmarks.add_cmsOm`), not the library's `ffs`, whose overlap with it is recorded apart. Bands in `thresholds.benchmarkBands`
- `tests/mutation.py` -- mutation testing: makes one small change at a time to a module (a comparison, a condition, a number, a code list, including those in the condition strings run with `eval`, a window key, a join), runs the module's tests on it in a copy of the repo (`tests/cms/test_<module>.py`, then every other file that calls the module's functions, and for stays and transfers their invariant test, `mutation.otherTests`), and reports the changes no test catches. `test_end_to_end.py` is not run, so a change only it would catch is reported too. Every module of `mutation.allModules` by default, about 2850 mutants, or `python tests/mutation.py cms/revenue.py --workers 2`; the report is rewritten after every mutant. At OSC from the data-test job, set by environment variables as `subspark` passes no options to the script: `RUN_MUTATION=1 MUTATION_WORKERS=16 subspark run.py ...`, after the data tests and the unit tests (`tests/cms`), which always run (the unit tests and mutation in a python of their own with a local Spark, see `tests/data/run.py`)
- Coverage -- `pytest tests/cms --cov --cov-report=term-missing --cov-report=html` (needs `pytest-cov`, settings in `.coveragerc`). A line counts as covered once its Spark `Column` is built, tested or not, so "uncovered" means untested but "covered" only means it ran
- `tests/data/` -- checks of the real CMS and external datasets against what the code assumes (unique join keys, columns present every year, key formats, match rates, row counts kept by the joins). Each loaded file's row count is checked against CMS's File Transfer Summary (`--fts-path`, default `<--cms-path>/FTS`; skipped when it is missing), and the checks that read only the column names run on every file on disk from 2015, the last J format year, whatever `--years` loads. Skipped unless `--run-data`; run at OSC from a batch job with `python tests/data/run.py --years YEARI YEARF [pytest options]`. The rates they measure print as a table at the end, a count from 1 to 10 as `<11` (run.log leaves OSC, as the regression report's masked copy does); their floors and the known exceptions live in `tests/data/thresholds.py`
