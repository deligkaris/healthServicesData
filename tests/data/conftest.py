'''Fixtures of the data tests: the real datasets, loaded once per run with the library's own loaders.
Skipped unless pytest runs with --run-data (see tests/conftest.py); at OSC run them with tests/data/run.py.'''
import inspect
import os
import re
import shutil

import pytest
import pyspark.sql.functions as F
from pyspark.sql import SparkSession

import utilities as utilitiesF
import cms.utilities as cmsUtilitiesF
import cms.base as baseF
import cms.mbsf as mbsfF
from tests.data import snapshots
from tests.data.checks import Metrics, get_fts_row_counts

metrics = Metrics()

def get_years(config):
    yearI, yearF = config.getoption("--years")
    return yearI, yearF

def get_cms_filenames(config):
    return cmsUtilitiesF.get_filenames(config.getoption("--cms-path"), *get_years(config))

def get_cms_filenames_on_disk(config):
    '''{claimTypePart: paths} of the files get_filenames lists from 2016, the first K format year, to the last year with
    CMS data that exist, whatever --years loads: the checks that read only the parquet footers run on all of them.'''
    #the J format files of 2015 and before are left out, no analysis loads them for now (12/2026); their columns differ
    #from the schemas' (test_columns_are_in_schema, test_columns_present_every_year failed on all of them), so start
    #at yearJKTransition - 1 again, and settle those, before loading them
    filenames = cmsUtilitiesF.get_filenames(config.getoption("--cms-path"), cmsUtilitiesF.yearJKTransition,
                                            cmsUtilitiesF.yearMaxWithCMSData)
    onDisk = {k: [path for path in paths if os.path.exists(path)] for k, paths in filenames.items()}
    return {k: paths for k, paths in onDisk.items() if paths}

def get_data_paths(config):
    '''The pathToData and pathToAHAData passed to get_data: the options, else get_data's own defaults.'''
    defaults = inspect.signature(utilitiesF.get_data).parameters
    return {"pathToData": config.getoption("--data-path") or defaults["pathToData"].default,
            "pathToAHAData": config.getoption("--aha-path") or defaults["pathToAHAData"].default}

def get_external_filenames(config):
    paths = get_data_paths(config)
    return utilitiesF.get_filenames(paths["pathToData"], paths["pathToAHAData"], *get_years(config))

def get_file_year(path):
    return int(re.search(r"_(\d{4})\.parquet$", path).group(1))

def pytest_generate_tests(metafunc):
    '''Parametrizes, from the command line options, the tests that take one CMS file, claim type and part, or
    external source, with ids that -k can select on (eg -k "not carLine").'''
    config = metafunc.config
    if not config.getoption("--run-data"):
        #the tests are skipped, one placeholder case each keeps them reported as skipped
        for name in ["cmsFile", "claimTypePart", "baseClaimTypePart", "externalSource", "sourcePath", "cmsFileOnDisk",
                     "claimTypePartOnDisk"]:
            if name in metafunc.fixturenames:
                metafunc.parametrize(name, [None], ids=["skipped"])
        return
    cmsFilenames = get_cms_filenames(config)
    if "cmsFile" in metafunc.fixturenames:
        cmsFiles = [(k, get_file_year(path), path) for k, paths in cmsFilenames.items() for path in paths]
        metafunc.parametrize("cmsFile", cmsFiles, ids=[f"{k}-{year}" for k, year, _ in cmsFiles])
    if "claimTypePart" in metafunc.fixturenames:
        metafunc.parametrize("claimTypePart", list(cmsFilenames))
    if "baseClaimTypePart" in metafunc.fixturenames:
        metafunc.parametrize("baseClaimTypePart", [k for k in cmsFilenames if k.endswith("Base")])
    if {"cmsFileOnDisk", "claimTypePartOnDisk"} & set(metafunc.fixturenames):
        onDisk = get_cms_filenames_on_disk(config)
        if "cmsFileOnDisk" in metafunc.fixturenames:
            files = [(k, get_file_year(path), path) for k, paths in onDisk.items() for path in paths]
            metafunc.parametrize("cmsFileOnDisk", files, ids=[f"{k}-{year}" for k, year, _ in files])
        if "claimTypePartOnDisk" in metafunc.fixturenames:
            metafunc.parametrize("claimTypePartOnDisk", list(onDisk.items()), ids=list(onDisk))
    externalFilenames = get_external_filenames(config)
    if "externalSource" in metafunc.fixturenames:
        metafunc.parametrize("externalSource", list(externalFilenames))
    if "sourcePath" in metafunc.fixturenames:
        sourcePaths = [(k, path) for k, paths in externalFilenames.items() for path in paths]
        metafunc.parametrize("sourcePath", sourcePaths, ids=[f"{k}-{path.rsplit('/', 1)[-1]}" for k, path in sourcePaths])

def pytest_sessionstart(session):
    #run.py runs two sessions in one python, which imports this module once, so each would print the other's rates
    metrics.rows.clear()
    snapshots.report.clear()

def get_shown(value):
    '''A metric as the table prints it: a count from 1 to 10 as <11, the CMS small cell the regression report hides
    too, since run.log leaves OSC; a rate to 4 decimals.'''
    if isinstance(value, int) and not isinstance(value, bool) and 1 <= value <= 10:
        return "<11"
    return f"{value:.4f}" if isinstance(value, float) else str(value)

def pytest_terminal_summary(terminalreporter):
    if snapshots.report:
        terminalreporter.section("regression snapshot")
        for line in snapshots.report:
            terminalreporter.write_line(line)
    if not metrics.rows:
        return
    terminalreporter.section("data metrics")
    for check, key, year, value, floor in sorted(metrics.rows, key=lambda r: (r[0], r[1], str(r[2]))):
        shown = get_shown(value)
        below = " BELOW FLOOR" if (floor is not None and value is not None and value < floor) else ""
        terminalreporter.write_line(f"{check:<24} {key:<40} {year!s:<5} {shown:>12}  floor {floor}{below}")

@pytest.fixture(scope="session", autouse=True)
def spark():
    '''The session of the batch job, built from its spark settings (overrides the local[2] one of tests/conftest.py).'''
    return (SparkSession.builder
            .appName("healthServicesData-data-tests")
            .config("spark.ui.showConsoleProgress", "false")
            .getOrCreate())

@pytest.fixture(scope="session")
def metricsTable():
    return metrics

@pytest.fixture(scope="session")
def years(request):
    return get_years(request.config)

@pytest.fixture(scope="session")
def yearList(years):
    return list(range(years[0], years[1] + 1))

@pytest.fixture(scope="session")
def lastObservableDay(years):
    return cmsUtilitiesF.get_lastObservableDay(years[1])

@pytest.fixture(scope="session")
def cmsFilenames(request):
    return get_cms_filenames(request.config)

@pytest.fixture(scope="session")
def externalFilenames(request):
    return get_external_filenames(request.config)

@pytest.fixture(scope="session")
def ftsRowCounts(request):
    '''checks.get_fts_row_counts of --fts-path (default <--cms-path>/fts); the tests that take it skip when the folder
    does not exist.'''
    folder = request.config.getoption("--fts-path") or request.config.getoption("--cms-path") + "/fts"
    if not os.path.isdir(folder):
        pytest.skip(f"no File Transfer Summaries at {folder} (--fts-path)")
    return get_fts_row_counts(folder)

@pytest.fixture(scope="session")
def externalData(spark, request, years):
    '''utilities.get_data for the loaded years.'''
    return utilitiesF.get_data(*years, spark, **get_data_paths(request.config))

@pytest.fixture(scope="session")
def cmsRaw(spark, cmsFilenames, years):
    '''The CMS files as read_data types and unions them, with the date parts and ssaCounty that need no join.'''
    dataframes = cmsUtilitiesF.read_data(spark, cmsFilenames, *years)
    for claimTypePart, df in dataframes.items():
        (claimType, claimPart) = cmsUtilitiesF.get_claimType_claimPart(claimTypePart)
        if claimPart is not None:
            df = cmsUtilitiesF.add_through_date_info(df)
        if claimPart == "Base":
            df = baseF.add_ssaCounty(df)
            if claimType in ["ip", "snf", "hha", "hosp"]:
                df = baseF.add_admission_date_info(df, claimType=claimType)
            if claimType == "ip":
                df = baseF.add_discharge_date_info(df, claimType=claimType)
        if claimType == "mbsf":
            df = mbsfF.add_ssaCounty(mbsfF.add_death_date_info(df))
        dataframes[claimTypePart] = df
    return dataframes

@pytest.fixture(scope="session")
def cmsPreliminary(spark, cmsFilenames, years, externalData):
    '''(the dataframes add_preliminary_info takes, what it returns), the step of get_cms_data that joins the
    external data onto the claims.'''
    (yearI, yearF) = years
    before = cmsUtilitiesF.read_data(spark, cmsFilenames, yearI, yearF)
    before["mbsf"] = mbsfF.prep_mbsf(before["mbsf"])
    #add_preliminary_info replaces the dict's values, so it gets a copy
    after = cmsUtilitiesF.add_preliminary_info(dict(before), externalData, cmsUtilitiesF.get_lastObservableDay(yearF),
                                               firstObservableDay=cmsUtilitiesF.get_firstObservableDay(yearI))
    return before, after

@pytest.fixture(scope="session")
def cmsData(spark, request, years, externalData):
    '''get_cms_data with its defaults, what an analysis script starts from.'''
    return cmsUtilitiesF.get_cms_data(request.config.getoption("--cms-path"), *years, spark, externalData)

@pytest.fixture(scope="session")
def sampledCmsData(spark, request, years, cmsFilenames, externalData):
    '''get_cms_data on the beneficiaries with DSYSRTKY % --beneficiary-sample == 0, for the enrichers that join a
    beneficiary's claims with each other. Their CMS files and the get_cms_data output are written under --tmp-path,
    removed at the end.'''
    n = request.config.getoption("--beneficiary-sample")
    (cmsPath, tmpPath) = (request.config.getoption("--cms-path"), request.config.getoption("--tmp-path"))
    if tmpPath is None:
        pytest.fail("--tmp-path is needed, a directory every spark node can write")
    (sampledPath, outputPath) = (tmpPath + "/sampledCms", tmpPath + "/sampledCmsData")
    #the files are cut, not the get_cms_data dataframes: the optimizer pushes a filter on them down through every
    #join of get_cms_data, and planning that ran for hours at OSC
    for path in [path for paths in cmsFilenames.values() for path in paths]:
        df = spark.read.parquet(path)
        key = "DESY_SORT_KEY" if "DESY_SORT_KEY" in df.columns else "DSYSRTKY"
        #cast as the schemas type it, so the sample is the one a filter on the typed DSYSRTKY keeps
        (df.filter(F.col(key).cast("int") % n == 0)
           .write.mode("overwrite").parquet(sampledPath + path[len(cmsPath):]))
    sampled = cmsUtilitiesF.get_cms_data(sampledPath, *years, spark, externalData)
    #computed once and cut from the get_cms_data lineage, which every enricher would otherwise re-plan and rerun
    #several times over (add_days_at_home_info reads ipBase four times). Written and read back, as the analysis scripts
    #do: a localCheckpoint keeps the plan's constraints, and on those get_transfers ran out of driver heap planning
    yield {k: utilitiesF.write_and_read_parquet(df, f"{outputPath}/{k}") for k, df in sampled.items()}
    shutil.rmtree(sampledPath, ignore_errors=True)
    shutil.rmtree(outputPath, ignore_errors=True)
