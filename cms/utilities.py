from cms.schemas import schemas
from cms.longToShortXW import longToShortXW
import cms.line as lineF
import cms.base as baseF
import cms.revenue as revenueF
import cms.mbsf as mbsfF
import cms.stays as staysF
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, DateType, IntegerType, LongType
import re
from functools import reduce
from utilities import yearMin, yearMax, daysInYearsPriorDict, get_daysInYearsPrior, get_monthsInYearsPrior

yearJKTransition = 2016 #year CMS switched from J to K format
yearMinWithCMSData = 2012
yearMaxWithCMSData = 2022

def years_within_code_limits(yearI, yearF):
    '''inputs: year initial and final requested
       outputs: boolean if years requested are within limits that the code was designed to operate'''
    return True if ( (yearI>=yearMin) & (yearF<=yearMax) ) else False

def years_within_cms_data_limits(yearI, yearF):
    '''inputs: year initial and final requested
       outputs: boolean if years requested CMS data exists'''
    return True if ( (yearI>=yearMinWithCMSData) & (yearF<=yearMaxWithCMSData) ) else False

def get_lastObservableDay(yearF):
    '''inputs: the final year of the CMS pull
       outputs: the absolute day number (same frame as THRU_DT_DAY, see add_through_date_info) of
       December 31 of yearF, which is the last day on which the loaded mbsf files can record a death.
       Follow-up beyond this day is administratively right-censored.'''
    return daysInYearsPriorDict[yearF+1]

def get_firstObservableDay(yearI):
    '''inputs: the initial year of the CMS pull
       outputs: the absolute day number (same frame as THRU_DT_DAY, see add_through_date_info) of
       January 1 of yearI. Claims files are organized by through year, so a claim whose through date
       falls before this day is not in the loaded data: anything reaching earlier (eg the day before
       an admission on this day, see stays.add_source_and_destination_info) is administratively
       left-censored.'''
    return daysInYearsPriorDict[yearI] + 1

def get_claimType_claimPart(claimTypePart):
    '''inputs: claimTypePart eg opBase, snfRevenue etc
       outputs: claimType eg op, snf, etc and claimPart eg Base, Revenue, Line'''
    claimType = re.match(r'^[a-z]+', claimTypePart).group() #claimType refers to ip, op, snf, etc
    claimPart = re.match(r'(^[a-z]+)([A-Z][a-z]*)',claimTypePart).group(2) if (claimType!="mbsf") else None #Base, Revenue, Line (not for mbsf claimTypes)
    return (claimType, claimPart)

def get_filenames(pathCMS, yearI, yearF):
    '''inputs: path to the central CMS directory, yearInitial, yearFinal
       outputs: full path filenames that will be read by spark, a dictionary'''
    paths = {"ip": pathCMS + '/INP',
             "op": pathCMS + '/OUT',
             "mbsf": pathCMS + '/MBSF',
             "snf": pathCMS + '/SNF',
             "hha": pathCMS + '/HHA',
             "hosp": pathCMS + '/HOSP',
             "car": pathCMS + '/CAR'}

    yearIForCarrier = yearI if yearI>2015 else 2016 #I do not have access to the 2015 carrier files 

    # j format lists will be empty if yearInitial > yearJKTransition
    # k format lists include max function in case yearInitial > yearJKTransition 
    #also without specifying an order of the dict keys, I want mbsf to be the first key for the add_preliminary_info function later on...
    filenames = {"mbsf": [paths["mbsf"]+f"/MBSF_{year}/mbsf_{year}.parquet" for year in range(yearI, yearF+1)],
                 "opBase": [paths["op"]+f"/OUT_{year}/out_claimsj_{year}.parquet" for year in range(yearI, yearJKTransition)] + 
                           [paths["op"]+f"/OUT_{year}/out_claimsk_{year}.parquet" for year in range(max(yearJKTransition,yearI), yearF+1)],
                 "opRevenue": [paths["op"]+f"/OUT_{year}/out_revenuej_{year}.parquet" for year in range(yearI, yearJKTransition)] +
                              [paths["op"]+f"/OUT_{year}/out_revenuek_{year}.parquet" for year in range(max(yearJKTransition,yearI), yearF+1)],      
                 "ipBase": [paths["ip"]+f"/INP_{year}/inp_claimsj_{year}.parquet" for year in range(yearI, yearJKTransition)] +
                           [paths["ip"]+f"/INP_{year}/inp_claimsk_{year}.parquet" for year in range(max(yearJKTransition,yearI), yearF+1)],           
                 "ipRevenue": [paths["ip"]+f"/INP_{year}/inp_revenuej_{year}.parquet" for year in range(yearI, yearJKTransition)] +
                              [paths["ip"]+f"/INP_{year}/inp_revenuek_{year}.parquet" for year in range(max(yearJKTransition,yearI), yearF+1)],
                 "snfBase": [paths["snf"]+f"/SNF_{year}/snf_claimsj_{year}.parquet" for year in range(yearI, yearJKTransition)] +
                            [paths["snf"]+f"/SNF_{year}/snf_claimsk_{year}.parquet" for year in range(max(yearJKTransition,yearI), yearF+1)],
                 "snfRevenue": [paths["snf"]+f"/SNF_{year}/snf_revenuej_{year}.parquet" for year in range(yearI, yearJKTransition)] +
                               [paths["snf"]+f"/SNF_{year}/snf_revenuek_{year}.parquet" for year in range(max(yearJKTransition,yearI), yearF+1)],
                 "hhaBase": [paths["hha"]+f"/HHA_{year}/hha_claimsj_{year}.parquet" for year in range(yearI, yearJKTransition)] +
                            [paths["hha"]+f"/HHA_{year}/hha_claimsk_{year}.parquet" for year in range(max(yearJKTransition,yearI), yearF+1)],
                 "hhaRevenue": [paths["hha"]+f"/HHA_{year}/hha_revenuej_{year}.parquet" for year in range(yearI, yearJKTransition)] +
                               [paths["hha"]+f"/HHA_{year}/hha_revenuek_{year}.parquet" for year in range(max(yearJKTransition,yearI), yearF+1)],
                 "hospBase": [paths["hosp"]+f"/HOSP_{year}/hosp_claimsj_{year}.parquet" for year in range(yearI, yearJKTransition)] +
                             [paths["hosp"]+f"/HOSP_{year}/hosp_claimsk_{year}.parquet" for year in range(max(yearJKTransition,yearI), yearF+1)],
                 "hospRevenue": [paths["hosp"]+f"/HOSP_{year}/hosp_revenuej_{year}.parquet" for year in range(yearI, yearJKTransition)] +
                               [paths["hosp"]+f"/HOSP_{year}/hosp_revenuek_{year}.parquet" for year in range(max(yearJKTransition,yearI), yearF+1)],
                 "carBase": [paths["car"]+f"/CAR_{year}/car_claimsj_{year}.parquet" for year in range(yearIForCarrier, yearJKTransition)] +
                            [paths["car"]+f"/CAR_{year}/car_claimsk_{year}.parquet" for year in range(max(yearJKTransition,yearI), yearF+1)],
                 "carLine": [paths["car"]+f"/CAR_{year}/car_linej_{year}.parquet" for year in range(yearIForCarrier, yearJKTransition)] +
                            [paths["car"]+f"/CAR_{year}/car_linek_{year}.parquet" for year in range(max(yearJKTransition,yearI), yearF+1)]}
    return filenames

def read_data(spark, filenames, yearI, yearF):
    '''inputs: spark instance, filenames dictionary, initial year, final year
       outputs: dataframes dictionary, each value is a spark dataframe that holds rows from yearI to yearF'''
    dataframes = dict()
    #claimType refers to ip, op, snf, etc...claimPart refers to Base, Revenue, Line...claimTypePart includes both of these, opBase, carLine, etc
    for claimTypePart in list(filenames.keys()):
        #idea is to enforce the same schema on the dfs (so same column names for the same type of data) 
        #and then do unionByName with allowMissingColumns=True to fill in with nulls
        dataframes[claimTypePart] = map(lambda x: read_and_prep_dataframe(x,claimTypePart, spark), filenames[claimTypePart])
        #using reduce might utilize more memory than necessary since it is creating a dataframe with every single union
        #could find a way to do all unions (eg make the string with all unions and then eval) and then at the end return the result
        dataframes[claimTypePart] = reduce(lambda x,y: x.unionByName(y,allowMissingColumns=True), dataframes[claimTypePart])
    return dataframes

def read_and_prep_dataframe(filename, claimTypePart, spark):
    '''inputs: single filename of specific claim type and part (eg opBase), and spark instance
       outputs: single dataframe with consistent schema and the short column names'''
    (claimType, claimPart) = get_claimType_claimPart(claimTypePart)

    df = spark.read.parquet(filename)
    #if DESY_SORT_KEY exists in columns names then mark that as a df that is using the long column names
    if ("DESY_SORT_KEY" in df.columns):
        df = enforce_short_names(df, claimType=claimType, claimPart=claimPart)
    else:
        #a file in the short names can still have a column under its long name (the carLine files of 2018 and 2019 have
        #LINE_NUM, short CLM_LN), which enforce_schema would drop as not in the schema
        df = rename_long_names(df, claimType=claimType, claimPart=claimPart)
    #some columns need to have zeros padded (state and county codes)
    df = pad_zeros(df, claimType=claimType, claimPart=claimPart)
    #mbsf files 2015 and prior have only 2 digits for the RFRNC_YR
    df = fix_year(df, claimType=claimType, claimPart=claimPart)
    #enforce the schema now, dataframes need to have the same schema before doing the unions
    #in some dataframes the first row is a copy of the header, enforce_schema has made the "DSYSRTKY" string of that first row a null value
    #so I need to remove that row, assumes that the DSYSRTKY col is cast to an int in schema.py
    #update 11/11/24: as far as I can tell this is now fixed so I am commenting out the filter
    df = enforce_schema(df, claimType=claimType, claimPart=claimPart)#.filter(~(F.col("DSYSRTKY").isNull()))
    return df

def enforce_short_names(df, claimType, claimPart):
    '''inputs: dataframe that uses long column names
       outputs: dataframe with short column names'''
    #get the right xw, the xws are a superset of all column names from both versions J and K
    xw = longToShortXW[f"{claimType}{claimPart}"] if (claimType!="mbsf") else longToShortXW["mbsf"]
    #rename
    df = df.select( [(F.col(c).alias(xw[c])) for c in df.columns] )
    return df 

def rename_long_names(df, claimType, claimPart):
    '''Renames each column of a file in the short names that has a long name of the crosswalk to its short name, unless
    the file already has that short name.'''
    #no long name of the crosswalks is the short name of another column, so only a long name is renamed; a part with no
    #crosswalk (the mbsf) is left as it is
    xw = longToShortXW.get(f"{claimType}{claimPart}" if (claimType!="mbsf") else "mbsf", {})
    return df.select([F.col(f"`{c}`").alias(xw[c]) if (c in xw and xw[c] != c and xw[c] not in df.columns) else F.col(f"`{c}`")
                      for c in df.columns])

def pad_zeros(df, claimType, claimPart):
    '''inputs: dataframe with inferred schema by spark
       outputs: dataframe with state and county codes properly formatted'''
    #some times the state, county columns are inferred as double (eg 33.0), or even worse as double cast as strings ("33.0")
    #so I need to cast those columns as ints first, to be on the safe side, and then as strings to be processed by lpad 

    if (claimPart=="Base"): #logic for op, ip, snf, hha, hosp, car 
        df = (df.withColumn("STATE_CD", F.lpad(F.col("STATE_CD").cast('int').cast("string"),2,'0'))
                .withColumn("CNTY_CD", F.lpad(F.col("CNTY_CD").cast('int').cast("string"),3,'0')))
        if (claimType in ["op","ip","snf","hha","hosp"]):
            df = df.withColumn("PRSTATE", F.lpad(F.col("PRSTATE").cast('int').cast("string"),2,'0'))
            #a CCN is 6 characters, the first 2 the state: a file that stored it as a number lost the leading zero of the
            #states 01-09 (the hha files of 2018 and 2019 have 77166 for 077166); a CCN with a letter keeps its own
            if ("PROVIDER" in df.columns):
                provider = F.col("PROVIDER").cast("string")
                df = df.withColumn("PROVIDER", F.when(provider.rlike("^[0-9]{5}$"), F.lpad(provider, 6, "0")).otherwise(provider))

    if (claimType=="mbsf"): #logic for mbsf
        stCntCols = [f"STATE_CNTY_FIPS_CD_{x:02d}" for x in range(1,13)]
        df = (df.withColumn("STATE_CD", F.lpad(F.col("STATE_CD").cast('int').cast("string"),2,'0'))
                .withColumn("CNTY_CD", F.lpad(F.col("CNTY_CD").cast('int').cast("string"),3,'0'))
                .select( [F.lpad(F.col(c).cast('int').cast("string"),5,'0').alias(c) if c in stCntCols else F.col(c) for c in df.columns] ))
    return df  

def fix_year(df, claimType, claimPart):
    '''inputs: df, mbsf, with incomplete RFRNC_YR (eg 15)
       outputs: df, mbsf, with RFRNC_YR complete (eg 2015)'''
    if (claimType=="mbsf"):
        df = (df.withColumn("lengthRFRNC_YR", F.length(F.col("RFRNC_YR").cast('string')))
                .withColumn("RFRNC_YR",
                            F.when( F.col("lengthRFRNC_YR")==2, F.concat(F.lit("20"), F.col("RFRNC_YR").cast('string')))
                             .otherwise(F.col("RFRNC_YR").cast('string')))
                .withColumn("RFRNC_YR", F.col("RFRNC_YR").cast('int'))
                .drop("lengthRFRNC_YR"))
    return df

def enforce_schema(df, claimType, claimPart):
    '''inputs: dataframe with inferred schema by spark
       outputs: dataframe with schema defined in schema.py'''
    #get the schema, this schema is a superset of the schemas for versions J and K 
    schema = schemas[f"{claimType}{claimPart}"] if (claimType!="mbsf") else schemas["mbsf"]
    #the schema for this df is a subset of the one I just loaded, so adjust it
    schema = StructType( [field for field in schema.fields if field.name in df.columns] )
    #cast right schema
    df = df.select([get_typed_column(df, field) for field in schema.fields])
    return df

def get_typed_column(df, field):
    '''The column field.name of df as field's type, the schemas' yyyymmdd number for a date the file stores as a date.'''
    #the schemas type dates as yyyymmdd numbers, and with ANSI off a date cast to a number is null: the snf files of 2019
    #store every date as a date, which lost THRU_DT and the other dates of all their claims and revenue lines. A timestamp
    #is not converted, no file stores one, and its date would depend on the session time zone
    if isinstance(df.schema[field.name].dataType, DateType) and isinstance(field.dataType, (IntegerType, LongType)):
        return F.date_format(df[field.name], "yyyyMMdd").cast(field.dataType).alias(field.name)
    return df[field.name].cast(field.dataType)

def add_preliminary_info(dataframes, data, lastObservableDay, firstObservableDay=None):
    '''inputs: original CMS dataframes
       outputs: input dataframes with additional columns appended that are needed almost always
       lastObservableDay makes the ip and op mortality flags NULL rather than 0 for claims whose
       follow-up window extends past the end of the loaded data, see base.add_XDaysAfterYDateDead.
       ip and op both get baseF.add_beneficiary_info (MBSF demographics, DEATH_DT_DAY and the
       through-date mortality flags); the admission-date mortality flags are ip-only.
       lastObservableDay and firstObservableDay (see get_lastObservableDay / get_firstObservableDay)
       are also stamped on every Base dataframe as constant columns of the same names, recording the
       coverage of the loaded data on every claim so downstream code can censor at the data's edges
       without being handed the year range (stays.add_source_and_destination_info nulls a
       source/destination whose evidence day falls outside them). firstObservableDay=None stamps a
       null column, which disables that censoring.'''
    for claimTypePart in list(dataframes.keys()):
        (claimType, claimPart) = get_claimType_claimPart(claimTypePart)
        if (claimPart=="Base"):
            dataframes[claimTypePart] = add_through_date_info(dataframes[claimTypePart])
            dataframes[claimTypePart] = (dataframes[claimTypePart]
                                         .withColumn("firstObservableDay", F.lit(firstObservableDay).cast('int'))
                                         .withColumn("lastObservableDay", F.lit(lastObservableDay).cast('int')))
            dataframes[claimTypePart] = baseF.add_ssaCounty(dataframes[claimTypePart])
            if (claimType in ["ip","snf","hosp","hha"]):
                dataframes[claimTypePart] = baseF.add_admission_date_info(dataframes[claimTypePart],claimType=claimType)
            #no hha losDays: HHSTRTDT, its ADMSN_DT, is null on most claims from 2020, and the hha days are counted from
            #the visits, see staysF.get_hhaPeriods
            if (claimType in ["ip","snf","hosp"]):
                dataframes[claimTypePart] = baseF.add_losDays(dataframes[claimTypePart])
            if (claimType=="ip"):
                dataframes[claimTypePart] = baseF.add_discharge_date_info(dataframes[claimTypePart],claimType=claimType)
                dataframes[claimTypePart] = baseF.add_prcdrCodeAll(dataframes[claimTypePart])
                dataframes[claimTypePart] = baseF.add_dgnsCodeAll(dataframes[claimTypePart])
                dataframes[claimTypePart] = baseF.add_poaCodeAll(dataframes[claimTypePart])
                dataframes[claimTypePart] = baseF.add_dgnsPoaCodeAll(dataframes[claimTypePart])
                dataframes[claimTypePart] = baseF.add_provider_info(dataframes[claimTypePart], data)
                dataframes[claimTypePart] = baseF.add_los(dataframes[claimTypePart])
                #assumes that mbsf has already been processed here
                dataframes[claimTypePart] = baseF.add_beneficiary_info(dataframes[claimTypePart], dataframes["mbsf"], data,
                                                                       lastObservableDay, claimType="ip")
                dataframes[claimTypePart] = baseF.add_diedInVisit(dataframes[claimTypePart])
                dataframes[claimTypePart] = baseF.add_dischargeHomeWithin2Days(dataframes[claimTypePart])
                dataframes[claimTypePart] = baseF.add_transferToIn(dataframes[claimTypePart])
                dataframes[claimTypePart] = baseF.add_transferFromDifferentFacility(dataframes[claimTypePart])
                dataframes[claimTypePart] = baseF.add_shortTermInpatientOrganization(dataframes[claimTypePart])
            if (claimType=="car"):
                 dataframes[claimTypePart] = baseF.add_denied(dataframes[claimTypePart])
            if (claimType=="op"):
                 dataframes[claimTypePart] = baseF.add_prcdrCodeAll(dataframes[claimTypePart])
                 dataframes[claimTypePart] = baseF.add_dgnsCodeAll(dataframes[claimTypePart])
                 dataframes[claimTypePart] = baseF.add_provider_info(dataframes[claimTypePart], data)
                 dataframes[claimTypePart] = baseF.add_beneficiary_info(dataframes[claimTypePart], dataframes["mbsf"], data,
                                                                        lastObservableDay, claimType="op")
                 dataframes[claimTypePart] = baseF.add_shortTermInpatientOrganization(dataframes[claimTypePart])
                 dataframes[claimTypePart] = baseF.add_transferToIn(dataframes[claimTypePart])
        elif (claimPart=="Line"):
            dataframes[claimTypePart] = lineF.add_level1HCPCS_CD(dataframes[claimTypePart])
            dataframes[claimTypePart] = lineF.add_allowed(dataframes[claimTypePart])
            dataframes[claimTypePart] = add_through_date_info(dataframes[claimTypePart])
        elif (claimPart=="Revenue"):
            pass
        elif (claimPart is None):
            if (claimType=="mbsf"):
                dataframes[claimType] = mbsfF.add_beneficiary_info(dataframes[claimType], data)
        else:
            pass
    #this needs to be done when all dfs have been processed
    dataframes["mbsf"] = mbsfF.add_probablyDead(dataframes["mbsf"], dataframes["ipBase"], dataframes["opBase"], dataframes["snfBase"],
                                                dataframes["hospBase"], dataframes["hhaBase"])
    return dataframes

def get_cms_data(pathCMS, yearI, yearF, spark, data, FFS=True, cleanMbsf=True, cleanThroughDates=True):
    """The FFS flag is here to prevent unintended errors.
    If the project requires FFS data, then all dataframes must be filtered for FFS.
    data is a dictionary of spark dataframes with supporting information, eg provider of services, NPI, etc
    The ip and op mortality flags are NULL, not 0, for claims whose follow-up window extends past December 31 of
    yearF, because a death after that day is not in the loaded mbsf files, see base.add_XDaysAfterYDateDead.
    cleanThroughDates drops the ip, snf, hha and hospice claims dated after death or with through < admission.
    The checks of these data against the code are the tests in tests/data, run at OSC with --run-data."""
    if ( years_within_code_limits(yearI, yearF)==False ):
        raise ValueError("code was not designed to operate for the years provided")
    elif( years_within_cms_data_limits(yearI, yearF)==False ):
        raise ValueError("CMS data not available for the years requested")
    else:
        #this codebase maps ICD10 codes only (ICD10 started October 2015), so ICD-based columns are
        #incomplete before 2016: empty for fully-ICD9 years (2012-2014), partial/biased for split-year 2015
        if (yearI < 2016):
            print(f"Warning: ICD10-only codebase (ICD10 started October 2015); requested years include "
                  f"{yearI}<2016, so comorbidities/procedure/diagnosis flags will be incomplete and some "
                  "2015 annual totals will be off.")
        filenames = get_filenames(pathCMS, yearI, yearF)
        dataframes = read_data(spark, filenames, yearI, yearF)
        if cleanMbsf: #need to clean mbsf prior to using it to add information to base claims in add_preliminary_info
            dataframes["mbsf"] = mbsfF.prep_mbsf(dataframes["mbsf"])
        dataframes = add_preliminary_info(dataframes, data, get_lastObservableDay(yearF),
                                          firstObservableDay=get_firstObservableDay(yearI))
        if FFS: 
            dataframes = filter_FFS(dataframes)
        dataframes["mbsf"] = mbsfF.drop_unused_columns(dataframes["mbsf"])
        dataframes = repartition_dfs(dataframes)
        if cleanThroughDates:
           dataframes = clean_through_dates(dataframes)
    return dataframes

def filter_FFS(dataframes):
    """Filter for FFS, continuous FFS and continuous RFNRC_YR the mbsf dataframe, and then according to that
    filter all base dataframes, and finally use the base dataframes to filter revenue and line dataframes."""
    dataframes["mbsf"]=mbsfF.filter_FFS(dataframes["mbsf"])
    dataframes["mbsf"]=mbsfF.filter_continuousFfs(dataframes["mbsf"])
    dataframes["mbsf"]=mbsfF.filter_continuousRfrncYr(dataframes["mbsf"])
    dataframes["opBase"]=baseF.filter_beneficiaries(dataframes["opBase"], dataframes["mbsf"])
    dataframes["ipBase"]=baseF.filter_beneficiaries(dataframes["ipBase"], dataframes["mbsf"])
    dataframes["hhaBase"]=baseF.filter_beneficiaries(dataframes["hhaBase"], dataframes["mbsf"])
    dataframes["hospBase"]=baseF.filter_beneficiaries(dataframes["hospBase"], dataframes["mbsf"])
    dataframes["snfBase"]=baseF.filter_beneficiaries(dataframes["snfBase"], dataframes["mbsf"])
    dataframes["carBase"]=baseF.filter_beneficiaries(dataframes["carBase"], dataframes["mbsf"])
    dataframes["opRevenue"]=revenueF.filter_claims(dataframes["opRevenue"], dataframes["opBase"])
    dataframes["ipRevenue"]=revenueF.filter_claims(dataframes["ipRevenue"], dataframes["ipBase"])
    dataframes["hhaRevenue"]=revenueF.filter_claims(dataframes["hhaRevenue"], dataframes["hhaBase"])
    dataframes["hospRevenue"]=revenueF.filter_claims(dataframes["hospRevenue"], dataframes["hospBase"])
    dataframes["snfRevenue"]=revenueF.filter_claims(dataframes["snfRevenue"], dataframes["snfBase"])
    dataframes["carLine"]=lineF.filter_claims(dataframes["carLine"], dataframes["carBase"])
    return dataframes

def clean_through_dates(dataframes):
    '''Drops the ip, snf, hha and hospice base claims dated after the beneficiary's death or with through < admission,
    see baseF.get_clean_through_dates.'''
    dataframes["ipBase"] = baseF.get_clean_through_dates(dataframes["ipBase"])
    #the death date is joined only to clean these claims, so their columns stay as they were
    for claimTypePart in ["snfBase", "hhaBase", "hospBase"]:
        dataframes[claimTypePart] = (baseF.get_clean_through_dates(
                                         baseF.add_death_date_info(dataframes[claimTypePart], dataframes["mbsf"]))
                                     .drop("DEATH_DT_YEAR", "DEATH_DT_DAY", "DEATH_DT"))
    return dataframes

#the only base columns read by baseF.add_prior_hospitalization_info (ip), comorbiditiesF.get_dayDgnsDF (ip, op)
#and baseF.add_days_at_home_info (ip, snf, hosp, and the hha periods); the first two keep only the
#shortTermInpatientOrganization ip claims, days at home all of them
_dgnsColumns = [f"ICD_DGNS_CD{x}" for x in range(1,26)]
lookupColumns = {"ipBase":   ["DSYSRTKY", "ADMSN_DT_DAY", "THRU_DT_DAY", "shortTermInpatientOrganization"] + _dgnsColumns,
                 "opBase":   ["DSYSRTKY", "THRU_DT_DAY"] + _dgnsColumns,
                 "snfBase":  ["DSYSRTKY", "ADMSN_DT_DAY", "THRU_DT_DAY"],
                 "hospBase": ["DSYSRTKY", "ADMSN_DT_DAY", "THRU_DT_DAY"]}
#the hha columns staysF.get_hhaPeriods reads besides the ip, snf and hospice admissions above
hhaPeriodsColumns = {"hhaBase":    ["DSYSRTKY", "CLAIMNO", "THRU_DT", "THRU_DT_DAY", "STUS_CD"],
                     "hhaRevenue": ["DSYSRTKY", "CLAIMNO", "THRU_DT", "REV_CNTR", "REV_DT"]}

def get_lookups(cmsDFS, beneficiariesDF):
    '''Returns the base claims of the beneficiaries in beneficiariesDF (DSYSRTKY) with only lookupColumns, keyed like
    cmsDFS, and their home health periods (staysF.get_hhaPeriods) under "hhaPeriods", to pass in place of the full
    bases to prior hospitalizations, comorbidities and days at home.'''
    #those readers join the claims on DSYSRTKY, so other beneficiaries' claims change no result, while the lookbacks
    #run over a small table; no broadcast hint: AQE broadcasts a small id list by itself and a large one would not fit
    beneficiariesDF = beneficiariesDF.select("DSYSRTKY").distinct()
    lookups = {k: cmsDFS[k].select(*columns).join(beneficiariesDF, on="DSYSRTKY", how="left_semi")
               for k, columns in lookupColumns.items()}
    #a beneficiary's periods depend on their own claims only
    hha = {k: cmsDFS[k].select(*columns).join(beneficiariesDF, on="DSYSRTKY", how="left_semi")
           for k, columns in hhaPeriodsColumns.items()}
    return {**lookups, "hhaPeriods": staysF.get_hhaPeriods({**lookups, **hha})}

def add_through_date_info(df):
    df = (df.withColumn("THRU_DT_DAYOFYEAR",
                        F.date_format(
                            #THRU_DT was read as bigint, need to convert it to string that can be understood by date_format
                            F.concat_ws('-',F.col("THRU_DT").substr(1,4),F.col("THRU_DT").substr(5,2),F.col("THRU_DT").substr(7,2)),
                                        "D") #get the day of the year
                         .cast('int'))
                         #keep the claim through year too
                         .withColumn("THRU_DT_YEAR", F.col("THRU_DT").substr(1,4).cast('int'))
                         .withColumn("THRU_DT_MONTHSINYEARSPRIOR", get_monthsInYearsPrior()[F.col("THRU_DT_YEAR")])
                         .withColumn("THRU_DT_MONTHOFYEAR", F.col("THRU_DT").substr(5,2).cast('int'))
                         .withColumn("THRU_DT_MONTH", F.col("THRU_DT_MONTHOFYEAR") + F.col("THRU_DT_MONTHSINYEARSPRIOR"))
                         #find number of days from yearStart-1 to year of admission -1
                         .withColumn("THRU_DT_DAYSINYEARSPRIOR", get_daysInYearsPrior()[F.col("THRU_DT_YEAR")])
                         #assign a day number starting at day 1 of yearStart-1, 
                         # days in years prior to admission + days in year of admission = day number
                         .withColumn("THRU_DT_DAY", (F.col("THRU_DT_DAYSINYEARSPRIOR") + F.col("THRU_DT_DAYOFYEAR")).cast('int'))
                         .drop("THRU_DT_DAYSINYEARSPRIOR" , "THRU_DT_DAYOFYEAR", "THRU_DT_MONTHOFYEAR", "THRU_DT_MONTHSINYEARSPRIOR"))
    return df

def repartition_dfs(dataframes):
    '''After a lot of work on the dataframes they tend to get stored in imbalanced ways in the executors so 
    at those times a repartition is necessary.
    However, it is not clear to me what is the best value for the first argument.'''
    for key in dataframes.keys():
        dataframes[key] = dataframes[key].repartition(80,"DSYSRTKY") 
    return dataframes
