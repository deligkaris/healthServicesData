from enum import IntEnum
from functools import reduce
from pyspark.sql.window import Window
from pyspark.storagelevel import StorageLevel
import pyspark.sql.functions as F
import cms.base as baseF
import cms.revenue as revenueF
import cms.claims as claimsF
import cms.comorbidities as comorbiditiesF
import utilities as utilitiesF

def add_providerAnnualCapability(staysDF, col="imv"):
    '''Adds a binary column flagging whether the organization performed `col` at least once in that
    year -- provider<Col>AnnualCapability (e.g. col="imv" -> providerImvAnnualCapability).
    The column provided must be a binary column as well.
    This is a per-year flag: the window partitions on ORGNPINM AND THRU_DT_YEAR, so each year is
    evaluated independently and the flag does NOT carry forward. A hospital that performed `col` in
    one year but not the next gets 1 for the first year's stays and 0 for the next year's -- it is
    not a durable, once-capable-always-capable attribute.'''
    eachProvider = Window.partitionBy(["ORGNPINM","THRU_DT_YEAR"])
    colName = "provider" + col[0].upper() + col[1:] + "AnnualCapability"
    staysDF = staysDF.withColumn(colName, F.max( F.col(col) ).over(eachProvider))
    return staysDF

def add_providerAnnualVolume(staysDF, col="anyStroke"):
    '''Adds a column with the annual volume (sum of `col`) the organization accrued in that year --
    provider<Col>AnnualVolume (e.g. col="anyStroke" -> providerAnyStrokeAnnualVolume).
    The column provided must be numeric (typically a binary flag, so the sum counts stays).
    This is the volume counterpart to add_providerAnnualCapability: same per-year window
    (ORGNPINM AND THRU_DT_YEAR), so each year is evaluated independently and the count does NOT
    carry forward. Call it directly with the flag you want, e.g. col="anyStroke" for stroke
    volume or col="septicShock" for septic-shock volume.'''
    eachProvider = Window.partitionBy(["ORGNPINM","THRU_DT_YEAR"])
    colName = "provider" + col[0].upper() + col[1:] + "AnnualVolume"
    staysDF = staysDF.withColumn(colName, F.sum( F.col(col) ).over(eachProvider))
    return staysDF

def add_providerAnnualVolumeGroup(staysDF, col="anyStroke"):
    '''Adds provider<Col>AnnualVolumeGroup (e.g. col="evt" -> providerEvtAnnualVolumeGroup) from
    provider<Col>AnnualVolume (add_providerAnnualVolume with the same col): 0 for a hospital with none that year,
    1/2/3 for the low/average/high tercile of the hospitals in staysDF with at least 1 that year, null for a null
    volume. Raises ValueError without the volume column.'''
    volume = "provider" + col[0].upper() + col[1:] + "AnnualVolume"
    if volume not in staysDF.columns:
        raise ValueError(f"staysDF has no {volume}; run add_providerAnnualVolume(staysDF, col=\"{col}\") first")
    #the hospitals are ranked once each, not once per stay. The none group is apart because for a rare procedure (evt)
    #most hospitals have 0 and terciles over all of them would collapse; equal volumes share a group, so ties can make
    #the groups unequal. The cutoffs, one row per year, are broadcast back, so the stays are not shuffled for them, but
    #staysDF is read twice: cheap when it comes from parquet, otherwise its lineage runs twice
    hospitalVolume = F.col(volume)
    cutoffs = (staysDF.select("ORGNPINM", "THRU_DT_YEAR", volume).distinct()
                      .filter(hospitalVolume > 0)
                      .groupBy("THRU_DT_YEAR")
                      .agg(F.percentile(hospitalVolume, [1/3, 2/3]).alias("cutoffs"))
                      .select(F.col("THRU_DT_YEAR").alias("cutoffYear"),
                              F.col("cutoffs")[0].alias("cutoffLow"), F.col("cutoffs")[1].alias("cutoffAverage")))
    #a join condition rather than on="THRU_DT_YEAR" keeps the columns in their order; a year with no hospital above 0
    #has no cutoffs, and its zeros still get 0
    group = (F.when(hospitalVolume == 0, 0)
              .when(hospitalVolume <= F.col("cutoffLow"), 1)
              .when(hospitalVolume <= F.col("cutoffAverage"), 2)
              .when(hospitalVolume > F.col("cutoffAverage"), 3))
    return (staysDF.join(F.broadcast(cutoffs), on=F.col("THRU_DT_YEAR") == F.col("cutoffYear"), how="left_outer")
                   .withColumn(volume + "Group", group)
                   .drop("cutoffYear", "cutoffLow", "cutoffAverage"))

def add_providerAnnualDischarges(staysDF):
    '''Adds providerAnnualDischarges -- the number of stays the organization discharged that year
    (THRU_DT_YEAR, the stay's last through date). Assumes staysDF is at stay granularity (post
    get_unique_stays), so each row is one stay; each year is evaluated independently.'''
    eachProvider = Window.partitionBy(["ORGNPINM","THRU_DT_YEAR"])
    return staysDF.withColumn("providerAnnualDischarges", F.count(F.lit(1)).over(eachProvider))

def add_providerAnnualAdmissions(staysDF):
    '''Adds providerAnnualAdmissions -- the number of stays the organization admitted that year
    (ADMSN_DT_YEAR). Assumes staysDF is at stay granularity (post get_unique_stays), so each row is one
    stay; each year is evaluated independently.'''
    eachProvider = Window.partitionBy(["ORGNPINM","ADMSN_DT_YEAR"])
    return staysDF.withColumn("providerAnnualAdmissions", F.count(F.lit(1)).over(eachProvider))

def add_providerHrrVIProportion(staysDF):
    '''Adds providerHrrVIProportion -- among the hospitals of the provider's hospital referral region that
    appear in staysDF in that year, the proportion that are vertically integrated (providerIsVI==1).
    Assumes providerHrr (add_provider_hrr_info) and providerIsVI (add_provider_system_info).
    Each hospital (ORGNPINM) counts once no matter how many stays it has, so this is a proportion of
    hospitals and not of stays. Hospitals with a null providerIsVI (not in the AHRQ compendium) are left
    out of both the numerator and the denominator.
    The denominator is NOT all the hospitals of the hrr, only those with at least one stay in staysDF, so
    the value depends on the cohort: low volume hospitals are more likely to be missing from a small or
    condition-specific cohort. Same per-year logic as add_providerAnnualVolume, the window partitions on
    providerHrr AND THRU_DT_YEAR and nothing carries forward.
    Stays with a null providerHrr, or in an hrr-year where no hospital has a known providerIsVI, get null.'''
    eachHrr = Window.partitionBy(["providerHrr","THRU_DT_YEAR"])
    hospitalsVI = F.size(F.collect_set(F.when(F.col("providerIsVI")==1, F.col("ORGNPINM"))).over(eachHrr))
    hospitals = F.size(F.collect_set(F.when(F.col("providerIsVI").isNotNull(), F.col("ORGNPINM"))).over(eachHrr))
    staysDF = staysDF.withColumn("providerHrrVIProportion",
                                 F.when(F.col("providerHrr").isNotNull() & (hospitals>0), hospitalsVI/hospitals))
    return staysDF

def add_providerEverCapability(staysDF, col="imv"):
    '''Adds a binary column flagging whether the organization has EVER performed `col`, up to and
    including the current year -- provider<Col>EverCapability (e.g. col="imv" -> providerImvEverCapability).
    The column provided must be a binary column as well.
    This is a forward-propagating flag: the window partitions on ORGNPINM only and orders by
    THRU_DT_YEAR, taking a cumulative max across all years up to the current one. Once a hospital
    performs `col` in any year, every year from then on is flagged 1 -- it never resets, but it does
    NOT propagate backward (years before the first capable year stay 0). A hospital capable in 2018
    but idle in 2019 still gets 1 for 2019's stays. Contrast with add_providerAnnualCapability, which
    evaluates each year independently and does not carry forward.'''
    eachProvider = Window.partitionBy(["ORGNPINM"]).orderBy("THRU_DT_YEAR")
    colName = "provider" + col[0].upper() + col[1:] + "EverCapability"
    staysDF = staysDF.withColumn(colName, F.max( F.col(col) ).over(eachProvider))
    return staysDF

def add_provider_stroke_treatment_info(staysDF, inpatient=True):
    '''For each hospital and year, it adds various columns associated with stroke treatment.
    Outpatient or inpatient stays are different though.'''
    eachProvider = Window.partitionBy(["ORGNPINM","THRU_DT_YEAR"])
    staysDF = (staysDF.withColumn("providerTpaMean", F.mean( F.col("tpa") ).over(eachProvider))
                      .withColumn("providerTpaVol", F.sum( F.col("tpa") ).over(eachProvider)))
    if (inpatient):
        staysDF = (staysDF.withColumn("providerEvtMean", F.mean( F.col("evt") ).over(eachProvider))
                          .withColumn("providerEvtVol", F.sum( F.col("evt") ).over(eachProvider)))
    return staysDF

def add_provider_stroke_info(staysDF, inpatient=True, stroke="anyStroke"):
    '''Adds various columns about stroke for each hospital and year. The volume column is named
    after `stroke` via add_providerAnnualVolume (e.g. stroke="anyStroke" -> providerAnyStrokeAnnualVolume).'''
    staysDF = add_provider_stroke_treatment_info(staysDF, inpatient=inpatient)
    staysDF = add_providerAnnualVolume(staysDF, col=stroke)
    return staysDF

def add_provider_capability_and_volume_info(staysDF, col="imv"):
    '''Adds the three provider-level columns for `col` (a per-stay binary flag), for each hospital
    and year: provider<Col>AnnualCapability (per-year, does not carry forward),
    provider<Col>EverCapability (cumulative, once-capable-always-capable) and
    provider<Col>AnnualVolume (per-year count). E.g. col="evt" -> providerEvtAnnualCapability,
    providerEvtEverCapability, providerEvtAnnualVolume.'''
    staysDF = add_providerAnnualCapability(staysDF, col=col)
    staysDF = add_providerEverCapability(staysDF, col=col)
    staysDF = add_providerAnnualVolume(staysDF, col=col)
    return staysDF

def add_provider_septic_shock_info(staysDF):
    '''Adds columns about septic shock for each hospital and year. The volume column is
    providerSepticShockAnnualVolume, added via add_providerAnnualVolume(col="septicShock").'''
    staysDF = add_providerAnnualVolume(staysDF, col="septicShock")
    return staysDF

def add_provider_revenue_info(staysDF):
    '''Must be called using the revenue summary.'''
    eachProvider = Window.partitionBy(["ORGNPINM","THRU_DT_YEAR"])
    staysDF = (staysDF.withColumn("providerEdMean", F.mean( F.col("ed") ).over(eachProvider))
                      .withColumn("providerEdVol", F.sum( F.col("ed") ).over(eachProvider))
                      .withColumn("providerCtMean", F.mean( F.col("ct") ).over(eachProvider))
                      .withColumn("providerCtVol", F.sum( F.col("ct") ).over(eachProvider))
                      .withColumn("providerMriMean", F.mean( F.col("mri") ).over(eachProvider))
                      .withColumn("providerMriVol", F.sum( F.col("mri") ).over(eachProvider)))
    return staysDF

def add_provider_thruDestination_info(staysDF):
    '''Adds providerThruDestination<Value>Vol and providerThruDestination<Value>Mean for each value of thruDestination
    (_THRU_DESTINATIONS; <Value> with its first letter capitalised, eg IpRehab): the number and the share of the
    hospital's discharges that year (THRU_DT_YEAR) that went there. Requires thruDestination
    (add_source_and_destination_info) on stays at stay granularity.'''
    #the share is over the discharges with a known destination, deaths and ipOther included, so the Means sum to 1; a
    #censored (null) discharge stays null in every flag and is in neither numerator nor denominator, and a hospital-year
    #with only censored discharges is null. Another base (eg live discharges) can be recomputed from the Vols
    eachProvider = Window.partitionBy(["ORGNPINM","THRU_DT_YEAR"])
    destination = F.col("thruDestination")
    for value in _THRU_DESTINATIONS:
        flag = F.when(destination == value, 1).when(destination.isNotNull(), 0)
        name = "providerThruDestination" + value[0].upper() + value[1:]
        staysDF = (staysDF.withColumn(name + "Vol", F.sum(flag).over(eachProvider))
                          .withColumn(name + "Mean", F.mean(flag).over(eachProvider)))
    return staysDF

def _providerLosMeanExcluding(destinations):
    '''Mean los over the hospital's stays discharged that year (THRU_DT_YEAR) whose thruDestination is known and not
    one of destinations.'''
    #a censored discharge (null thruDestination) is dropped: keeping it would assume it was not a transfer out. By
    #discharge year, a stay still open at the end of the pull (no claim yet) cannot shorten any year's mean
    destination = F.col("thruDestination")
    kept = destination.isNotNull() & ~destination.isin(list(destinations))
    return F.mean(F.when(kept, F.col("los"))).over(Window.partitionBy(["ORGNPINM","THRU_DT_YEAR"]))

def add_providerLosMeanExclIpOther(staysDF):
    '''Adds providerLosMeanExclIpOther: the mean los of the hospital's stays discharged that year, direct admissions and
    transfers in, leaving out those discharged to another inpatient stay (thruDestination ipOther) and the censored
    ones; on every stay, null when none is left. Requires los and thruDestination (add_source_and_destination_info).'''
    #ipOther stands in for transfers out, whose los the transfer cuts short; it also holds a next-day stay at the same
    #hospital or at a psychiatric hospital (see get_otherStays)
    return staysDF.withColumn("providerLosMeanExclIpOther", _providerLosMeanExcluding(["ipOther"]))

def add_providerLosMeanExclIpOtherAndDied(staysDF):
    '''Adds providerLosMeanExclIpOtherAndDied: providerLosMeanExclIpOther over the survivors only, also leaving out the
    in-hospital deaths (thruDestination died). Requires los and thruDestination (add_source_and_destination_info).'''
    return staysDF.withColumn("providerLosMeanExclIpOtherAndDied", _providerLosMeanExcluding(["ipOther", "died"]))

# Date components added by add_admission_date_info / add_through_date_info /
# add_discharge_date_info / add_death_date_info. They are enricher-added
# numerics that would otherwise satisfy schema-diff, but they MUST NOT be
# propagated across a stay because:
#   * THRU_DT_DAY is the orderBy key for get_unique_stays' dedup. Maxing it
#     collapses the desc(THRU_DT_DAY) clause to a tie, which falls through to
#     asc(CLAIMNO) and picks the interim claim instead of the final discharge
#     -- the exact bug commit 7eb53f1 fixed.
#   * The other date components are identity-bearing per-row data, not flags;
#     max() across the stay would corrupt the surviving row's date metadata.
_DEDUP_BREAKING_DATE_COLUMNS = frozenset({
    "ADMSN_DT_DAY", "ADMSN_DT_YEAR", "ADMSN_DT_MONTH",
    "THRU_DT_DAY", "THRU_DT_YEAR", "THRU_DT_MONTH",
    "DSCHRGDT_DAY", "DSCHRGDT_YEAR",
    "DEATH_DT_DAY",
})


def get_columns_to_propagate(fields, claimType="op", exclude=()):
    '''Returns the names of the columns in `fields` that are safe to max()
    across a stay -- the enricher-added numeric columns minus the date
    components used by the get_unique_stays dedup.

    "Enricher-added" means the column is NOT in the raw
    cms.schemas.schemas[claimType+"Base"] schema, so add_ishStroke /
    add_septicShock / add_anyStroke / revenue summary columns
    (ed/ct/mri/icu) / etc. are all included by construction. Raw CMS fields
    (CLAIMNO, PRNCPAL_DGNS_CD, REV_CNTR, ...) are filtered out because the
    surviving row should keep its own identity.

    Restricting to numeric types avoids erroring on array enricher outputs
    (dgnsCodeAll, prcdrCodeAll, ...).

    Date-derived columns (THRU_DT_DAY, ADMSN_DT_DAY, ...) are always skipped
    -- see _DEDUP_BREAKING_DATE_COLUMNS for the full set and why.

    `fields`: iterable of StructField objects (e.g. claimsDF.schema.fields).
    Passing the schema fields rather than the DataFrame keeps this helper
    pure / independently testable -- and it only needs the names and types.
    `exclude`: optional iterable of additional column names to skip. Use for
    the rare enricher-added numeric where max() is not the right
    aggregation (e.g. a sum-style metric).'''
    from pyspark.sql.types import (
        IntegerType, LongType, ShortType, ByteType, DoubleType, FloatType)
    from cms.schemas import schemas
    raw_cols = set(schemas[claimType + "Base"].fieldNames())
    excluded = _DEDUP_BREAKING_DATE_COLUMNS | set(exclude)
    numeric = (IntegerType, LongType, ShortType, ByteType, DoubleType, FloatType)
    return [f.name for f in fields
            if f.name not in raw_cols
            and f.name not in excluded
            and isinstance(f.dataType, numeric)]


def propagate_stay_info(claimsDF, claimType="op", exclude=()):
    '''For each enricher-added numeric column (see get_columns_to_propagate),
    replace every row's value with max() over the stay's window so that all
    claims belonging to the same stay carry the union of flags before dedup.

    Assumes claimType either op or ip.
    This function has not been tested for use with snf, hha, or hosp claims.'''
    #some claims may have same dsysrtky, provider, npi, admission date, and one of the 2 or more claims will have a null discharge date,
    #perhaps because when the claim was created they did not know the discharge date
    eachIpStay = Window.partitionBy("DSYSRTKY","PROVIDER", "ORGNPINM", "ADMSN_DT_DAY") # "DSCHRGDT_DAY")
    eachOpStay = Window.partitionBy("DSYSRTKY","PROVIDER", "ORGNPINM", "THRU_DT_DAY")
    eachStay = eachIpStay if claimType=="ip" else eachOpStay
    columnsToPropagate = get_columns_to_propagate(claimsDF.schema.fields, claimType=claimType, exclude=exclude)
    for col in columnsToPropagate:
        claimsDF = claimsDF.withColumn(col, F.max(F.col(col)).over(eachStay))
    return claimsDF

def get_unique_stays(claimsDF, claimType="op"):
    '''A facility stay might be broken in more than one claim.
    This function propagates information from all claims that are probably part of the same facility stay
    and returns a single row that represents more accurately the facility stay.

    The representative row is the claim with the latest THRU_DT_DAY within the stay (i.e. the final
    billed portion of the stay), with CLAIMNO as a deterministic tiebreaker among rows that already
    share THRU_DT_DAY. Selecting by max(THRU_DT_DAY) preserves the true final discharge of the stay
    and avoids the prior bug where min(CLAIMNO) -- a per-year sequence that resets every year -- could
    pick a claim from a different year than the rest of the stay (e.g. interim-billed IP stays where
    the 2021 final bill has a smaller CLAIMNO than the 2017 first bill). The tiebreaker is safe because
    tied rows share THRU_DT_DAY and therefore THRU_DT_YEAR.

    For IP stays (partitioned by ADMSN_DT_DAY) the rule picks the interim claim with the latest
    discharge. For OP stays (partitioned by THRU_DT_DAY) all rows in a partition already share the
    discharge day, so the rule falls through to the CLAIMNO tiebreaker -- safe because they also
    share THRU_DT_YEAR.'''
    claimsDF = propagate_stay_info(claimsDF, claimType=claimType)
    #some claims may have same dsysrtky, provider, npi, admission date, and one of the 2 or more claims will have a null discharge date,
    #perhaps because when the claim was created they did not know the discharge date
    eachIpStay = Window.partitionBy("DSYSRTKY","PROVIDER", "ORGNPINM", "ADMSN_DT_DAY") #, "DSCHRGDT_DAY")
    eachOpStay = Window.partitionBy("DSYSRTKY","PROVIDER", "ORGNPINM", "THRU_DT_DAY")
    eachStay = eachIpStay if claimType=="ip" else eachOpStay
    #latest THRU first so the surviving row's discharge is the true final discharge of the stay;
    #asc(CLAIMNO) breaks ties only among rows that share THRU_DT_DAY (and therefore the same year)
    eachStayOrdered = eachStay.orderBy(F.desc("THRU_DT_DAY"), F.asc("CLAIMNO"))
    staysDF = (claimsDF.withColumn("stayRowNumber", F.row_number().over(eachStayOrdered))
                        .filter(F.col("stayRowNumber") == 1)
                        .drop("stayRowNumber"))
    return staysDF

def get_stays(baseDF, summaryDF, claimType="op", opBase=None, opRevenue=None): 
    '''Inputs are the claims, base and revenue summary, whereas outputs are the stays/visits.
    Each stay/visit might include more then a single claim, so this function attempts to create the dataframe of stay/visits from the claim information.'''
    claimsDF = claimsF.get_claims(baseDF, summaryDF)
    if (opBase is not None) & (opRevenue is not None):
        claimsDF = claimsF.update_nonPPS_revenue_info(claimsDF, opBase, opRevenue)
    staysDF = get_unique_stays(claimsDF, claimType=claimType)
    return staysDF

def get_admittedStays(staysDF, transfersDF):
    '''Returns staysDF (inpatient) with the transferred-in admissions removed -- the directly-admitted
    patients, i.e. the ip stays that were NOT the receiving (to) side of any transfer.

    Removal is a left_anti join on the ip stay identity (DSYSRTKY, ORGNPINM, ADMSN_DT_DAY) against the
    to-prefixed columns of transfersDF (get_transfers prefixes every to-stays column with "to"). For
    an outpatient->inpatient transfer only the to (receiving) stay is an inpatient admission, so only
    the to side is matched -- the from side is an op visit with no admission date and is not part of
    an inpatient stays df. A stay is dropped iff its (DSYSRTKY, ORGNPINM, ADMSN_DT_DAY) equals the
    receiving admission of some transfer.'''
    transferStays = transfersDF.select(
        F.col("toDSYSRTKY").alias("DSYSRTKY"),
        F.col("toORGNPINM").alias("ORGNPINM"),
        F.col("toADMSN_DT_DAY").alias("ADMSN_DT_DAY")).distinct()
    staysDF = staysDF.join(transferStays, on=["DSYSRTKY", "ORGNPINM", "ADMSN_DT_DAY"], how="left_anti")
    return staysDF

def get_transferFromDifferentFacilityStays(staysDF):
    '''Keeps only the stays admitted from a different facility, see baseF.add_transferFromDifferentFacility.'''
    #the flag is 1 if any claim of the stay has it (propagate_stay_info), constant 1 after the filter
    return staysDF.filter(F.col("transferFromDifferentFacility")==1).drop("transferFromDifferentFacility")

def get_transferToInStays(staysDF):
    '''Keeps only the stays discharged to a short term hospital or other inpatient care, see baseF.add_transferToIn.'''
    #the flag is 1 if any claim of the stay has it (propagate_stay_info), constant 1 after the filter
    return staysDF.filter(F.col("transferToIn")==1).drop("transferToIn")

def get_age65PlusStays(staysDF):
    '''Keeps only the stays of beneficiaries 65 or older (mbsfAge, see baseF.add_mbsf_info).'''
    #each claim has it for its through year and propagate_stay_info takes its max over the stay's claims: the age
    #at the end of the stay's last calendar year; a beneficiary missing from the mbsf has NULL and is dropped
    return staysDF.filter(F.col("mbsfAge") >= 65)

def add_onDayOfFirstStay(staysDF):
    '''Finds the first admission date for each beneficiary in the dataframe.'''
    eachDsysrtky = Window.partitionBy("DSYSRTKY")
    staysDF = staysDF.withColumn("onDayOfFirstStay", ( F.col("ADMSN_DT_DAY")==F.min(F.col("ADMSN_DT_DAY")).over(eachDsysrtky) ).cast('int'))
    return staysDF

def add_onDayOfFirstStaySum(staysDF):
    eachDsysrtky=Window.partitionBy("DSYSRTKY")
    staysDF = (staysDF.withColumn("onDayOfFirstStaySum", F.sum(F.col("onDayOfFirstStay")).over(eachDsysrtky)))
    return staysDF

def add_first_stay_info(staysDF):
    '''Column firstStay marks as 1 the stays that were definitely the first stay for that beneficiary and as 0 all other stays,
    including the ones for which we cannot know with this data.'''
    eachDay = Window.partitionBy(["DSYSRTKY","ADMSN_DT"])
    staysDF = add_onDayOfFirstStay(staysDF)
    staysDF = add_onDayOfFirstStaySum(staysDF)
    staysDF = (staysDF.withColumn( "singleDayStay", (F.col("los")==1).cast('int') )
                      .withColumn( "singleDayStaySum", F.sum( F.col("singleDayStay") ).over(eachDay) ) #how many admissions with los=1 on that day
                      .withColumn( "firstStay", F.when( (F.col("onDayOfFirstStay")==1) & (F.col("onDayOfFirstStaySum")==1), 1 ) #definitely first stay
                                                 .when( (F.col("onDayOfFirstStay")==1) & (F.col("onDayOfFirstStaySum")>1) &  #definitely first stay
                                                        (F.col("singleDayStay")==1) & (F.col("singleDayStaySum")==1), 1 ) #since discharged from los=1 first
                                                 .otherwise(0) )) #the value of 0 includes both true 'not first admissions' but also 'impossible to know if first admission'
    return staysDF
                                    
def add_column_prior(staysDF, column="providerSepticShockAnnualVolume", who="ORGNPINM", when="THRU_DT_YEAR", gapFill=None):
    '''Adds the column's value from the prior year at the provider (stays) grain.
    Thin wrapper over utilitiesF.add_column_prior with provider-level defaults
    (who=ORGNPINM, when=THRU_DT_YEAR); the shared logic lives in utilities.py.
    A null in the prior column means unobserved -- the provider's first observed year,
    where we cannot tell "no activity" from "not yet in the data". For a >1-year gap the
    provider provably existed (it bills on both sides), so the missing year had a real
    volume of 0: pass gapFill=0 for count columns (the provider*AnnualVolume columns)
    to record that. Leave gapFill=None (the default) for proportion/index columns, where a
    gap year is undefined rather than zero. Do not coalesce first-year nulls to 0 downstream.'''
    return utilitiesF.add_column_prior(staysDF, column=column, who=who, when=when, gapFill=gapFill)
     
def add_orgnpinm_column_prior_year(staysDF, column="providerSepticShockAnnualVolume", gapFill=None):
    '''For each hospital and year it addes a column of the variable column for that hospital but from the prior year.
    Pass gapFill=0 for count/volume columns so a >1-year gap records a true 0 rather than null
    (see add_column_prior); leave gapFill=None for proportion/index columns (e.g. provider*Mean).'''
    return add_column_prior(staysDF, column=column, who="ORGNPINM", when="THRU_DT_YEAR", gapFill=gapFill)


def _stay_keys(claimType):
    '''Stay-identity columns for a given claim type. Matches the partitioning used by
    propagate_stay_info / get_unique_stays so a "stay" means the same thing across this
    module. IP stays span multiple interim claims that share ADMSN_DT_DAY; the other
    claim types are keyed on THRU_DT_DAY.'''
    if claimType == "ip":
        return ["DSYSRTKY", "PROVIDER", "ORGNPINM", "ADMSN_DT_DAY"]
    return ["DSYSRTKY", "PROVIDER", "ORGNPINM", "THRU_DT_DAY"]


def _per_stay_index(baseDF, claimType, label):
    '''Reduces a base claim DF to one row per stay for the source/destination index.
    Carries (a) the union of losDays across the stay's constituent claims and (b) a
    stay-identity struct used by add_source_and_destination_info for self-exclusion.
    Deliberately does NOT call get_unique_stays: the index only needs the days covered
    and a stable stay key, so groupBy + array_distinct(flatten(...)) is sufficient and
    skips the propagate_stay_info + row_number pass. Requires losDays on the input
    (see baseF.add_losDays).

    The 4th stay key (ADMSN_DT_DAY for ip, THRU_DT_DAY otherwise) is aliased to a
    uniform "stayDay" field inside otherStayKey so the six per-source indices share a
    struct schema and can be unionByName'd.

    otherStayKey also carries the claim type ("ip"/"snf"/"hosp" -- the source type, NOT the
    ipRehab/ipLtc/ipOther label, so an ip stay is "self" whichever label its hospital earned) as a
    5th field, because the other four do not always identify a stay uniquely across types: under
    swing-bed billing a SNF segment can share the beneficiary, provider, NPI AND day with the ip
    stay it converts to, and without the type field add_source_and_destination_info's
    self-exclusion discarded that genuine SNF source as "the stay itself".'''
    keys = _stay_keys(claimType)
    return (baseDF.groupBy(*keys)
                  .agg(F.array_distinct(F.flatten(F.collect_list("losDays"))).alias("losDays"))
                  .select("DSYSRTKY",
                          F.struct(F.col(keys[0]).alias("DSYSRTKY"),
                                   F.col(keys[1]).alias("PROVIDER"),
                                   F.col(keys[2]).alias("ORGNPINM"),
                                   F.col(keys[3]).alias("stayDay"),
                                   F.lit(claimType).alias("claimType")).alias("otherStayKey"),
                          "losDays",
                          F.lit(label).alias("claimType")))


_SOURCE_DEST_PRIORITY = ("hosp", "ipRehab", "snf", "ipLtc", "ipOther")

#every non-null value of thruDestination: the settings above, then the home and died fallbacks of
#add_source_and_destination_info, so a setting added above also gets its add_provider_thruDestination_info columns
_THRU_DESTINATIONS = _SOURCE_DEST_PRIORITY + ("home", "died")


def _has_setting(otherCol):
    '''True when the overlap array for a day holds at least one setting. Kept separate from
    _resolve_setting because add_source_and_destination_info tests the same arrays twice: once
    to pick a label and once to decide which day the destination came from.'''
    return F.col(otherCol).isNotNull() & (F.size(F.col(otherCol)) > 0)


def _resolve_setting(otherCol):
    '''Reduces the array of overlapping claim-type labels to a single label using the
    fixed priority order in _SOURCE_DEST_PRIORITY. Returns "home" when no other stay
    overlaps the day, and also when the array holds only labels outside the priority order,
    so a label that get_otherStays indexes but the priority order omits degrades to "home"
    rather than to a null setting.'''
    expr = F.when(~_has_setting(otherCol), F.lit("home"))
    for label in _SOURCE_DEST_PRIORITY:
        expr = expr.when(F.array_contains(F.col(otherCol), label), F.lit(label))
    return expr.otherwise(F.lit("home"))


def get_hhaPeriods(cmsDFS, maxGap=14):
    '''Returns the home health periods of care, one row per period: DSYSRTKY, ADMSN_DT_DAY (its first visit),
    THRU_DT_DAY (its last day of care) and hhaVisitDays (its visit days, sorted). A period is a beneficiary's visit days
    at most maxGap days apart, across claims and agencies, with no ip, snf or hospice admission between them; the care of
    a still a patient claim (STUS_CD 30) reaches its through date, unless an admission falls from its last visit to
    through. Pass it to baseF.add_days_at_home_info in place of the hha claims.
    Reads cmsDFS["hhaBase"] (DSYSRTKY, CLAIMNO, THRU_DT, THRU_DT_DAY, STUS_CD), cmsDFS["hhaRevenue"] (DSYSRTKY,
    CLAIMNO, THRU_DT, REV_CNTR, REV_DT) and ADMSN_DT_DAY of cmsDFS["ipBase"], ["snfBase"] and ["hospBase"].'''
    #the claims cannot date the care: their only start date, HHSTRTDT, is the start of care carried over every
    #recertification (years back), filled on 99.7% of the 2019 claims, 7% of 2020 and none of 2021 (OSC data tests),
    #and from 2020 a claim is a 30-day payment period, not an episode; the visit lines date each visit. 99.2% of the
    #gaps between a claim's visits are at most 14 days (2018), and the periods keep 54-56 days a period over 2019-2021
    #while the claims' spans fell from 48 to 29 days
    claimKeys = ["DSYSRTKY", "CLAIMNO", "THRU_DT"]
    claims = cmsDFS["hhaBase"].select(*claimKeys, "THRU_DT_DAY", "STUS_CD")
    #a visit dated after its claim's through date is misdated (0.01-0.02% of the claims), and a claim the base dropped
    #(not FFS, dated after death) keeps none of its visits
    visits = (cmsDFS["hhaRevenue"].filter(revenueF.get_hhaVisitCondition())
                                  .select(*claimKeys, utilitiesF.get_dayNumber("REV_DT").alias("day"))
                                  .join(claims, on=claimKeys, how="inner")
                                  .filter(F.col("day") <= F.col("THRU_DT_DAY")))
    admissions = (reduce(lambda x, y: x.unionByName(y),
                         [cmsDFS[k].select("DSYSRTKY", F.col("ADMSN_DT_DAY").alias("day")) for k in ("ipBase", "snfBase", "hospBase")])
                  .dropna()
                  .distinct())
    #a still a patient claim is followed by the next period's claim (its through date is 1-7 days after the last visit
    #in 65% of them, 2018), so its care runs to through and the gap to the next visit counts from there; an admission
    #from the last visit's day to through means the patient left for the facility
    lastVisits = (visits.filter(F.col("STUS_CD") == 30)
                        .groupBy(*claimKeys, "THRU_DT_DAY")
                        .agg(F.max("day").alias("lastVisit")))
    admitted = (lastVisits.join(admissions, on="DSYSRTKY", how="inner")
                          .filter(F.col("day").between(F.col("lastVisit"), F.col("THRU_DT_DAY")))
                          .select(*claimKeys))
    toThrough = (lastVisits.join(admitted, on=claimKeys, how="left_anti")
                           .select("DSYSRTKY", F.col("lastVisit").alias("day"), F.col("THRU_DT_DAY").alias("end"),
                                   F.lit(None).cast("int").alias("visit")))
    care = (visits.select("DSYSRTKY", "day").distinct()
                  .select("DSYSRTKY", "day", F.col("day").alias("end"), F.col("day").alias("visit"))
                  .unionByName(toThrough)
                  .withColumn("isAdmission", F.lit(0)))
    breaks = (admissions.join(care.select("DSYSRTKY").distinct(), on="DSYSRTKY", how="left_semi")
                        .select("DSYSRTKY", "day", F.lit(None).cast("int").alias("end"), F.lit(None).cast("int").alias("visit"),
                                F.lit(1).alias("isAdmission")))
    #an admission on a visit's day comes after the visit, which ends the period before it
    eachBeneficiary = Window.partitionBy("DSYSRTKY").orderBy("day", "isAdmission")
    events = (care.unionByName(breaks)
                  .withColumn("endBefore", F.max("end").over(eachBeneficiary.rowsBetween(Window.unboundedPreceding, -1)))
                  .withColumn("admissions", F.sum("isAdmission").over(eachBeneficiary.rowsBetween(Window.unboundedPreceding, 0)))
                  .filter(F.col("isAdmission") == 0))
    #the rows of a day sort in any order: the first is new or not as the rows before the day say, the others never are,
    #so each lands in the same period whatever the order
    previous = F.lag("admissions").over(eachBeneficiary)
    new = previous.isNull() | (F.col("admissions") > previous) | (F.col("day") - F.col("endBefore") > maxGap)
    return (events.withColumn("period", F.sum(new.cast("int")).over(eachBeneficiary.rowsBetween(Window.unboundedPreceding, 0)))
                  .drop("endBefore", "admissions", "isAdmission")
                  .groupBy("DSYSRTKY", "period")
                  .agg(F.min("day").alias("ADMSN_DT_DAY"), F.max("end").alias("THRU_DT_DAY"),
                       F.array_sort(F.collect_set("visit")).alias("hhaVisitDays"))
                  .drop("period"))

def get_otherStays(cmsDFS, persistFlag=False, persistLocation=StorageLevel.MEMORY_AND_DISK):
    '''Returns one row per beneficiary with an otherStays array holding every stay they had in any
    setting: cmsDFS["ipBase"] (split into ipRehab / ipLtc / ipOther by the rehabilitation and
    ltcHospital flags), cmsDFS["snfBase"] and cmsDFS["hospBase"] (hospice). Each source is collapsed
    to one row per stay via _per_stay_index, so every entry carries its own stay identity
    (otherStayKey) and the days it covered (losDays).

    Home health is deliberately NOT indexed. HHA claims carry no admission date of their own -- the
    only start date on the file is HHSTRTDT, which add_admission_date_info does not make one --
    and that field is filled on 99.7% of the 2019 claims but 7% of 2020 and none of 2021 (the OSC
    data tests, tests/data/test_home_health.py); where filled it is the start of care, carried over
    every recertification, so it spans years rather than the episode. The hha claims get no
    ADMSN_DT or losDays (cms.utilities.add_preliminary_info); get_hhaPeriods builds the periods of
    care from the visits.
    Restoring hha means indexing those periods here AND adding hha back to _SOURCE_DEST_PRIORITY;
    see add_source_and_destination_info for why home health also does not fit the day-overlap
    model that the other settings use.

    This is the index add_source_and_destination_info probes to decide what a stay was admitted from
    and discharged to. It depends only on cmsDFS -- not on staysDF and not on claimType -- so it is
    the same index for every stays dataframe of a project. Building it aggregates the whole ip + snf +
    hospice base, so a project that calls add_source_and_destination_info more than once (e.g.
    once for the sending stays and once for the receiving stays of a transfer) should build it once
    here and pass it to each call as otherStaysDF rather than have every call rebuild it.

    persistFlag: persist the index before returning it, for exactly that case -- it is then computed
    once and read from the cache by every call it is passed to. No count() is done to force it: the
    cache fills on the first action that needs it anyway, and forcing it here would only add a spark
    job. The index holds one array per beneficiary of every stay they ever had, with the days each
    covered, so it is wider than its row count suggests; MEMORY_AND_DISK spills rather than fails,
    but check the storage tab if it spills heavily -- the cache can then cost more than the rebuild.

    Assumes cmsDFS["ipBase"], cmsDFS["snfBase"] and cmsDFS["hospBase"] have losDays
    (baseF.add_losDays), and that cmsDFS["ipBase"] has the rehabilitation and ltcHospital flags.
    cmsDFS["hhaBase"] is not read.'''
    ip = cmsDFS["ipBase"]
    sources = [
        _per_stay_index(ip.filter(F.col("rehabilitation") == 1), "ip", "ipRehab"),
        _per_stay_index(ip.filter(F.col("ltcHospital") == 1),    "ip", "ipLtc"),
        _per_stay_index(ip.filter((F.col("rehabilitation") == 0) &
                                  (F.col("ltcHospital") == 0)),  "ip", "ipOther"),
        _per_stay_index(cmsDFS["snfBase"],  "snf",  "snf"),
        _per_stay_index(cmsDFS["hospBase"], "hosp", "hosp"),
    ]
    otherStaysDF = (reduce(lambda x, y: x.unionByName(y), sources)
                    .groupBy("DSYSRTKY")
                    .agg(F.collect_list(F.struct("otherStayKey", "losDays", "claimType"))
                          .alias("otherStays")))
    if (persistFlag):
        otherStaysDF.persist(persistLocation)
    return otherStaysDF


def add_source_and_destination_info(staysDF, cmsDFS, claimType="ip", otherStaysDF=None):
    '''Adds admissionSource, admissionSourceLag, thruDestination and thruDestinationLag to staysDF by
    checking, per stay, whether the beneficiary has any OTHER stay whose days cover the stay's source
    window or its destination window.

    The rule depends on claimType:
      * ip (and any type with a real admission date): source = ADMSN_DT_DAY or the day BEFORE it,
        destination = THRU_DT_DAY or the day AFTER it. An other stay counts when its losDays contains
        the day being tested. Each window is two days because the neighbouring stay is routinely dated
        a day off the boundary rather than on it -- a post-acute stay begins the day after the acute
        discharge, a transferring hospital's stay ends the day before the receiving admission -- and a
        one-day window scored those as "home", the fallback, which is indistinguishable from a genuine
        discharge home or admission from home. The two windows reach in opposite directions, each
        away from its own stay, so they stay consistent across a transfer: the sending stay's
        destination and the receiving stay's source find each other whether the two are dated on the
        same day or a day apart. A one-day stay does not take a stay that starts that day and continues
        past it as its source (the patient went there), nor a stay that ended that day as its destination
        (the patient came from there).
      * op: a visit is a single day (its through date, THRU_DT_DAY) with no admission date, so both
        questions are asked about the same day and bare overlap cannot tell source from destination
        -- direction comes from which way the other stay extends past the visit day. An other stay
        counts as the source only if its losDays contains BOTH THRU_DT_DAY - 1 AND THRU_DT_DAY: the
        patient was in that setting right up to the visit. A stay that ended the day before is NOT a
        source -- the patient had already left it and came to the ED from home. It counts as the
        destination when it continues past the visit day (contains THRU_DT_DAY AND THRU_DT_DAY + 1)
        or STARTS on the visit day (contains THRU_DT_DAY but not THRU_DT_DAY - 1): a stay beginning
        on the visit day can only be a place the patient went to, never came from, which is what
        keeps a same-day admission -- even one discharged or dying the same day -- out of the source
        and in the destination. A stay starting the day after (contains THRU_DT_DAY + 1 but not
        THRU_DT_DAY, the after-midnight admission) is the destination's fallback tier, with lag 1.
        A stay that merely ends on the visit day is NOT a destination -- it is the source, seen from
        the other side. Because the conditions look in opposite directions, admissionSource and
        thruDestination can differ for op. op stays need no ADMSN_DT_DAY column.

    The per-beneficiary index of those other stays comes from get_otherStays (see there for how it is
    built). The current stay is then excluded by comparing otherStayKey against the current row's
    stay-key struct -- without this, every stay would trivially "overlap itself" and
    admissionSource/thruDestination could never be "home" for the row's own claim type. (op is not in
    the index, so an op staysDF never self-collides; the exclusion still matters when staysDF is one of
    the indexed types.) The key includes the claim type, so "self" means a same-type identity match
    only: a stay of another type sharing the beneficiary, provider, NPI and day -- a swing-bed SNF
    segment ending the day its ip stay begins, at a facility billing both under the same IDs -- is a
    genuine neighbouring stay, not this one, and stays matchable (see _per_stay_index).

    Each side is resolved a day at a time, not over its pooled two-day window: the day ON the stay's
    own boundary decides, and the day beyond it is consulted only when nothing covers the boundary
    day. Proximity therefore outranks _SOURCE_DEST_PRIORITY, which now breaks ties only among
    settings sharing a day. Pooling the two days instead would let the priority order pick a setting
    a day away over one on the boundary itself -- a hospice election on day+1 outranking a SNF
    admission on the discharge day -- which is not what a source or a destination means.

    admissionSourceLag and thruDestinationLag record which day supplied the answer: 0 for the stay's
    own boundary day, 1 for the day beyond it, null when no other stay was matched (the setting is
    then "home", or "died" for thruDestination). Both count days away from the boundary, so neither is signed -- the direction is fixed
    by which column it is. They are what make the two-day windows auditable after the fact: the lag-1
    matches are the ones a narrower definition would drop, and for an acute setting they may be an
    early readmission or bounce-back rather than a transfer.

    Resolution priority when multiple settings overlap the same day (see
    _SOURCE_DEST_PRIORITY):
        hosp > ipRehab > snf > ipLtc > ipOther
    falling back to "home" when nothing overlaps.

    thruDestination has one more fallback before "home": "died", when the beneficiary's death date is
    on or before the discharge day (DEATH_DT_DAY <= THRU_DT_DAY). Without it an in-hospital death
    resolved "home" -- indistinguishable from a genuine home discharge, and a structural disagreement
    with STUS_CD 20 in the very validation this column exists for. The died check deliberately runs
    AFTER the overlap tiers: a same-day transfer whose patient dies at the receiving hospital is
    still a transfer for the sending stay, and a discharge to hospice followed by death there is
    still "hosp". Death on THRU_DT_DAY + 1 stays "home": the patient may genuinely have been
    discharged home and died there the next day, so "home" is the honest answer and the lag-1 tier
    does not extend to death. thruDestinationLag is null for "died", like "home". admissionSource
    has no died analog -- a stay cannot be admitted from death.

    Both fallbacks are censored at the edges of the loaded data. Claims files are organized by
    through year, so a discharge on the pull's last observable day cannot see a next-day
    destination claim, and an admission on the first observable day cannot see a prior-day source
    claim: "home" there would be an artifact of the pull, not a measurement. When the boundary day
    being tested reaches outside [firstObservableDay, lastObservableDay] -- constant columns stamped
    on every base claim by utilities.add_preliminary_info from the yearI/yearF of the pull -- the
    would-be "home" becomes null instead. Only the fallback is censored: a setting matched on the
    boundary day itself, and a death on it, are actually observed and are kept. The lag columns are
    null for a censored row, as for any unmatched row. Null observable-day columns disable the
    censoring. Neighbouring stays that straddle the edge (eg a destination stay admitted before but
    discharged after lastObservableDay, whose claim is filed in the uncovered year) are a milder,
    unmarked version of the same censoring that decays with distance from the edge; only the fully
    censored boundary day is marked.

    Home health is not among the settings: see get_otherStays for why it is not indexed. Beyond the
    missing HHSTRTDT, home health does not fit this model even in principle -- it is a service
    delivered at home rather than a place a patient is discharged to, so a beneficiary receiving it
    belongs in "home" here, and whether they received it is a separate question this column does not
    answer. Nothing in this function may read STUS_CD: thruDestination is the independent measurement
    that the discharge status code is validated against, and sourcing it from that code would make
    any agreement between the two circular. "died" does not break this: it comes from the MBSF death
    date (DEATH_DT_DAY, validated V_DOD_SW dates joined by baseF.add_mbsf_info), not from the claim's
    discharge status, so agreement with STUS_CD 20 remains a real check.

    Assumes:
      * staysDF is at stay granularity (post get_unique_stays) and has DSYSRTKY, PROVIDER, ORGNPINM,
        THRU_DT_DAY, and -- for ip -- ADMSN_DT_DAY.
      * staysDF has DEATH_DT_DAY (joined from the MBSF by baseF.add_mbsf_info; null while the
        beneficiary is alive, which leaves the died branch false). The standard pipeline
        (utilities.add_preliminary_info) does that join for both ip and op via
        baseF.add_beneficiary_info.
      * staysDF has firstObservableDay and lastObservableDay (stamped by
        utilities.add_preliminary_info; null disables the edge censoring).
      * Every source DF in cmsDFS has losDays (baseF.add_losDays).
      * cmsDFS["ipBase"] has the rehabilitation and ltcHospital flags.
      * claimType selects the stay key used to identify staysDF rows (and therefore
        the self-exclusion key) and the admission-day column. Defaults to "ip".
      * otherStaysDF (optional) is a prebuilt index from get_otherStays. Pass it when
        this function is called more than once in a project, so the index -- an
        aggregation over the whole ip/snf/hha/hospice base -- is built once instead of
        once per call. When it is None the index is built here from cmsDFS, which is
        the previous behavior; cmsDFS is then the only source of the index and is
        otherwise unused.

    Limitation: for ip, day-level overlap is symmetric -- a prior stay that ends on the
    current admission day and a concurrent stay that starts on it are not
    distinguishable here, nor at the through day, except on a one-day stay (above). op
    sidesteps this by reading direction off the other stay's endpoints relative to the
    visit day.
    The two-day windows do not change this: they add a second day to test, but the test
    on each day is still bare overlap, so a stay merely running alongside this one counts
    the same as one the patient actually came from or went to.

    Note on the get_unique_stays dedup: the four source/destination columns are added here,
    AFTER the dedup, and propagate_stay_info would skip them anyway (it only max()es
    numeric columns, and these are strings). That is fine for ip: the source lookup is
    keyed on ADMSN_DT_DAY, which is the ip stay partition key, so every claim of the stay
    would resolve the same admissionSource and the surviving row's value is the stay's
    value. For op the windows are keyed on THRU_DT_DAY, the op stay partition key, so the
    same holds.'''
    otherStaysDF = get_otherStays(cmsDFS) if otherStaysDF is None else otherStaysDF

    keys = _stay_keys(claimType)
    current_stay_key = F.struct(F.col(keys[0]).alias("DSYSRTKY"),
                                F.col(keys[1]).alias("PROVIDER"),
                                F.col(keys[2]).alias("ORGNPINM"),
                                F.col(keys[3]).alias("stayDay"),
                                F.lit(claimType).alias("claimType"))
    not_self = lambda x: x.otherStayKey != current_stay_key

    #the source (admission) and destination (through) conditions on another stay's losDays. op has no
    #admission date and is a single-day visit: both sides test the same day, so direction comes from
    #which way the other stay extends past it (see docstring). The op source keeps its single
    #continuity tier -- a stay ending the day before is home, not a source -- so onAdmissionPrev
    #stays constant false, which keeps the two arrays in the schema for every claim type and lets
    #the resolution below fall straight through to the boundary-day answer. The op destination is
    #tiered like ip: tier 0 is a stay continuing past the visit day or starting on it, tier 1 a
    #stay starting the day after. onThruNext needs no "lacks THRU_DT_DAY" guard: losDays are
    #contiguous, so a stay covering both days is already caught by tier 0, and tier 1 is only
    #consulted when tier 0 is empty. everything else tests its single real admission/through day.
    if claimType == "op":
        thru = F.col("THRU_DT_DAY")
        onAdmission     = lambda x: F.array_contains(x.losDays, thru - 1) & F.array_contains(x.losDays, thru)
        onAdmissionPrev = lambda x: F.lit(False)
        onThru          = lambda x: F.array_contains(x.losDays, thru) & (F.array_contains(x.losDays, thru + 1) |
                                                                         ~F.array_contains(x.losDays, thru - 1))
        onThruNext      = lambda x: F.array_contains(x.losDays, thru + 1)
        sourceDay       = thru
    else:
        (admission, through) = (F.col("ADMSN_DT_DAY"), F.col("THRU_DT_DAY"))
        #on a one-day stay both boundaries are the same day, so overlap alone would give every neighbouring stay as both
        #source and destination, but the other stay's endpoints tell them apart: one starting that day and running on is
        #where the patient went, one that ran up to that day and ended is where the patient came from. Two one-day stays
        #stay symmetric, nothing says which came first, and a stay running on both sides of the day counts for both
        isOneDay = through == admission
        wentThereSameDay     = lambda x: (isOneDay & ~F.array_contains(x.losDays, admission - 1) &
                                          F.array_contains(x.losDays, admission + 1))
        cameFromThereSameDay = lambda x: (isOneDay & F.array_contains(x.losDays, through - 1) &
                                          ~F.array_contains(x.losDays, through + 1))
        onAdmission     = lambda x: F.array_contains(x.losDays, admission) & ~wentThereSameDay(x)
        onAdmissionPrev = lambda x: F.array_contains(x.losDays, admission - 1)
        onThru          = lambda x: F.array_contains(x.losDays, through) & ~cameFromThereSameDay(x)
        onThruNext      = lambda x: F.array_contains(x.losDays, through + 1)
        sourceDay       = admission

    staysDF = (staysDF
               .join(otherStaysDF, on="DSYSRTKY", how="left_outer")
               .withColumn("otherStaysOnAdmission",
                   F.array_distinct(
                       F.filter(F.col("otherStays"),
                                lambda x: not_self(x) & onAdmission(x))
                        .getField("claimType")))
               .withColumn("otherStaysOnAdmissionPrev",
                   F.array_distinct(
                       F.filter(F.col("otherStays"),
                                lambda x: not_self(x) & onAdmissionPrev(x))
                        .getField("claimType")))
               .withColumn("admissionSource",
                   F.when(_has_setting("otherStaysOnAdmission"), _resolve_setting("otherStaysOnAdmission"))
                    .when(_has_setting("otherStaysOnAdmissionPrev"), _resolve_setting("otherStaysOnAdmissionPrev"))
                    .when(sourceDay <= F.col("firstObservableDay"), F.lit(None))
                    .otherwise(F.lit("home")))
               .withColumn("admissionSourceLag",
                   F.when(_has_setting("otherStaysOnAdmission"), F.lit(0))
                    .when(_has_setting("otherStaysOnAdmissionPrev"), F.lit(1)))
               .withColumn("otherStaysOnThru",
                   F.array_distinct(
                       F.filter(F.col("otherStays"),
                                lambda x: not_self(x) & onThru(x))
                        .getField("claimType")))
               .withColumn("otherStaysOnThruNext",
                   F.array_distinct(
                       F.filter(F.col("otherStays"),
                                lambda x: not_self(x) & onThruNext(x))
                        .getField("claimType")))
               .withColumn("thruDestination",
                   F.when(_has_setting("otherStaysOnThru"), _resolve_setting("otherStaysOnThru"))
                    .when(_has_setting("otherStaysOnThruNext"), _resolve_setting("otherStaysOnThruNext"))
                    .when(F.col("DEATH_DT_DAY") <= F.col("THRU_DT_DAY"), F.lit("died"))
                    .when(F.col("THRU_DT_DAY") >= F.col("lastObservableDay"), F.lit(None))
                    .otherwise(F.lit("home")))
               .withColumn("thruDestinationLag",
                   F.when(_has_setting("otherStaysOnThru"), F.lit(0))
                    .when(_has_setting("otherStaysOnThruNext"), F.lit(1))))
    return staysDF


def drop_unused_columns(staysDF):
    '''Drops columns that are no longer needed once a claim/stay has been fully enriched, so they do
    not ride through the remaining shuffles or land in a written parquet. drop() ignores any name a
    given pipeline never created, so this is safe to call at more than one point in a pipeline.

    Two groups:
      * raw CMS base columns and intermediate enricher columns (ICD_DGNS_CD*, the *Dgns/*Prcdr flag
        inputs, the *All array columns, ...). Present on the base claims, so call this early -- before
        get_stays -- to keep them out of the get_stays join/windows.
      * the stay source/destination arrays otherStays / otherStaysOnAdmission /
        otherStaysOnAdmissionPrev / otherStaysOnThru / otherStaysOnThruNext.
        add_source_and_destination_info consumes these into admissionSource / admissionSourceLag /
        thruDestination / thruDestinationLag, so once
        that has run they are dead weight; being arrays of structs they also surface as arrow_list
        columns in R. They exist only AFTER add_source_and_destination_info, so drop them with a call
        placed after it (they are still un-prefixed there; get_transfers would later rename them to
        from*/to*, which is why dropping on the stays side keeps them out of the transfers parquet).'''
    dropColumns = (list(map(lambda x: f"ICD_DGNS_CD{x}",range(1,26))) + #some of these are in IP some are in OP claims, this is not a problem
               list(map(lambda x: f"CLM_POA_IND_SW{x}", range(1,26))) +
               list(map(lambda x: f"ICD_DGNS_E_CD{x}",range(1,13))) +
               list(map(lambda x: f"CLM_E_POA_IND_SW{x}", range(1,13))) +
               list(map(lambda x: f"ICD_PRCDR_CD{x}",range(1,26))) +
               list(map(lambda x: f"PRCDR_DT{x}",range(1,26))) +
               list(map(lambda x: f"CLM_CARE_IMPRVMT_MODEL_CD{x}", range(1,5))) +
               list(map(lambda x: f"CLM_NEXT_GNRTN_ACO_IND_CD{x}", range(1,6))) +
               list(map(lambda x: f"RSN_VISIT_CD{x}", range(1,4))) +
                ["FST_DGNS_E_CD", "RIC_CD", "QUERY_CD","FREQ_CD","NOPAY_CD","PMT_AMT","PRPAYAMT",
                 "PRPAY_CD","TOT_CHRG","ACTIONCD", "AT_UPIN", "AT_NPI", "AT_PHYSN_SPCLTY_CD", "OP_UPIN", "OP_NPI",
                 "OP_PHYSN_SPCLTY_CD", "OT_UPIN", "OT_NPI", "OT_PHYSN_SPCLTY_CD",
                 "RNDRNG_PHYSN_NPI", "RNDRNG_PHYSN_SPCLTY_CD", "MCOPDSW",
                 "TOT_CHRG", "PER_DIEM", "DED_AMT", "COIN_AMT", "BLDDEDAM","PCCHGAMT",
                "NCCHGAMT", "PPS_CPTL", "CPTL_FSP", "CPTLOUTL", "DISP_SHR", "IME_AMT", "CPTL_EXP", "HLDHRMLS",
                "UTIL_DAY", "COIN_DAY", "LRD_USE", "NUTILDAY", "BLDFRNSH", "NCOVFROM", "NCOVTHRU", "EXHST_DT","OUTLRPMT",
                "CLM_TRTMT_AUTHRZTN_NUM", "CLM_PRCR_RTRN_CD", "CLM_IP_LOW_VOL_PMT_AMT", "CLM_BNDLD_MODEL_1_DSCNT_PCT",
                 "CLM_BASE_OPRTG_DRG_AMT", "CLM_VBP_PRTCPNT_IND_CD", "CLM_VBP_ADJSTMT_PCT",
                "CLM_HRR_PRTCPNT_IND_CD", "CLM_HRR_ADJSTMT_PCT", "CLM_MODEL_4_READMSN_IND_CD", "CLM_UNCOMPD_CARE_PMT_AMT",
                "CLM_BNDLD_ADJSTMT_PMT_AMT", "CLM_VBP_ADJSTMT_PMT_AMT", "CLM_HRR_ADJSTMT_PMT_AMT",
                "EHR_PYMT_ADJSTMT_AMT", "PPS_STD_VAL_PYMT_AMT", "FINL_STD_AMT", "HAC_PGM_RDCTN_IND_SW",
                "EHR_PGM_RDCTN_IND_SW", "CLM_SITE_NTRL_PYMT_CST_AMT", "CLM_SITE_NTRL_PYMT_IPPS_AMT",
                "CLM_FULL_STD_PYMT_AMT", "CLM_SS_OUTLIER_STD_PYMT_AMT", "ACO_ID_NUM", "FI_NUM",
                "PTB_DED", "PTB_COIN", "PRVDRPMT", "BENEPMT", "RFR_PHYSN_NPI", "RFR_PHYSN_SPCLTY_CD",
                "CLM_OP_TRANS_TYPE_CD", "CLM_OP_ESRD_MTHD_CD", "prcdrCodeAll", "dgnsCodeAll",
                "rehabilitation", "rehabilitationFromTaxonomyAll", "rehabilitationFromTaxonomyPrimary", "rehabilitationFromCCN",
                       "pediatricHospital", "psychiatricHospital", "ltcHospital",
                #intermediate Dgns/Prcdr/Drg flag columns, no longer needed once their corresponding condition flag has been computed
                #(drop() ignores any that a given pipeline did not create)
                "ishStrokeDgns", "ishStrokeDrg", "septicShockDgns", "shockDgns",
                "acuteRespiratoryFailureDgns", "acuteRespiratoryFailurePrcdr",
                "acuteNeurologicalFailureDgns", "acuteNeurologicalFailurePrcdr",
                "coagulopathyDgns", "acuteHepaticInjuryFailureDgns",
                "acuteRenalInjuryFailureDgns", "acuteRenalInjuryFailurePrcdr", "acidosisDgns",
                "imvPrcdr", "ecmoPrcdr", "rrtPrcdr", "endoscopyPrcdr", "intubationPrcdr",
                "tracheostomyPrcdr", "pegPrcdr", "pegDgns", "dbsPrcdr", "ccvPrcdr",
                "evtPrcdr", "evtDrg", "tpaPrcdr", "tpaDgns", "tpaDrg",
                #intermediate array columns, no longer needed once the flags/aggregations derived from them have been computed
                "poaCodeAll", "dgnsPoaCodeAll", "hcpcsCodeAll", "dbsCptCodes",
                "dgnsList", "parkinsonsList", "losDays",
                #stay source/destination arrays, consumed by add_source_and_destination_info into
                #admissionSource/admissionSourceLag/thruDestination/thruDestinationLag; drop after that
                #call (see docstring)
                "otherStays", "otherStaysOnAdmission", "otherStaysOnAdmissionPrev",
                "otherStaysOnThru", "otherStaysOnThruNext"])
    return staysDF.drop(*dropColumns)


def add_comorbidity_info(staysDF, ipBase, opBase, claimType="ip", method="Glasheen2019", principalFromDay=None):
    '''Adds the prior hospitalization columns (hospitalizationsIn12Months, ..., see
    baseF.add_prior_hospitalization_info), the comorbidity condition flags (myocardialInfraction,
    congestiveHeartFailure, ...), aids, and comorbidityIndex to staysDF. claimType ("ip" or "op") is the
    setting of the stays.

    Requires staysDF to have DSYSRTKY, CLAIMNO, THRU_DT_DAY, ffsFirstMonth and the claimType's anchor
    _DAY and _MONTH columns (ip: ADMSN_DT, op: THRU_DT). principalFromDay (ip only), the name of a staysDF day
    column, also excludes the IP principal dgns through on [principalFromDay, THRU_DT_DAY], see
    comorbiditiesF.get_conditions.

    The day-level dgns indexes are built inline from ipBase/opBase via comorbiditiesF.get_dayDgnsDF, from the short
    term acute claims of ipBase only (baseF.get_shortTermInpatientOrganizationClaims) and all of opBase.
    If add_comorbidity_info is called multiple times in the same script, prefer building the
    indexes once and calling comorbiditiesF.get_conditions directly to avoid duplicated work.'''
    # a rerun would duplicate the flags on the join back
    existing = [c for c in list(comorbiditiesF.get_codes(method)) + ["aids"] if c in staysDF.columns]
    if existing:
        raise ValueError(f"add_comorbidity_info: the dataframe already has {', '.join(existing)}, drop them to recompute.")
    # get_conditions NULLs the flags when hospitalizationsIn12Months is NULL (under 12 months of FFS coverage), so
    # computing it here with the same claimType keeps that gate on the same stay and anchor date
    # the same short term acute ip claims for the hospitalizations and the dgns, as add_prior_hospitalization_info
    # counts only those
    ipBase = baseF.get_shortTermInpatientOrganizationClaims(ipBase)
    staysDF = baseF.add_prior_hospitalization_info(staysDF, ipBase, claimType=claimType)
    opDayDgnsDF = comorbiditiesF.get_dayDgnsDF(opBase)
    ipDayDgnsDF = comorbiditiesF.get_dayDgnsDF(ipBase)
    # "ip" excludes the IP principal dgns falling on the stay's THRU_DT_DAY (the admission reason isn't a
    # comorbidity of itself); "op" applies none, so an incidental same-day IP discharge counts for the OP visit
    conditions = comorbiditiesF.get_conditions(staysDF, opDayDgnsDF, ipDayDgnsDF,
                                               claimType=claimType, method=method, principalFromDay=principalFromDay)
    staysDF = staysDF.join(conditions,
                           on=["DSYSRTKY", "THRU_DT_DAY", "hospitalizationsIn12Months"] +
                              ([principalFromDay] if principalFromDay else []),
                           how="left_outer")
    return staysDF

def add_hospiceIn12Months(staysDF, hospBaseDF, claimType="ip"):
    '''Adds hospiceIn12Months: 1 if any hospice stay in hospBaseDF overlaps the 365 days ending on the anchor date
    of the stay (ip: admission date, op: through date), 0 if none, NULL if the beneficiary has less than
    12 months of FFS coverage before the anchor date.
    staysDF needs DSYSRTKY, CLAIMNO, ffsFirstMonth and the anchor's _DAY and _MONTH columns,
    hospBaseDF needs DSYSRTKY, ADMSN_DT_DAY and THRU_DT_DAY.'''
    anchorDay, anchorMonth = baseF._anchor_columns(claimType, "add_hospiceIn12Months")

    #hospice ADMSN_DT is HSPCSTRT (see baseF.add_admission_date_info), so a hospice stay is [hospice start, through date]
    hospBaseDF = hospBaseDF.select(F.col("DSYSRTKY"),
                                   F.col("ADMSN_DT_DAY").alias("hospStart"),
                                   F.col("THRU_DT_DAY").alias("hospEnd"))

    #overlap rather than through date alone, so a stay still running on the anchor date counts;
    #the window [anchor-364, anchor] is 365 days and includes the anchor day itself
    priorHospice = (hospBaseDF.join(staysDF.select("DSYSRTKY", "CLAIMNO", anchorDay),
                                    on="DSYSRTKY",
                                    how="inner")
                              .filter((F.col("hospStart") <= F.col(anchorDay)) &
                                      (F.col("hospEnd") >= F.col(anchorDay) - 364))
                              .select("DSYSRTKY", "CLAIMNO", anchorDay)
                              .distinct() #one row per stay, so the join back cannot duplicate stays
                              .withColumn("hospiceIn12Months", F.lit(1)))

    #without 12 months of FFS coverage a missing hospice claim cannot be read as no hospice, so NULL;
    #a NULL ffsFirstMonth also gives NULL
    staysDF = (staysDF.join(priorHospice,
                            on=["DSYSRTKY", "CLAIMNO", anchorDay],
                            how="left_outer")
                      .withColumn("hospiceIn12Months",
                                  F.when(F.col(anchorMonth) - F.col("ffsFirstMonth") >= 12,
                                         F.coalesce(F.col("hospiceIn12Months"), F.lit(0)))))
    return staysDF
