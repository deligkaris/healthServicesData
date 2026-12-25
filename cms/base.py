import pyspark.sql.functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import IntegerType
from .mbsf import add_ohResident
from .revenue import filter_claims, add_ed, add_mri, add_ct, get_revenue_info, get_hhaVisitCondition
from .claims import get_claims
from utilities import add_primaryTaxonomy, add_acgmeSitesInZip, add_acgmeProgramsInZip, get_daysInYearsPrior, usRegionFipsCodes, get_monthsInYearsPrior, get_dayNumber
import re
from functools import reduce

#CMS DUA email on my question about LDS claim numbers:
#"The Claim ID is set by a sequence. A Part A (Institutional) and a Part B (Professional) Claim could have the same ID. 
#However, Claim Type would be unique.
#The Claim ID is not reset by year or claim type. When a claim is added, the sequence is incremented."
#RESDAC email: 
#"CCW just got back to me - for the LDS claims, the CLAIMNO variable is reset to 1 each year.
#We recommend that both the bene_id and claim_id are used together to identify unique claims"
#my note:
#this means that I need to be very careful when I use claims from multiple years and when I join
#information from the revenue center and line files to base.
#only RIFs will include unique claim numbers and I suspect the CMS DUA staff member that responded to my question did not realize
#I was referring to LDS and not RIF, it seems that CCW is responsible for creating the LDS
#a page with LDS, RIF differences: https://resdac.org/articles/differences-between-rif-lds-and-puf-data-files
#they do not include the claimno reset in LDS though.....
# medpar resdac video: 
# 1) ip claims: diagnosis codes are on discharge, admitting diagnosis code is often symptom-based, and vague
# 2) ip claims: most diagnosis codes are firm, rule out diagnosis codes most often not noted at all on hospitalization
# 3) ip claims: larger hospitals may have better systems for their coders or at least better quality control
#               (eg in rural hospitals patients may apper to be healthier and with worse outcomes but this could be just
#                a result of differences in coding)
# 4) ip claims: each year dataset includes claims of that year's claim through date (in contrast with the medpar file)
# 5) ip claims: discharge dates may be different than claim through dates
# 6) ip claims: a hospital stay may be broken in more than 1 claim (same dsysrtky, same admission date, same provider) but it happens
#               rarely (so need to check if this affects the project)
# 7) general advice: always good to have clinicians, billers in your team but your hospital may be doing things differently than other
#                    hospitals! (eg differences in academic institutions versus community hospitals)
# 8) ip claims: present on admission codes, some hospitals are not required to report these (eg if they are in the PPS system)
# 9) ip claims: there are medical and surgical DRG codes, need to be very broad if the goal is to identify a clinical population,
#               perhaps use diagnostic codes to narrow down the DRG codes
# REDAC emails for CCN in claims:
#  I wanted to let you know that it is possible for a smaller hospital to use the CCN of its parent hospital rather than its own CCN when it submits 
#  claims to Medicare. 
#  Our analysts do not know of a single, clear way of identifying these claims. One option they have suggested is to pull the ZIP Code 
#  for the claim's CCN from an outside source (for example, the Provider Of Services file) and compare it to the claim service facility ZIP 
#  Code on the claim. A difference between the two ZIP Codes could indicate that a smaller hospital used its parent hospital’s CCN, though 
#  this strategy would not help identify these cases if the hospitals were located in the same ZIP Code.
#  We do not know how often this occurs – this question is probably its own analytic research question that would likely require RIF data to answer. 
#  Unfortunately, we do not have this information, and our analysts have not performed research on quantifying the frequency with which this occurs.
#  From our understanding, the NPI used will depend upon how the parent and subpart are set up to conduct business. We would recommend 
#  reviewing the NPI Fact Sheet for more information.
#  I would recommend reviewing the following resources:
#  https://resdac.org/articles/how-identify-hospital-claims-emergency-room-visits-medicare-claims-data
#  https://resdac.org/videos/using-carrier-and-outpatient-files
#  https://resdac.org/videos/hospitalization-information-inpatient-file-and-medpar
# Note from Resdac:
#   I wanted to be sure we were talking about the same files, because the distinction between organizational NPI in non-institutional vs institutional 
#   claims differs. 
#   The ORG_NPI linked in the original email (https://resdac.org/cms-data/variables/national-provider-identifier-npi-organization) is for a 
#   variable found in the ACO files, not in the FFS claims files.
#   On an institutional claim, the ORG_NPI_NUM (https://resdac.org/cms-data/variables/organization-or-group-npi-number) is the NPI number assigned 
#   to uniquely identify the institutional provider certified by Medicare to 
#   provide services to the beneficiary. This number (ORG_NPI_NUM) can be linked to the NPI NPPES downloadable file 
#   https://download.cms.gov/nppes/NPI_Files.html to obtain additional information on the organization. 
#   In the FFS claims, there’s also the claim service location NPI (SRVC_LOC_NPI_NUM), which is the National Provider Identifier (NPI) of the 
#   location where the services were provided. 
#   The billing provider NPI (https://resdac.org/cms-data/variables/billing-provider-npi) that was linked in your original email is a 
#   variable found in the Medicaid TAF data - not in the FFS claims data.
#   When looking at variables, you’ll want to be sure you are looking at the correct data dictionaries. I find it’s easiest to download the FFS claims 
#   dictionaries from the CCW website: https://www2.ccwdata.org/web/guest/data-dictionaries
#   The FFS Medicare institutional claims files do not contain a billing NPI field.
#   Lastly, this information differs when using the non-institutional claims files (Carrier).
#   If using Carrier: The organizational NPI number in the Carrier file is almost always empty. Per the CMS claims processing manual
#   https://www.cms.gov/Regulations-and-Guidance/Guidance/Manuals/Downloads/clm104c26pdf.pdf:
#   "Item 32a - If required by Medicare claims processing policy, enter the NPI of the service facility."
#   After a brief glance at the claims processing manual for physicians and nonphysician practioners
#   https://www.cms.gov/Regulations-and-Guidance/Guidance/Manuals/Downloads/clm104c12.pdf, I was not able to determine a situation where 32a was 
#   required to be filled. I've linked the manual in case you want to take a closer look.
#   CARR_CLM_BLG_NPI_NUM	The CMS National Provider Identifier (NPI) number assigned to the billing provider.
#   This field is filled in the data and contains some organizational NPIs (but the organizational NPI does not always match the Billing NPI). 
#   In about 75% of claims, we’ve found the billing provider matches the performing provider.
#   When they don’t match: On page 3 here, it seems to indicate that the billing provider would be the group to which an individual provider belongs.  
#   This seems like it would be akin to organization NPI. 
# Note, my follow up:
#   In the UB-04 form (https://www.cdc.gov/wtc/pdfs/policies/ub-40-P.pdf) I see only a single (institution-related) NPI number.....and on 
#   the FFS claims research data as you said, you can find the ORGNPINM and the SRVC_LOC_NPI_NUM (and in other files as you said the billing NPI) ....
#   does that mean that CCW or some other agency uses the UB-04 claims forms and adds information to them as they are creating the data sets we end up 
#   using for research?
#   I am asking because I need to understand when ORGNPINM is not the NPI of the location where the services were provided....does CCW have a 
#   rule of leaving the SRVC_LOC_NPI_NUM null when ORGNPINM corresponds to the location where services were provided? I am happy to read the 
#   manuals if you could point me to the PDFs that include what steps they take when they are creating the FFS claim files...
#   Also for reason(s) I do not understand CCW included SRVC_LOC_NPI_NUM in the outpatient LDS files but did not include SRVC_LOC_NPI_NUM in the inpatient 
#   LDS files....perhaps in the inpatient claims SRVC_LOC_NPI_NUM and ORGNPINM are always the same but in outpatient claims they are not but this is 
#   just a hypothesis...
# Note, their response:
#   The claim research files contain more variables than those found on the UB04 and CMS-1500 themselves.
#   You may find this resource helpful in understanding how the research files are created: https://resdac.org/videos/claims-data-source-and-processing
#   When looking at institutional facilities, who bill using the UB-04, the two variables of interest will be the
#   ORG_NPI_NUM is the NPI number assigned to uniquely identify the institutional provider certified by Medicare to provide services to the beneficiary.
#   the organizational NPI can be linked to the NPPES file for additional information about the provider
#   SRVC_LOC_NPI_NUM, which is the National Provider Identifier (NPI) of the location where the services were provided. 
#   PRVDR_NUM, which is the provider identification number. The first two digits indicate the state where the provider is located using SSA state code, 
#   the remaining digit indicate type of facility.
#   the provider number can be linked to the Provider of Services file for additional information about the provider.
#   You may find this article helpful in understanding identifiers: https://resdac.org/cms-data/variables/provider-number
#   As you likely know, 1:1 matching is not possible for CCN to NPI crosswalks. IE: An NPI may not have a CCN, or a CCN may have multiple NPIs. 
#   And, it’s possible for health systems to bill under a single parent organization.
# Note: Question to CMS:
#    I understand that in UB-04, it is the billing provider's NPI number that needs to be used and not the health care services provider's NPI, 
#    eg a small hospital might treat a beneficiary at their ED and use its parent's hospital's NPI if that is their billing NPI. If a small 
#    hospital does treat a beneficiary at its ED and then transfers the beneficiary to its parent hospital which then admits the beneficiary 
#    for an inpatient stay, for the same illness as the one that caused the ED visit, will the ED claim and the inpatient claim be bundled in a 
#    single inpatient claim because both hospitals use the same billing NPI and it is the same illness? Or will there be one outpatient claim 
#    for the ED visit and one inpatient claim for the inpatient stay, they will just happen to have the same billing NPI? 
# Answer:
#    Thank you for contacting the Centers for Medicare & Medicaid Services (CMS). Your Medicare Administrative Contractor (MAC) is 
#    in the best position to assist you with this inquiry, therefore we suggest you contact your local MAC for further assistance. Contact information 
#    for your MAC can be obtained by visiting the CMS website at: https://www.cms.gov/Medicare/Medicare-Contracting/FFSProvCustSvcGen/MAC-Website-List.html. 
#    By navigating to the above URL you will be directed to the MAC Website List where you can then select the state you reside in or MAC name to 
#    obtain contact information for your local MAC.


def add_admission_date_info(baseDF, claimType="op"):
    #unfortunately, SNF claims have a different column name for admission date
    #admissionColName = "CLM_ADMSN_DT" if claim=="snf" else "ADMSN_DT"
    #the hha claims get none: their only start date, HHSTRTDT, is the start of care carried over every recertification,
    #and CMS left it empty from 1/1/2020 to 10/2/2023 (CCW codebook of the Original Medicare claims, page 54: 0% of our
    #claims from March 2020); get_hhaPeriods dates the care from the visits
    if ( (claimType=="hha") ):
        raise ValueError("add_admission_date_info: the hha claims have no admission date, see base.get_hhaPeriods")
    elif ( (claimType=="hosp") ):
        baseDF = baseDF.withColumn( "ADMSN_DT", F.col("HSPCSTRT") )
    baseDF = (baseDF.withColumn("ADMSN_DT_DAYOFYEAR", 
                                F.date_format(
                                   #ADMSN_DT was read as bigint, need to convert it to string that can be understood by date_format
                                   F.concat_ws('-',F.col("ADMSN_DT").substr(1,4),F.col("ADMSN_DT").substr(5,2),F.col("ADMSN_DT").substr(7,2)), 
                                   "D" #get the day of the year
                                ).cast('int'))
                    # keep the year too
                    .withColumn( "ADMSN_DT_YEAR", F.col("ADMSN_DT").substr(1,4).cast('int'))
                    .withColumn("ADMSN_DT_MONTHSINYEARSPRIOR", get_monthsInYearsPrior()[F.col("ADMSN_DT_YEAR")])
                    .withColumn("ADMSN_DT_MONTHOFYEAR", F.col("ADMSN_DT").substr(5,2).cast('int'))
                    .withColumn("ADMSN_DT_MONTH", F.col("ADMSN_DT_MONTHOFYEAR") + F.col("ADMSN_DT_MONTHSINYEARSPRIOR"))
                    # find number of days from yearStart-1 to year of admission -1
                    .withColumn( "ADMSN_DT_DAYSINYEARSPRIOR", get_daysInYearsPrior()[F.col("ADMSN_DT_YEAR")])
                    # days in years prior to admission + days in year of admission = day nunber
                    .withColumn("ADMSN_DT_DAY", (F.col("ADMSN_DT_DAYSINYEARSPRIOR") + F.col("ADMSN_DT_DAYOFYEAR")).cast('int'))
                    .drop("ADMSN_DT_MONTHSINYEARSPRIOR", "ADMSN_DT_MONTHOFYEAR", "ADMSN_DT_DAYSINYEARSPRIOR", "ADMSN_DT_DAYOFYEAR"))
    return baseDF

def add_discharge_date_info(baseDF, claimType="op"):
    #every claim type is read with its discharge date as DSCHRGDT, the SNF long name NCH_BENE_DSCHRG_DT included
    baseDF = (baseDF.withColumn("DSCHRGDT_DAYOFYEAR",
                                F.date_format(
                                    #THRU_DT was read as bigint, need to convert it to string that can be understood by date_format
                                    F.concat_ws('-',F.col("DSCHRGDT").substr(1,4),F.col("DSCHRGDT").substr(5,2),F.col("DSCHRGDT").substr(7,2)),
                                    "D" #get the day of the year
                                ).cast('int'))
                    # keep the claim through year too
                    .withColumn( "DSCHRGDT_YEAR", F.col("DSCHRGDT").substr(1,4).cast('int'))
                    # find number of days from yearStart-1 to year of admission -1
                    .withColumn( "DSCHRGDT_DAYSINYEARSPRIOR", get_daysInYearsPrior()[F.col("DSCHRGDT_YEAR")])
                    # days in years prior to admission + days in year of admission = day nunber
                    .withColumn( "DSCHRGDT_DAY", (F.col("DSCHRGDT_DAYSINYEARSPRIOR") + F.col("DSCHRGDT_DAYOFYEAR")).cast('int'))
                    .drop("DSCHRGDT_DAYSINYEARSPRIOR", "DSCHRGDT_DAYOFYEAR"))
    return baseDF

def add_XDaysFromYDAY(baseDF, YDAY="ADMSN_DT_DAY", X=90):
    baseDF = baseDF.withColumn(f"{X}DaysFrom{YDAY}", F.col(YDAY)+X )
    return baseDF

def add_ishStrokeDgns(baseDF):
    # PRNCPAL_DGNS_CD: diagnosis, condition problem or other reason for the admission/encounter/visit to 
    # be chiefly responsible for the services, redundantly stored as ICD_DGNS_CD1
    # ADMTG_DGNS_CD: initial diagnosis at admission, may not be confirmed after evaluation, 
    # may be different than the eventual diagnosis as in ICD_DGNS_CD1-25
    # which suggests that the ICD_DGNS_CDs are after evaluation, therefore ICD_DGNS_CDs are definitely not rule-out 
    # JB: well, you can never be certain that they are not rule-out, but the principal diagnostic code for stroke has been validated
    baseDF = baseDF.withColumn("ishStrokeDgns",
                              # ^I63[\d]: beginning of string I63 matches 0 or more digit characters 0-9
                              # I63 cerebral infraction 
                              F.when( F.regexp_extract( F.col("PRNCPAL_DGNS_CD"), r'^I63[\d]*',0) !='', 1)
                               .otherwise(0)) 
    return baseDF

def add_ishStrokeDrg(baseDF):
    #https://svn.bmj.com/content/6/2/194
    ishStrokeDrgCodes=[61,62,63]
    ishStrokeDrgCondition = '(F.col("DRG_CD").isin(ishStrokeDrgCodes))'
    baseDF = baseDF.withColumn("ishStrokeDrg", F.when( eval(ishStrokeDrgCondition), 1).otherwise(0))
    return baseDF

def add_ishStroke(baseDF, inpatient=True):
    baseDF = add_ishStrokeDgns(baseDF)
    if inpatient:
        baseDF = add_ishStrokeDrg(baseDF)
        baseDF = baseDF.withColumn("ishStroke", F.when( (F.col("ishStrokeDgns")==1) | (F.col("ishStrokeDrg")==1), 1).otherwise(0))
    else:
        baseDF = baseDF.withColumn("ishStroke", F.when( F.col("ishStrokeDgns")==1, 1).otherwise(0))
    return baseDF

#there is no otherStroke for "stroke, not specified as haemorrhage or infarction": its WHO ICD-10 code I64 is not in
#ICD-10-CM, the claims code that stroke as I63.9 (cerebral infarction, unspecified), which ishStroke takes

def add_ichStroke(baseDF):
    baseDF = baseDF.withColumn("ichStroke",
                              # ^I61[\d]: beginning of string I61 matches 0 or more digit characters 0-9
                              F.when( F.regexp_extract( F.col("PRNCPAL_DGNS_CD"), r'^I61[\d]*',0) !='', 1)
                               .otherwise(0)) 
    return baseDF

def add_tiaStroke(baseDF):
    baseDF = baseDF.withColumn("tiaStroke",
                              # ^G45[\d]: beginning of string I61 matches 0 or more digit characters 0-9
                              F.when( F.regexp_extract( F.col("PRNCPAL_DGNS_CD"), r'^G45[\d]*',0) !='', 1)
                               .otherwise(0)) 
    return baseDF

def add_anyStroke(baseDF):
    '''anyStroke refers to any type of stroke that is at the moment present in the df'''
    anyStrokeCondition = '(' + '|'.join(f"(F.col('{stroke}')==1)" for stroke in 
                                        ["ishStroke", "ichStroke","tiaStroke"] if stroke in baseDF.columns) + ')'
    baseDF = baseDF.withColumn("anyStroke", F.when( eval(anyStrokeCondition), 1).otherwise(0))
    return baseDF

def get_septicShockCondition(arrayCol):
    '''Returns a boolean Column that is true when arrayCol contains any septic shock diagnosis code.'''
    septicShockDgnsCodes = ("R6521",)
    return F.exists(arrayCol, lambda x: x.isin(*septicShockDgnsCodes))

def add_septicShockDgns(baseDF):
    baseDF = baseDF.withColumn( "septicShockDgns",
                                F.when( get_septicShockCondition(F.col("dgnsCodeAll")), F.lit(1))
                                 .otherwise(F.lit(0)))
    #baseDF = (baseDF.withColumn("septicShockCodes", F.expr( f"filter(dgnsCodeAll, x -> x in {septicShockDgnsCodes})")) 
    #                .withColumn("septicShockDgns", F.when( F.size(F.col("septicShockDgnsCodes"))>0,     1).otherwise(0))
    #                .drop("septicShockDgnsCodes"))
    return baseDF 

def add_septicShock(baseDF):
    '''Septic shock.
    Reference: https://journals.lww.com/ccmjournal/abstract/2019/04000/variation_in_identifying_sepsis_and_organ.1.aspx
    Reference: https://journals.lww.com/lww-medicalcare/abstract/2014/06000/identifying_patients_with_severe_sepsis_using.18.aspx'''
    baseDF = add_septicShockDgns(baseDF)
    baseDF = baseDF.withColumn("septicShock", F.when( F.col("septicShockDgns")==1 ,1).otherwise(0))
    return baseDF

def add_septicShockPoa(baseDF):
    '''Adds a flag for septic shock present on admission.
    Reference: https://journals.lww.com/ccmjournal/abstract/2019/04000/variation_in_identifying_sepsis_and_organ.1.aspx
    Reference: https://journals.lww.com/lww-medicalcare/abstract/2014/06000/identifying_patients_with_severe_sepsis_using.18.aspx
    When one of all ICD10 diagnostic codes is R6521 and its associated present on admission flag is true then should return 1, else 0.'''
    baseDF = baseDF.withColumn( "septicShockPoa",
                                F.when( get_septicShockCondition(F.col("dgnsPoaCodeAll")), F.lit(1))
                                 .otherwise(F.lit(0)))
    return baseDF

def get_septicShockPoaClaims(baseDF):
    '''Keeps only the claims with septic shock present on admission, see add_septicShockPoa.'''
    #the flag is constant 1 after the filter
    return add_septicShockPoa(baseDF).filter(F.col("septicShockPoa")==1).drop("septicShockPoa")

def add_parkinsonsPrncpalDgns(baseDF):
    baseDF = baseDF.withColumn("parkinsonsPrncpalDgns",
                              F.when((F.regexp_extract( F.trim(F.col("PRNCPAL_DGNS_CD")), r'^G20[\d]*',0) !=''), F.lit(1))
                               .otherwise(F.lit(0)))
    return baseDF

def add_parkinsons(baseDF):
    dgnsColumnList = [f"ICD_DGNS_CD{x}" for x in range(1,26)] #all 25 DGNS columns
    baseDF = (baseDF.withColumn("dgnsList", #add an array of all dgns codes found in their claims
                                F.array(dgnsColumnList))
                    .withColumn("parkinsonsList", #keeps codes that match the regexp pattern
                                F.expr(f'filter(dgnsList, x -> x rlike "G20[0-9]?")')))
    baseDF = baseDF.withColumn("parkinsons",
                               F.when( F.size(F.col("parkinsonsList"))>0, 1)
                                .otherwise(0))
    return baseDF

def add_dbsPrcdr(baseDF): # dbs: deep brain stimulation
    '''this function tries to find dbs in procedure codes only, and those are found in inpatient claims'''
    dbsPrcdrCodes = ("00H00MZ", "00H03MZ")
    #if dbs prcdr codes are found, then dbs was performed
    baseDF = baseDF.withColumn("dbsPrcdr", F.when( F.size( F.expr( f"filter(prcdrCodeAll, x -> x in {dbsPrcdrCodes})") )>0, 1).otherwise(0))
    return baseDF

def add_dbsCpt(baseDF):
    #this function tries to find dbs in current procedural terminology, cpt, codes, and those are found in carrier files
    dbsCptCodes = ("61855", "61862", "61863", "61865", "61867")
    eachClaim = Window.partitionBy("CLAIMNO")
    #find dbs cpt codes in claims
    baseDF = (baseDF.withColumn("hcpcsCodeAll", F.collect_set(F.col("HCPCS_CD")).over(eachClaim))
                    .withColumn("dbsCptCodes", F.expr(f"filter(hcpcsCodeAll, x -> x in {dbsCptCodes})")))

    #if dbs cpt codes are found, then dbsCpt was performed
    baseDF = baseDF.withColumn("dbsCpt", F.when( F.size(F.col("dbsCptCodes"))>0,     1).otherwise(0))
    return baseDF

def get_shockCondition(arrayCol):
    '''Returns a boolean Column that is true when arrayCol contains any shock diagnosis code.
    Any code starting with R57 matches; the remaining codes are exact matches.'''
    #reference, table 1: https://doi.org/10.1513/AnnalsATS.202111-1251RL (Bosch et al. 2022)
    #I9589 and I959 are its "I95.89-9, Hypotension"; I958 is a category no claim carries
    #cardiac arrest (I46.2, I46.8, I46.9; Dombrovskiy in table 1) is left out on purpose: adjusting for it would wash away
    #mortality differences in the patients with a terminal event (those resuscitated are captured by the other
    #cardiovascular codes), and the codes are poorly sensitive and specific
    #I95.81, post-procedural hypotension (Angus only), is left out: the table's hypotension entry is "I95.89-9", I9589 and I959
    shockDgnsCodes = ("I951", "I952", "I953", "I9589", "I959", "R031", "R6521")
    return F.exists(arrayCol, lambda x: x.isin(*shockDgnsCodes) | x.startswith("R57"))

def add_shockDgns(baseDF):
    '''Acute organ failure: shock. Any code starting with R57 matches; the remaining codes are exact matches.'''
    baseDF = baseDF.withColumn("shockDgns",
                               F.when( get_shockCondition(F.col("dgnsCodeAll")), F.lit(1) ).otherwise(F.lit(0)))
    return baseDF

def add_shock(baseDF):
    '''Acute organ failure: shock. Returns 1 if any of the diagnostic codes start with R57 or are I951, I952, I953, I9589, I959, R031, R6521.
    Reference: https://doi.org/10.1513/AnnalsATS.202111-1251RL'''
    baseDF = baseDF.withColumn("shock", F.when( F.col("shockDgns")==1, F.lit(1) ).otherwise(F.lit(0)))
    return baseDF

def add_shockPoa(baseDF):
    '''Adds a column shockPoa for shock present on admission.
    Reference: https://doi.org/10.1513/AnnalsATS.202111-1251RL'''
    baseDF = baseDF.withColumn( "shockPoa",
                                F.when( get_shockCondition(F.col("dgnsPoaCodeAll")), F.lit(1))
                                 .otherwise(F.lit(0)))
    return baseDF

def get_acuteRespiratoryFailureCondition(arrayCol):
    '''Returns a boolean Column that is true when arrayCol contains any acute respiratory failure diagnosis code.
    Any code starting with J960 or J969 matches; the remaining codes are exact matches.'''
    arfDgnsCodes = ("J80", "R063", "R092", "R0600", "R0603", "R0609", "R0683", "R0689")
    return F.exists(arrayCol, lambda x: x.isin(*arfDgnsCodes) | x.startswith("J960") | x.startswith("J969"))

def add_acuteRespiratoryFailureDgns(baseDF):
    '''Acute respiratory failure. Any code starting with J960 or J969 matches; the remaining codes are exact matches.'''
    baseDF = baseDF.withColumn("acuteRespiratoryFailureDgns",
                               F.when( get_acuteRespiratoryFailureCondition(F.col("dgnsCodeAll")), F.lit(1) ).otherwise(F.lit(0)))
    return baseDF

def add_acuteRespiratoryFailurePrcdr(baseDF):
    '''Acute respiratory failure'''
    arfPrcdrCodes = ("5A1935Z", "5A1945Z", "5A1955Z")
    baseDF = baseDF.withColumn("acuteRespiratoryFailurePrcdr",
                               F.when( F.size( F.expr( f"filter(prcdrCodeAll, x -> x in {arfPrcdrCodes})") )>0, F.lit(1) ).otherwise(F.lit(0)))
    return baseDF

def add_acuteRespiratoryFailure(baseDF):
    '''Acute respiratory failure. Returns 1 if any of the diagnostic codes start with J960 or J969 or are J80, R063, R092, R0600, R0603, R0609, R0683, R0689 or if any of the procedure codes are 5A1935Z, 5A1945Z, 5A1955Z.
    Reference: https://doi.org/10.1513/AnnalsATS.202111-1251RL'''
    baseDF = add_acuteRespiratoryFailureDgns(baseDF)
    baseDF = add_acuteRespiratoryFailurePrcdr(baseDF)
    baseDF = baseDF.withColumn("acuteRespiratoryFailure", 
                               F.when( (F.col("acuteRespiratoryFailureDgns")==1) | (F.col("acuteRespiratoryFailurePrcdr")==1), F.lit(1))
                                .otherwise(F.lit(0)))
    return baseDF

def add_acuteRespiratoryFailurePoa(baseDF):
    '''Acute respiratory failure present on admission.
    Reference: https://doi.org/10.1513/AnnalsATS.202111-1251RL'''
    baseDF = baseDF.withColumn("acuteRespiratoryFailurePoa",
                               F.when( get_acuteRespiratoryFailureCondition(F.col("dgnsPoaCodeAll")), F.lit(1))
                                 .otherwise(F.lit(0)))
    return baseDF

def get_acuteNeurologicalFailureCondition(arrayCol):
    '''Returns a boolean Column that is true when arrayCol contains any acute neurological failure diagnosis code.
    Any code starting with F06 or G934 matches; the remaining codes are exact matches.'''
    #reference, table 1: https://doi.org/10.1513/AnnalsATS.202111-1251RL (Bosch et al. 2022)
    #its "R40.1-2, Coma, stupor" is R401 (stupor) and the comas R4020 and R402A (from FY2024), the rest of the R40.2
    #category being coma scale parts, normal ones included; its "F53, Puerperal psychosis" is F53 until FY2018 and F531
    #from FY2019 (F530, postpartum depression, left out)
    #G931 is anoxic brain damage, which the table labels "metabolic encephalopathy" (that is G93.41, caught by the G934
    #prefix, the table's "G93.4x")
    anfDgnsCodes = ("F05", "F53", "F531", "G931", "R401", "R4020", "R402A", "I6783")
    return F.exists(arrayCol, lambda x: x.isin(*anfDgnsCodes) | x.startswith("F06") | x.startswith("G934"))

def add_acuteNeurologicalFailureDgns(baseDF):
    '''Acute neurological failure. Any code starting with F06 or G934 matches; the remaining codes are exact matches.'''
    baseDF = baseDF.withColumn("acuteNeurologicalFailureDgns",
                               F.when( get_acuteNeurologicalFailureCondition(F.col("dgnsCodeAll")), F.lit(1) ).otherwise(F.lit(0)))
    return baseDF

def add_acuteNeurologicalFailurePrcdr(baseDF):
    '''Acute neurological failure'''
    anfPrcdrCodes = ("4A0034Z", "4A00X4Z", "4A0134Z", "4A01X4Z", "4A1034Z", "4A10X4Z")
    baseDF = baseDF.withColumn("acuteNeurologicalFailurePrcdr", 
                               F.when( F.size( F.expr( f"filter(prcdrCodeAll, x -> x in {anfPrcdrCodes})") )>0, F.lit(1) ).otherwise(F.lit(0)))
    return baseDF

def add_acuteNeurologicalFailure(baseDF):
    '''Acute neurological failure. Returns 1 if any of the diagnostic codes start with F06 or G934 or are F05, F53, F531, G931, R401, R4020, R402A, I6783 or if any of the procedure codes are 4A0034Z, 4A00X4Z, 4A0134Z, 4A01X4Z, 4A1034Z, 4A10X4Z.
    Reference: https://doi.org/10.1513/AnnalsATS.202111-1251RL'''
    baseDF = add_acuteNeurologicalFailureDgns(baseDF)
    baseDF = add_acuteNeurologicalFailurePrcdr(baseDF)
    baseDF = baseDF.withColumn("acuteNeurologicalFailure", 
                               F.when( (F.col("acuteNeurologicalFailureDgns")==1) | (F.col("acuteNeurologicalFailurePrcdr")==1), F.lit(1))
                                .otherwise(F.lit(0)))
    return baseDF

def add_acuteNeurologicalFailurePoa(baseDF):
    '''Acute neurological failure present on admission.
    Reference: https://doi.org/10.1513/AnnalsATS.202111-1251RL'''
    baseDF = baseDF.withColumn("acuteNeurologicalFailurePoa",
                               F.when( get_acuteNeurologicalFailureCondition(F.col("dgnsPoaCodeAll")), F.lit(1))
                                 .otherwise(F.lit(0)))
    return baseDF

def get_coagulopathyCondition(arrayCol):
    '''Returns a boolean Column that is true when arrayCol contains any acute hematological failure diagnosis code.'''
    ahfDgnsCodes = ("D65", "D688", "D689", "D696", "D473", "D681", "D6959", "D6951")
    return F.exists(arrayCol, lambda x: x.isin(*ahfDgnsCodes))

def add_coagulopathyDgns(baseDF):
    '''Acute hematological failure'''
    baseDF = baseDF.withColumn("coagulopathyDgns",
                               F.when( get_coagulopathyCondition(F.col("dgnsCodeAll")), F.lit(1) ).otherwise(F.lit(0)))
    return baseDF

def add_coagulopathy(baseDF):
    '''Acute hematological failure. Returns 1 if any of the diagnostic codes is D65, D688, D689, D696, D473, D681, D6959, D6951.
    Reference: https://doi.org/10.1513/AnnalsATS.202111-1251RL'''
    baseDF = add_coagulopathyDgns(baseDF)
    baseDF = baseDF.withColumn("coagulopathy", F.when( F.col("coagulopathyDgns")==1, F.lit(1)).otherwise(F.lit(0)))
    return baseDF

def add_coagulopathyPoa(baseDF):
    '''Acute hematological failure present on admission.
    Reference: https://doi.org/10.1513/AnnalsATS.202111-1251RL'''
    baseDF = baseDF.withColumn("coagulopathyPoa",
                               F.when( get_coagulopathyCondition(F.col("dgnsPoaCodeAll")), F.lit(1))
                                 .otherwise(F.lit(0)))
    return baseDF

def get_acuteHepaticInjuryFailureCondition(arrayCol):
    '''Returns a boolean Column that is true when arrayCol contains any acute hepatic injury or failure diagnosis code.
    Any code starting with K720 matches; the remaining codes are exact matches.'''
    ahifDgnsCodes = ("K762", "K763", "K716", "K759", "K7291")
    return F.exists(arrayCol, lambda x: x.isin(*ahifDgnsCodes) | x.startswith("K720"))

def add_acuteHepaticInjuryFailureDgns(baseDF):
    '''Acute hepatic injury or failure. Any code starting with K720 matches; the remaining codes are exact matches.'''
    baseDF = baseDF.withColumn("acuteHepaticInjuryFailureDgns",
                               F.when( get_acuteHepaticInjuryFailureCondition(F.col("dgnsCodeAll")), F.lit(1) ).otherwise(F.lit(0)))
    return baseDF

def add_acuteHepaticInjuryFailure(baseDF):
    '''Acute hepatic injury or failure. Returns 1 if any of the diagnostic codes start with K720 or are K762, K763, K716, K759, K7291.
    Reference: https://doi.org/10.1513/AnnalsATS.202111-1251RL'''
    baseDF = add_acuteHepaticInjuryFailureDgns(baseDF)
    baseDF = baseDF.withColumn("acuteHepaticInjuryFailure", F.when( F.col("acuteHepaticInjuryFailureDgns")==1, F.lit(1)).otherwise(F.lit(0)))
    return baseDF

def add_acuteHepaticInjuryFailurePoa(baseDF):
    '''Acute hepatic injury or failure present on admission.
    Reference: https://doi.org/10.1513/AnnalsATS.202111-1251RL'''
    baseDF = baseDF.withColumn("acuteHepaticInjuryFailurePoa",
                               F.when( get_acuteHepaticInjuryFailureCondition(F.col("dgnsPoaCodeAll")), F.lit(1))
                                 .otherwise(F.lit(0)))
    return baseDF

def get_acuteRenalInjuryFailureCondition(arrayCol):
    '''Returns a boolean Column that is true when arrayCol contains any acute renal injury or failure diagnosis code.
    Any code starting with N17 matches; the remaining codes are exact matches.'''
    arifDgnsCodes = ("N003",)
    return F.exists(arrayCol, lambda x: x.isin(*arifDgnsCodes) | x.startswith("N17"))

def add_acuteRenalInjuryFailureDgns(baseDF):
    '''Acute renal injury or failure. Any code starting with N17 matches; the remaining codes are exact matches.'''
    baseDF = baseDF.withColumn("acuteRenalInjuryFailureDgns",
                               F.when( get_acuteRenalInjuryFailureCondition(F.col("dgnsCodeAll")), F.lit(1) ).otherwise(F.lit(0)))
    return baseDF

def add_acuteRenalInjuryFailurePrcdr(baseDF):
    '''Acute renal injury or failure.
    Note that this is the same as renal replacement therapy based on procedure codes.'''
    baseDF = baseDF.withColumn("acuteRenalInjuryFailurePrcdr",
                               F.coalesce( F.exists( "prcdrCodeAll", lambda x: x.startswith("5A1D") ).cast('int'), F.lit(0)))
    return baseDF

def add_acuteRenalInjuryFailure(baseDF):
    '''Acute renal injury or failure. Returns 1 if any of the diagnostic codes start with N17 or are N003 or if any of the procedure codes start with 5A1D.
    Reference: https://doi.org/10.1513/AnnalsATS.202111-1251RL'''
    baseDF = add_acuteRenalInjuryFailureDgns(baseDF)
    baseDF = add_acuteRenalInjuryFailurePrcdr(baseDF)
    baseDF = baseDF.withColumn("acuteRenalInjuryFailure", 
                               F.when( (F.col("acuteRenalInjuryFailureDgns")==1) | (F.col("acuteRenalInjuryFailurePrcdr")==1), F.lit(1))
                                .otherwise(F.lit(0)))
    return baseDF

def add_acuteRenalInjuryFailurePoa(baseDF):
    '''Acute renal injury or failure present on admission.
    Reference: https://doi.org/10.1513/AnnalsATS.202111-1251RL'''
    baseDF = baseDF.withColumn("acuteRenalInjuryFailurePoa",
                               F.when( get_acuteRenalInjuryFailureCondition(F.col("dgnsPoaCodeAll")), F.lit(1))
                                 .otherwise(F.lit(0)))
    return baseDF

def get_acidosisCondition(arrayCol):
    '''Returns a boolean Column that is true when arrayCol contains any acidosis diagnosis code.
    Any code starting with E872 matches.'''
    return F.exists(arrayCol, lambda x: x.startswith("E872"))

def add_acidosisDgns(baseDF):
    baseDF = baseDF.withColumn("acidosisDgns",
                               F.when( get_acidosisCondition(F.col("dgnsCodeAll")), F.lit(1) ).otherwise(F.lit(0)))
    return baseDF

def add_acidosis(baseDF):
    '''Acidosis.
    Flags rows that contain a diagnostic code starting with E872 in dgnsCodeAll.
    Reference: https://doi.org/10.1513/AnnalsATS.202111-1251RL'''
    baseDF = add_acidosisDgns(baseDF)
    baseDF = baseDF.withColumn("acidosis", F.when( F.col("acidosisDgns")==1, F.lit(1)).otherwise(F.lit(0)) )
    return baseDF

def add_acidosisPoa(baseDF):
    '''Acidosis present on admission.
    Reference: https://doi.org/10.1513/AnnalsATS.202111-1251RL'''
    baseDF = baseDF.withColumn("acidosisPoa",
                               F.when( get_acidosisCondition(F.col("dgnsPoaCodeAll")), F.lit(1))
                                 .otherwise(F.lit(0)))
    return baseDF

def add_imvPrcdr(baseDF): 
    '''invasive mechanical ventilation using procedure codes
    ICD9 96.7 -> ICD10 "5A1935Z", "5A1945Z", "5A1955Z" procedure codes
    general equivalence mappings: https://www.nber.org/research/data/icd-9-cm-and-icd-10-cm-and-icd-10-pcs-crosswalk-or-general-equivalence-mappings
    and https://jamanetwork.com/journals/jamainternalmedicine/fullarticle/2771820
    and https://www.neurology.org/doi/10.1212/CPJ.0000000000200143
    '''
    imvPrcdrCodes = ("5A1935Z", "5A1945Z", "5A1955Z")
    baseDF = baseDF.withColumn("imvPrcdr", F.when( F.size( F.expr( f"filter(prcdrCodeAll, x -> x in {imvPrcdrCodes})") )>0, F.lit(1) ).otherwise(F.lit(0)))
    return baseDF

def add_imv(baseDF):
    '''invasive mechanical ventilation'''
    baseDF = add_imvPrcdr(baseDF)
    baseDF = baseDF.withColumn("imv", F.when( F.col("imvPrcdr")==1, F.lit(1) ).otherwise(F.lit(0)))
    return baseDF

def add_ecmoPrcdr(baseDF, intraoperative=False):
    '''Extracorporeal membrane oxygenation.'''
    #5A15223 (membrane) is the one ECMO code of ICD-10-PCS FY2016-FY2018, discharges to Sep 30 2018; from FY2019 it
    #is split into 5A1522F, 5A1522G, 5A1522H (VA, VA and VV), see the CMS ICD-10-PCS order files
    ecmoPrcdrCodes = ("5A15223", "5A1522F", "5A1522G", "5A1522H")
    #the FY2019 split needs no care, the codes of both sides are counted. The intraoperative codes, though, exist from
    #FY2020 (discharges from Oct 1 2019, so the 2019 claims hold both periods); before that intraoperative ECMO had no
    #code of its own and was reported either with the codes above or not as ECMO, which the CMS code files do not say.
    #So the flag may mark these claims inconsistently across Oct 1 2019 with either setting: intraoperative=False if it
    #was reported with the codes above (counted before, not after), intraoperative=True if it was not (after only)
    if intraoperative:
        ecmoPrcdrCodes += ("5A15A2F", "5A15A2G", "5A15A2H")
    baseDF = baseDF.withColumn("ecmoPrcdr", F.when( F.size( F.expr( f"filter(prcdrCodeAll, x -> x in {ecmoPrcdrCodes})") )>0, F.lit(1) ).otherwise(F.lit(0)))
    return baseDF

def add_ecmo(baseDF, intraoperative=False):
    '''Extracorporeal membrane oxygenation.
    Flags rows that contain any ICD10 procedure code in {5A15223, 5A1522F, 5A1522G, 5A1522H} in prcdrCodeAll, and
    with intraoperative=True also {5A15A2F, 5A15A2G, 5A15A2H}.
    Reference: https://doi.org/10.1051/ject/2025043'''
    baseDF = add_ecmoPrcdr(baseDF, intraoperative=intraoperative)
    baseDF = baseDF.withColumn("ecmo", F.when( F.col("ecmoPrcdr")==1, F.lit(1) ).otherwise(F.lit(0)))
    return baseDF

def add_rrtPrcdr(baseDF):
    '''Renal replacement therapy'''
    baseDF = baseDF.withColumn("rrtPrcdr", F.coalesce( F.exists( "prcdrCodeAll", lambda x: F.regexp_extract( x, r'^5A1D[\d]*',0) !='' ).cast('int'), F.lit(0)))
    return baseDF

def add_rrt(baseDF):
    '''Renal replacement therapy.
    Flags rows that contain any ICD10 procedure code starting with 5A1D in prcdrCodeAll.
    Reference: https://journals.lww.com/ccmjournal/abstract/2023/11000/the_relationship_between_hospital_capability_and.4.aspx'''
    baseDF = add_rrtPrcdr(baseDF)
    baseDF = baseDF.withColumn("rrt", F.when( F.col("rrtPrcdr")==1, F.lit(1) ).otherwise(F.lit(0)))
    return baseDF

def add_endoscopyPrcdr(baseDF):
    '''Endoscopy procedure'''
    endoscopyPrcdrCodes = (
      '0D917ZX', '0D918ZX', '0D927ZX', '0D928ZX', '0D937ZX', '0D938ZX', '0D947ZX', '0D948ZX', '0D957ZX', '0D958ZX', '0D967ZX', '0D968ZX', '0D977ZX', 
      '0D978ZX', '0D987ZX', '0D988ZX', '0D997ZX', '0D998ZX', '0D9A7ZX', '0D9A8ZX', '0D9B7ZX', '0D9B8ZX', '0D9C4ZX', '0D9C7ZX', '0D9C8ZX', '0DB17ZX', 
      '0DB18ZX', '0DB27ZX', '0DB28ZX', '0DB37ZX', '0DB38ZX', '0DB47ZX', '0DB48ZX', '0DB57ZX', '0DB58ZX', '0DB67ZX', '0DB68ZX', '0DB77ZX', '0DB78ZX', 
      '0DB97ZX', '0DB98ZX', '0DD18ZX', '0DD28ZX', '0DD38ZX', '0DD48ZX', '0DD58ZX', '0DD68ZX', '0DD78ZX', '0DD98ZX', '0DDA8ZX', '0DDB8ZX', '0DDC8ZX', 
      '0DJ08ZZ', '0DJ68ZZ', '0D9E4ZX', '0D9E7ZX', '0D9E8ZX', '0D9F4ZX', '0D9F7ZX', '0D9F8ZX', '0D9G4ZX', '0D9G7ZX', '0D9G8ZX', '0D9H4ZX', '0D9H7ZX', 
      '0D9H8ZX', '0D9K4ZX', '0D9K7ZX', '0D9K8ZX', '0D9L4ZX', '0D9L7ZX', '0D9L8ZX', '0D9M4ZX', '0D9M7ZX', '0D9M8ZX', '0D9N4ZX', '0D9N7ZX', '0D9N8ZX', 
      '0DBE7ZX', '0DBE8ZX', '0DBF7ZX', '0DBF8ZX', '0DBG7ZX', '0DBG8ZX', '0DBH7ZX', '0DBH8ZX', '0DBK7ZX', '0DBK8ZX', '0DBL7ZX', '0DBL8ZX', '0DBM7ZX', 
      '0DBM8ZX', '0DBN7ZX', '0DBN8ZX', '0DD88ZX', '0DDE8ZX', '0DDF8ZX', '0DDG8ZX', '0DDH8ZX', '0DDK8ZX', '0DDL8ZX', '0DDM8ZX', '0DDN8ZX', '0D20X0Z', 
      '0D20XUZ', '0D20XYZ', '0D514ZZ', '0D518ZZ', '0D524ZZ', '0D528ZZ', '0D534ZZ', '0D538ZZ', '0D544ZZ', '0D548ZZ', '0D554ZZ', '0D558ZZ', '0D564ZZ', 
      '0D568ZZ', '0D574ZZ', '0D578ZZ', '0D594ZZ', '0D598ZZ', '0D767DZ', '0D767ZZ', '0D768DZ', '0D768ZZ', '0D774DZ', '0D777DZ', '0D777ZZ', '0D778DZ', 
      '0D778ZZ', '0D790DZ', '0D793DZ', '0D794DZ', '0D797DZ', '0D797ZZ', '0D798DZ', '0D798ZZ', '0D9130Z', '0D913ZZ', '0D9230Z', '0D923ZZ', '0D9330Z', 
      '0D933ZZ', '0D9430Z', '0D943ZZ', '0D9530Z', '0D953ZZ', '0D9630Z', '0D963ZZ', '0D9730Z', '0D973ZZ', '0D9930Z', '0D993ZZ', '0D9970Z', '0D9980Z', 
      '0DB14ZZ', '0DB18ZZ', '0DB24ZZ', '0DB28ZZ',
      '0DB34ZZ', '0DB38ZZ', '0DB48ZZ', '0DB54ZZ', '0DB58ZZ', '0DB94ZZ', '0DB98ZZ', '0DH00YZ', '0DH03YZ', '0DH04YZ', '0DH07YZ', '0DH08YZ', '0DH50DZ', 
      '0DH50UZ', '0DH53DZ', '0DH53UZ', '0DH53YZ', '0DH54DZ', '0DH54UZ', '0DH54YZ', '0DH573Z', '0DH57DZ', '0DH57UZ', '0DH57YZ', '0DH583Z', '0DH58DZ', 
      '0DH58UZ', '0DH58YZ', '0DH63YZ', '0DH64YZ', '0DH673Z', '0DH67DZ', '0DH67UZ', '0DH67YZ', '0DH683Z', '0DH68DZ', '0DH68UZ', '0DH68YZ', '0DH90DZ', 
      '0DH93DZ', '0DH94DZ', '0DH973Z', '0DH97DZ', '0DH97UZ', '0DH983Z', '0DH98DZ', '0DH98UZ', '0DL10CZ', '0DL10DZ', '0DL10ZZ', '0DL13CZ', '0DL13DZ', 
      '0DL13ZZ', '0DL14CZ', '0DL14DZ', '0DL14ZZ', '0DL17DZ', '0DL17ZZ', '0DL18DZ', '0DL18ZZ', '0DL20CZ', '0DL20DZ', '0DL20ZZ', '0DL23CZ', '0DL23DZ', 
      '0DL23ZZ', '0DL24CZ', '0DL24DZ', '0DL24ZZ', '0DL27DZ', '0DL27ZZ', '0DL28DZ', '0DL28ZZ', '0DL30CZ', '0DL30DZ', '0DL30ZZ', '0DL33CZ', '0DL33DZ', 
      '0DL33ZZ', '0DL34CZ', '0DL34DZ', '0DL34ZZ', '0DL37DZ', '0DL37ZZ', '0DL38DZ', '0DL38ZZ', '0DL40CZ', '0DL40DZ', '0DL40ZZ', '0DL43CZ', '0DL43DZ', 
      '0DL43ZZ', '0DL44CZ', '0DL44DZ', '0DL44ZZ', '0DL47DZ', '0DL47ZZ', '0DL48DZ', '0DL48ZZ', '0DL50CZ', '0DL50DZ', '0DL50ZZ', '0DL53CZ', '0DL53DZ', 
      '0DL53ZZ', '0DL54CZ', '0DL54DZ', '0DL54ZZ', '0DL57DZ', '0DL57ZZ', '0DL58DZ', '0DL58ZZ', '0DN97ZZ', '0DN98ZZ', '0DP03YZ', '0DP04YZ', '0DP070Z', 
      '0DP072Z', '0DP073Z', '0DP07DZ', '0DP07UZ', '0DP07YZ', '0DP080Z', '0DP082Z', '0DP083Z', '0DP08DZ', '0DP08YZ', '0DP0X0Z', '0DP0X2Z', '0DP0X3Z', 
      '0DP0XDZ', '0DP0XUZ', '0DP57DZ', '0DP58DZ', '0DP5X1Z', '0DP5X2Z', '0DP5X3Z', '0DP5XDZ', '0DP5XUZ', '0DP63YZ', '0DP64YZ', '0DP670Z', '0DP672Z', 
      '0DP673Z', '0DP67DZ', '0DP67UZ', '0DP67YZ', '0DP680Z', '0DP682Z', '0DP683Z', '0DP68DZ', '0DP68UZ', '0DP68YZ', '0DP6X0Z', '0DP6X2Z', '0DP6X3Z', 
      '0DP6XDZ', '0DP6XUZ', '0DS5XZZ', '0DS6XZZ', '0DS9XZZ', '0DV67DZ', '0DV68DZ', '0DW03YZ', '0DW04YZ', '0DW07YZ', '0DW08YZ', '0DW0X0Z', '0DW0X2Z', 
      '0DW0X3Z', '0DW0X7Z', '0DW0XCZ', '0DW0XDZ', '0DW0XJZ', '0DW0XKZ', '0DW0XUZ', '0DW50YZ', '0DW53YZ', '0DW54YZ', '0DW57YZ', '0DW58YZ', '0DW5XDZ', 
      '0DW63YZ', '0DW64YZ', '0DW67YZ', '0DW68YZ', '0DW6X0Z', '0DW6X2Z', '0DW6X3Z', '0DW6X7Z', '0DW6XCZ', '0DW6XDZ', '0DW6XJZ', '0DW6XKZ', '0DW6XUZ', 
      '0DWD3YZ', '0DWD4YZ', '0DWD7YZ', '0DWD8YZ', '3E0G328', '3E0G329', '3E0G33Z', '3E0G37Z', '3E0G3BZ',
      '3E0G3GC', '3E0G3NZ', '3E0G3SF', '3E0G3TZ', '3E0G4GC', '3E0G728', '3E0G729', '3E0G73Z', '3E0G77Z', '3E0G7BZ', '3E0G7GC', '3E0G7NZ', '3E0G7SF', 
      '3E0G7TZ', '3E0G828', '3E0G829', '3E0G83Z', '3E0G87Z', '3E0G8BZ', '3E0G8GC', '3E0G8NZ', '3E0G8SF', '3E0G8TZ', '3E1G38Z', '3E1G78Z', '3E1G88Z')
    baseDF = baseDF.withColumn("endoscopyPrcdr", F.when( F.size( F.expr( f"filter(prcdrCodeAll, x -> x in {endoscopyPrcdrCodes})") )>0, F.lit(1) ).otherwise(F.lit(0)))
    return baseDF

def add_endoscopy(baseDF):
    '''Endoscopy.
    Flags rows that contain any ICD10 procedure code from the endoscopy list (defined in add_endoscopyPrcdr) in prcdrCodeAll.
    Reference: https://journals.lww.com/ajg/abstract/2020/03000/safety_of_endoscopy_for_hospitalized_patients_with.14.aspx'''
    baseDF = add_endoscopyPrcdr(baseDF)
    baseDF = baseDF.withColumn("endoscopy", F.when( F.col("endoscopyPrcdr")==1, F.lit(1) ).otherwise(F.lit(0)))
    return baseDF

def add_intubationPrcdr(baseDF):
    '''ICD9 96.04 -> ICD10 "0BH17EZ", "0BH18EZ" 
       ICD9 96.05 -> ICD10 "0B717DZ", "0B718DZ", "0BH07DZ", "0WHQ7YZ"
    general equivalence mappings: https://www.nber.org/research/data/icd-9-cm-and-icd-10-cm-and-icd-10-pcs-crosswalk-or-general-equivalence-mappings
    https://www.neurology.org/doi/10.1212/CPJ.0000000000200143 (this defines as intubation only the first 2 ICD10 codes
    '''
    intubationPrcdrCodes = ("0BH17EZ", "0BH18EZ", "0B717DZ", "0B718DZ", "0BH07DZ", "0WHQ7YZ") 
    baseDF = baseDF.withColumn("intubationPrcdr", F.when( F.size( F.expr( f"filter(prcdrCodeAll, x -> x in {intubationPrcdrCodes})") )>0, F.lit(1) ).otherwise(F.lit(0)))
    return baseDF

def add_intubation(baseDF):
    baseDF = add_intubationPrcdr(baseDF)
    baseDF = baseDF.withColumn("intubation", F.when( F.col("intubationPrcdr")==1, F.lit(1) ).otherwise(F.lit(0)))
    return baseDF

def add_tracheostomyPrcdr(baseDF):
    '''ICD9 31.1, 31.21, 31.29 -> ICD10 "0B110F4", "0B110Z4", "0B113F4", "0B113Z4", "0B114F4", "0B114Z4" 
    see general equivalence mappings: https://www.nber.org/research/data/icd-9-cm-and-icd-10-cm-and-icd-10-pcs-crosswalk-or-general-equivalence-mappings'''
    #https://journals.lww.com/ccejournal/fulltext/2021/09000/the_epidemiology_of_adult_tracheostomy_in_the.12.aspx
    #https://cdn-links.lww.com/permalink/ccx/a/ccx_0_0_2021_08_07_kempker_cce-d-21-00030_sdc1.pdf
    tracheostomyPrcdrCodes = ("0B110F4", "0B110Z4", "0B113F4", "0B113Z4", "0B114F4", "0B114Z4")
    baseDF = baseDF.withColumn("tracheostomyPrcdr", F.when( F.size( F.expr( f"filter(prcdrCodeAll, x -> x in {tracheostomyPrcdrCodes})") )>0, F.lit(1) ).otherwise(F.lit(0)))
    return baseDF

def add_tracheostomy(baseDF):
    baseDF = add_tracheostomyPrcdr(baseDF)
    baseDF = baseDF.withColumn("tracheostomy", F.when( F.col("tracheostomyPrcdr")==1, F.lit(1) ).otherwise(F.lit(0)))
    return baseDF

def add_pegPrcdr(baseDF):
    '''percutaneous endoscopic gastrostomy
    ICD9 procedure code -> ICD10 
    43.11 -> "0DH63UZ", "0DH64UZ"
    43.19 -> "0D16074", "0D160J4", "0D160K4", "0D160Z4", "0D163J4", "0D16474", "0D164J4", "0D164K4", "0D164Z4",
             "0D16874", "0D168J4", "0D168K4", "0D168Z4"
    43.2 -> did not find any from the NBER crosswalk map
    44.32 -> "0DW04UZ", "0DW08UZ"
    from https://www.frontiersin.org/journals/aging-neuroscience/articles/10.3389/fnagi.2023.1276731/full#supplementary-material I also got
    "0DH60UZ", "0DH67UZ", "0DH68UZ", "0DHA[03478]UZ"
    '''
    pegPrcdrCodes = ("0DH63UZ", "0DH64UZ", "0D16074", "0D160J4", "0D160K4", "0D160Z4", "0D163J4", "0D16474", "0D164J4", "0D164K4", "0D164Z4",
                     "0D16874", "0D168J4", "0D168K4", "0D168Z4", "0DW04UZ", "0DW08UZ", "0DH60UZ", "0DH67UZ", "0DH68UZ", 
                     "0DHA0UZ", "0DHA3UZ", "0DHA4UZ", "0DHA7UZ", "0DHA8UZ")
    baseDF = baseDF.withColumn("pegPrcdr", F.when( F.size( F.expr( f"filter(prcdrCodeAll, x -> x in {pegPrcdrCodes})") )>0, F.lit(1) ).otherwise(F.lit(0)))
    return baseDF

def add_pegDgns(baseDF):
    '''percutaneous endoscopic gastrostomy status (history of PEG); ICD-10 Z93.1'''
    baseDF = baseDF.withColumn("pegDgns", F.when( F.array_contains(F.col("dgnsCodeAll"), "Z931"), F.lit(1) ).otherwise(F.lit(0)))
    return baseDF

def add_peg(baseDF):
    '''percutaneous endoscopic gastrostomy
    '''
    baseDF = add_pegPrcdr(baseDF)
    baseDF = baseDF.withColumn("peg", F.when( F.col("pegPrcdr")==1, F.lit(1) ).otherwise(F.lit(0)))
    return baseDF

def add_lifeSustainingTreatment(baseDF):
    '''Any life sustaining treatment: intubation, tracheostomy, or peg.'''
    baseDF = baseDF.withColumn("lifeSustainingTreatment",
                               F.when(
                                   F.col("intubation")+F.col("tracheostomy")+F.col("peg")>0, F.lit(1))
                                .otherwise(F.lit(0)))
    return baseDF

def add_life_sustaining_treatment_info(baseDF):
    '''Adds various columns related to life sustaining treatments'''
    baseDF = add_intubation(baseDF)
    baseDF = add_tracheostomy(baseDF)
    baseDF = add_peg(baseDF)
    baseDF = add_lifeSustainingTreatment(baseDF)
    return baseDF

def add_ohProvider(baseDF):
    # keep providers in OH (PRSTATE)
    # ohio is code 36, SSA code: CCW codebook of the Original Medicare claims (version L, V 1.18), PRVDR_STATE_CD, page 313,
    # https://www2.ccwdata.org/documents/10280/19022436/codebook-ffs-claims.pdf; first read at
    # https://resdac.org/cms-data/variables/state-code-claim-ssa (not found on 2026-12-19, the link might not work)
    ohProviderCondition = '(F.col("PRSTATE")=="36")'
    baseDF = baseDF.withColumn("ohProvider", F.when(eval(ohProviderCondition), 1).otherwise(0))
    return baseDF
            
def add_firstClaim(baseDF):
    eachDsysrtky=Window.partitionBy("DSYSRTKY")
    baseDF = baseDF.withColumn("firstClaim", ( F.col("ADMSN_DT_DAY")==F.min(F.col("ADMSN_DT_DAY")).over(eachDsysrtky) ).cast('int'))
    return baseDF

def add_firstClaimSum(baseDF):
    eachDsysrtky=Window.partitionBy("DSYSRTKY")
    baseDF = (baseDF.withColumn("firstClaimSum", F.sum(F.col("firstClaim")).over(eachDsysrtky)))
    return baseDF

def add_lastClaim(baseDF):

    eachDsysrtky=Window.partitionBy("DSYSRTKY")

    baseDF = (baseDF.withColumn("lastTHRU_DT_DAY",
                                F.max(F.col("THRU_DT_DAY")).over(eachDsysrtky))
                    .withColumn("lastClaim", #and mark it/them (could be more than 1)
                                F.when(F.col("THRU_DT_DAY")==F.col("lastTHRU_DT_DAY"),1)
                                 .otherwise(0))
                    .drop("lastTHRU_DT_DAY"))

    return baseDF

def add_lastClaimSum(baseDF):

    eachDsysrtky=Window.partitionBy("DSYSRTKY")

    baseDF = (baseDF.withColumn("lastClaimSum", F.sum(F.col("lastClaim")).over(eachDsysrtky)))

    return baseDF

def add_moreThan1ClaimsPerStay(baseDF):
    # claims with same beneficiary, organization, and admission date as defined as one hospitalization stay
    eachStay = Window.partitionBy(["DSYSRTKY","ORGNPINM","ADMSN_DT"])
    baseDF = baseDF.withColumn("moreThan1ClaimsPerStay", F.when(  F.count(F.col("DSYSRTKY")).over(eachStay) > 1, 1).otherwise(0))
    return baseDF

def add_minClaimNoPerStay(baseDF):
    eachStay = Window.partitionBy(["DSYSRTKY","ORGNPINM","ADMSN_DT"])
    baseDF = baseDF.withColumn("minClaimNoPerStay", F.min(F.col("CLAIMNO")).over(eachStay))
    return baseDF

def filter_minClaimNoPerStay(baseDF):
    return add_minClaimNoPerStay(baseDF).filter(F.col("CLAIMNO")==F.col('minClaimNoPerStay'))

def get_first_claims(baseDF):
    '''Returns the claims that correspond to the first visit, even when there are more than 1 claims/stay (or visit).'''
    baseDF = add_firstClaim(baseDF)
    baseDF = add_firstClaimSum(baseDF)
    baseDF = add_los(baseDF)
    baseDF = add_numberOfXOverY(baseDF, X="ORGNPINM", Y=["DSYSRTKY","ADMSN_DT"])
    baseDF = (baseDF
                 .filter(F.col("firstClaim")==1)
                         #single claim per stay and per day, keep them
                 .filter((F.col("firstClaimSum")==1) | 
                         #single claim per stay but more than 1 claims per day, keep the ones with LOS of 1
                         ((F.col("firstClaimSum")>1) & (F.col('los')==1) & (F.col("numberOfORGNPINMOverDSYSRTKYADMSN_DT")>1) ) | 
                         #more than 1 claims per stay, keep them for now
                         ((F.col("firstClaimSum")>1) & (F.col("numberOfORGNPINMOverDSYSRTKYADMSN_DT")==1)) ))
             #when there are more than 1 claims per day and both have LOS=1, I do not know their temporal order so filter them out
    baseDF = (add_numberOfXOverY(baseDF, X="ORGNPINM", Y=["DSYSRTKY","ADMSN_DT"])
                .filter(F.col("numberOfORGNPINMOverDSYSRTKYADMSN_DT")==1))
    baseDF = add_moreThan1ClaimsPerStay(baseDF) #mark the stays that were broken in more than 1 claims (145 claims, 2017)
    baseDF = add_minClaimNoPerStay(baseDF)
    baseDF = add_firstClaimSum(baseDF) #update first claim sums
    return baseDF

#def add_inToInTransfer(baseDF):
    #inpatient -> inpatient transfer is defined as the same beneficiary having claims from two different organizations on the same day
#    eachAdmissionDate = Window.partitionBy(["DSYSRTKY","ADMSN_DT"])
#    baseDF = baseDF.withColumn("inToInTransfer",
#                                F.when(  F.size(F.collect_set(F.col("ORGNPINM")).over(eachAdmissionDate)) > 1, 1)
#                                 .otherwise(0))
#    return baseDF

def add_numberOfXOverY(baseDF, X="ORGNPINM", Y=["DSYSRTKY","ADMSN_DT"]):
    #eachBeneficiaryAdmissionDate = Window.partitionBy(["DSYSRTKY","ADMSN_DT"])
    eachY = Window.partitionBy(Y)
    YasString = ''.join(Y)
    baseDF = baseDF.withColumn(f"numberOf{X}Over{YasString}", F.size(F.collect_set(F.col(X)).over(eachY)) )
    return baseDF                            

def add_provider_npi_info(baseDF, npiProviderDF):
    #gachColName = "gachPrimary" if primary else "gachAll"
    #rehabilitationColName = "rehabilitationPrimary" if primary else "rehabilitationAll"
    address = F.concat_ws(",",
                          F.col("Provider First Line Business Practice Location Address"),
                          F.col("Provider Second Line Business Practice Location Address"),
                          F.col("Provider Business Practice Location Address City Name"),
                          F.col("Provider Business Practice Location Address State Name"),
                          F.col("Provider Business Practice Location Address Postal Code").substr(1,5))
    baseDF = baseDF.join(npiProviderDF.select(
                          F.col("NPI").alias("ORGNPINM"),
                          F.col("primaryTaxonomy").alias("providerPrimaryTaxonomy"),
                          F.col("gachPrimary"), F.col("gachAll"),
                          F.col("rachPrimary"), F.col("rachAll"),
                          F.col("cahPrimary"), F.col("cahAll"),
                          F.col("rehabilitationPrimary").alias("rehabilitationFromTaxonomyPrimary"), 
                          F.col("rehabilitationAll").alias("rehabilitationFromTaxonomyAll"), 
                          F.col("psychiatricHospital"),
                          F.col("pediatricHospital"),
                          F.col("ltcHospital"),
                          F.col("Provider Organization Name (Legal Business Name)").alias("providerName"),
                          F.col("Provider Other Organization Name").alias("providerOtherName"),
                          #concat_ws gives "" when all five parts are null, made null so it is not geocoded as an address
                          F.when(address != "", address).alias("providerAddress"),
                          F.col("Provider Business Practice Location Address Postal Code").substr(1,5).alias("providerZip"),
                          F.col("Provider Business Practice Location Address State Name").alias("providerState")),
                      on = ["ORGNPINM"],
                      how = "left_outer")
    return baseDF

def add_providerCountyName(baseDF,cbsaDF): #assumes providerFIPS

    #if ever run into problems, eg a lot of nulls, the CMS hospital cost reports also have the county of providers

    #medicareHospitalInfo works well for inpatient claims, but is less complete for outpatient claims
    #baseDF = baseDF.join(medicareHospitalInfoDF
    #                          .select(
    #                                 F.col("Facility ID"),  
    #                                 F.lower(F.trim(F.col("County Name"))).alias("providerCounty")),
    #                     on=[ F.col("Facility ID")==F.col("PROVIDER") ],
    #                     how="left_outer")
    #baseDF = baseDF.drop("Facility ID")

    #if you know the providerFIPS, this is the best way to find the county name
    #but...in the cbsaDF there are two rows for the Los Angeles county...because for this county, and only this county,
    #there is a single FIPS code but two SSA codes and exactly the same county name
    #each of the two SSA codes apparently includes two different parts of the LA county, different zip codes
    #search this document for 05200 to read a bit: https://www.reginfo.gov/public/do/DownloadDocument?objectID=69093000
    baseDF = (baseDF.join(
                        cbsaDF
                            .select(
                                F.col("countyname").alias("providerCountyName"),
                                F.col("fipscounty").alias("providerFIPS"))
                            .distinct(),
                        on="providerFIPS",
                        how="left_outer"))

    return baseDF

def add_providerRegion(baseDF):
    westCondition = '(F.col("providerStateFIPS").isin(usRegionFipsCodes["west"]))' 
    southCondition = '(F.col("providerStateFIPS").isin(usRegionFipsCodes["south"]))'
    midwestCondition = '(F.col("providerStateFIPS").isin(usRegionFipsCodes["midwest"]))'
    northeastCondition = '(F.col("providerStateFIPS").isin(usRegionFipsCodes["northeast"]))'
    baseDF = baseDF.withColumn("providerRegion",
                               F.when( eval(westCondition), 4)
                                .when( eval(southCondition), 3)
                                .when( eval(midwestCondition), 2)
                                .when( eval(northeastCondition), 1) 
                                .otherwise(F.lit(None)))

    return baseDF

def add_ccnCah(baseDF):
    #https://www.cms.gov/regulations-and-guidance/guidance/transmittals/downloads/r29soma.pdf   this is the CMS manual system
    baseDF = baseDF.withColumn("ccnCah", F.when( ((F.substring(F.col("PROVIDER"),3,4).cast('int') >= 1300) & 
                                                  (F.substring(F.col("PROVIDER"),3,4).cast('int') <= 1399) ), 1)
                                          .otherwise(0))
    return baseDF

#def add_providerFIPSToNulls(baseDF,posDF,zipToCountyDF): #assumes add_providerCounty

    #for the rest 0.1% I will use a probabilistic method to get the fips county, but even with this method there will still be some nulls

    #baseDF = baseDF.join(zipToCountyDF
    #                               .filter(F.col("countyForZip")==1) 
    #                               .select(F.col("zip"),F.col("county").alias("providerFIPSzipToCounty")),
    #          on= [  (zipToCountyDF["zip"]==baseDF["providerZip"]) ],
    #          how="left_outer")

    #baseDF = baseDF.drop("zip")

    #baseDF = baseDF.withColumn("providerFIPS",
    #                           F.when( F.col("providerFIPS").isNull(), F.col("providerFIPSzipToCounty"))
    #                            .otherwise( F.col("providerFIPS") ))

    #baseDF = baseDF.drop("providerFIPSzipToCounty")

    #return baseDF

def add_providerIn50StatesOrDc(baseDF):
    '''The SSA state code for provider or facility is one of the 50 US states or DC.
    SSA code 48 = Virgin Islands, SSA code 40 = Puerto Rico.'''
    condition = ' (F.col("PRSTATE").cast("int") < 54) & (F.col("PRSTATE").cast("int") != 40) & (F.col("PRSTATE").cast("int") != 48) '
    baseDF = baseDF.withColumn("providerIn50StatesOrDc", F.when( eval(condition), 1).otherwise(0))
    return baseDF

def get_providerIn50StatesOrDcClaims(baseDF):
    '''Keeps only the claims of providers in the 50 US states or DC, see add_providerIn50StatesOrDc.'''
    #the flag is constant 1 after the filter
    return baseDF.filter(F.col("providerIn50StatesOrDc")==1).drop("providerIn50StatesOrDc")

def get_afterYearClaims(baseDF, year, claimType="ip"):
    '''Keeps only the claims whose anchor date (ip: admission, op: through, see _anchor) falls after year.'''
    return baseDF.filter(F.col(f"{_anchor(claimType, 'get_afterYearClaims')}_YEAR")>year)

def add_provider_pos_info(baseDF, posDF):
    #I found that CBSA will duplicate some of my baseDF rows, I did not look into why because I found that posDF can be used as well
    #baseDF = baseDF.join(cbsaDF
    #                         .select(
    #                            F.lower(F.trim(F.col("countyname"))).alias("countyname"),
    #                            F.upper(F.trim(F.col("state"))).alias("state"),
    #                            F.col("fipscounty").alias("providerFips")),
    #                     on=[ (F.col("countyname")==F.col("providerCounty")) & (F.col("state")==F.col("providerState")) ],
    #                     #on=[F.col("countyname").contains(F.col("providerCounty"))], #in 1 test gave identical results as above
    #                     how="left_outer")
    #the posDF will give me ~99.9%of the providerFIPS codes
    baseDF = (baseDF.join(posDF
                           .select( F.col("PRVDR_NUM").alias("PROVIDER"), F.col("providerFIPS"), F.col("providerStateFIPS"),
                                    F.col("GNRL_CNTL_TYPE_CD"), 
                                    F.col("posCah"),
                                    F.col("posIsRural") ),
                         on=["PROVIDER"],
                         how="left_outer"))
    return baseDF

def add_provider_system_info(baseDF, chspHospDF):
    '''The providerSysId variable indicates whether a hospital is part of a health system or not.
    If this variable is Null then the hospital is not part of a health system.
    eg see page 21 of https://www.ahrq.gov/sites/default/files/wysiwyg/chsp/compendium/2021-hospital-linkage-techdoc-rev.pdf
    There are 4073 non null health sys id values in the chspHospDF and 2652 null values consistent with the Table IV.1 in the PDF.
    I am referring just to hospitals because the chspHospDF is the hospital linkage file from AHRQ.'''
    baseDF = baseDF.join(chspHospDF.select(F.col("ccn").alias("PROVIDER"),
                                           F.col("health_sys_id").alias("providerSysId"),
                                           F.col("isVI").alias("providerIsVI"),
                                           F.col("year").alias("THRU_DT_YEAR")),
                         on=["THRU_DT_YEAR","PROVIDER"],
                         how="left_outer")
    return baseDF

def add_providerCmi(baseDF, cmiDF):
    baseDF = baseDF.join(cmiDF.select(F.col("provider").alias("PROVIDER"), F.col("year").alias("THRU_DT_YEAR"), F.col("casemixindex").alias("providerCmi")),
                         on=["THRU_DT_YEAR","PROVIDER"],
                         how="left_outer")
    return baseDF

def add_provider_hrr_info(baseDF, zipToHrrDF): #assumes providerZip
    '''Dartmouth Atlas hospital service area (hsa) and hospital referral region (hrr) of the provider, found from the zip code
    of the provider and the year of the claim (https://data.dartmouthatlas.org/supplemental/).
    Dartmouth has not published crosswalks after 2019 so the claims after 2019 use the 2019 crosswalk (see get_filenames),
    hsa and hrr boundaries do not change over time, only the list of zip codes does.
    Claims with a zip code that is not in the crosswalk of their year, or from a year without a crosswalk, get nulls.'''
    baseDF = baseDF.join(zipToHrrDF.select(F.col("zip").alias("providerZip"),
                                           F.col("year").alias("THRU_DT_YEAR"),
                                           F.col("hsanum").alias("providerHsa"),
                                           F.col("hrrnum").alias("providerHrr"),
                                           F.col("hrrcity").alias("providerHrrCity"),
                                           F.col("hrrstate").alias("providerHrrState")),
                         on=["providerZip","THRU_DT_YEAR"],
                         how="left_outer")
    return baseDF

def add_provider_info(baseDF, data):
    baseDF = add_provider_npi_info(baseDF, data["npi"])
    baseDF = add_provider_hrr_info(baseDF, data["zipToHrr"])
    baseDF = add_provider_pos_info(baseDF, data["pos"])
    baseDF = add_providerRegion(baseDF)
    baseDF = add_ccnCah(baseDF)
    baseDF = add_rehabilitation(baseDF)
    baseDF = add_hospitalFromClaim(baseDF)
    baseDF = add_providerCountyName(baseDF, data["cbsa"])
    baseDF = add_provider_rucc_info(baseDF, data["ersRucc"])
    baseDF = add_providerMaPenetration(baseDF, data["maPenetration"])
    #right now I prefer cost report data because they seem to be about 99.5% complete, vs 80% complete for cbi
    #baseDF = add_cbi_info(baseDF, cbiDF)
    baseDF = add_aha_info(baseDF, data["aha"])
    baseDF = add_hcris_info(baseDF, data["hcris"])
    baseDF = add_provider_stroke_certification_info(baseDF, data["ccnStrokeCertification"])
    baseDF = add_provider_system_info(baseDF, data["chspHosp"])
    baseDF = add_providerCmi(baseDF, data["cmi"])
    baseDF = add_providerIn50StatesOrDc(baseDF)
    return baseDF

def add_osu(baseDF):

    osuNpi = ["1447359997"]  # set the NPI(s) I will use for OSU

    osuCondition = '(F.col("ORGNPINM").isin(osuNpi))' # do NOT forget the parenthesis!!

    # add a column to indicate which claims were at OSU
    baseDF = baseDF.withColumn("osu", 
                               F.when(eval(osuCondition) ,1) #set them to true
                                .otherwise(0)) #otherwise false

    return baseDF

def add_evtDrg(baseDF):
    #https://svn.bmj.com/content/6/2/194
    baseDF = add_ccvPrcdr(baseDF)
    drgCodes=[23,24]
    drgCondition = '((F.col("DRG_CD").isin(drgCodes)) & (F.col("ccvPrcdr")==0) & (F.col("ishStrokeDgns")==1))'
    baseDF = baseDF.withColumn("evtDrg", F.when( eval(drgCondition), 1).otherwise(0))
    return baseDF

def add_ccvPrcdr(baseDF):
    #the codes of online supplemental table IV of https://svn.bmj.com/content/6/2/194, in its order, with three codes
    #that are in none of CMS's ICD-10-PCS order files (FY2016, 2017, 2019, 2021, 2025, 2026 checked) replaced by the
    #one code their group lacks, valid in all those years: 0W010ZZ -> 0W910ZZ, 0WP14HZ -> 0WP14YZ, 0WW00Z -> 0WW100Z;
    #and the repeated 0NP007Z and 00H003Z listed once
    #procedure codes for craniotomy or craniectomy
    ccPrcdrCodes = ("00J00ZZ", "00W00JZ", "00W00KZ", "0N800ZZ", "0N803ZZ", "0N804ZZ", "0NC10ZZ", "0NC13ZZ", "0NC14ZZ", "0NC30ZZ", "0NC33ZZ",
                  "0NC34ZZ", "0NC40ZZ", "0NC43ZZ", "0NC44ZZ", "0NC50ZZ", "0NC53ZZ", "0NC54ZZ", "0NC60ZZ", "0NC63ZZ", "0NC64ZZ", "0NC70ZZ",
                  "0NC73ZZ", "0NC74ZZ", "0NH00MZ", "0NH03MZ", "0NH04MZ", "0NP000Z", "0NP004Z", "0NP005Z", "0NP007Z", "0NP00KZ",
                  "0NP00SZ", "0NP030Z", "0NP034Z", "0NP037Z", "0NP03KZ", "0NP03SZ", "0NP040Z", "0NP044Z", "0NP047Z", "0NP04KZ", "0NP04SZ",
                  "0NP0X4Z", "0NP0XSZ", "0NW000Z", "0NW004Z", "0NW005Z", "0NW007Z", "0NW00JZ", "0NW00KZ", "0NW00MZ", "0NW00SZ", "0NW030Z",
                  "0NW034Z", "0NW035Z", "0NW037Z", "0NW03JZ", "0NW03KZ", "0NW03MZ", "0NW03SZ", "0NW040Z", "0NW044Z", "0NW045Z", "0NW047Z",
                  "0NW04JZ", "0NW04KZ", "0NW04MZ", "0NW04SZ", "0W9100Z", "0W910ZZ", "0W9130Z", "0W913ZZ", "0W9140Z", "0W914ZZ", "0WC10ZZ",
                  "0WC13ZZ", "0WC14ZZ", "0WH10YZ", "0WH13YZ", "0WH14YZ", "0WJ10ZZ", "0WP100Z", "0WP101Z", "0WP10JZ", "0WP10YZ", "0WP130Z", 
                  "0WP131Z", "0WP13JZ", "0WP13YZ", "0WP140Z", "0WP141Z", "0WP14JZ", "0WP14YZ", "0WW100Z", "0WW101Z", "0WW103Z", "0WW10JZ", 
                  "0WW10YZ", "0WW130Z", "0WW131Z", "0WW133Z", "0WW13JZ", "0WW13YZ", "0WW140Z", "0WW141Z", "0WW143Z", "0WW14JZ", "0WW14YZ",
                  "0N500ZZ", "0N503ZZ", "0N504ZZ", "0NB00ZZ", "0NB03ZZ", "0NB04ZZ", "0NT10ZZ", "0NT30ZZ", "0NT40ZZ", "0NT50ZZ", "0NT60ZZ",
                  "0NT70ZZ", "009100Z", "00910ZZ", "00C10ZZ", "00C13ZZ", "00C14ZZ", "009000Z", "00900ZZ", "009030Z", "00903ZZ", "009040Z",
                  "00904ZZ", "00C00ZZ", "00C03ZZ", "00C04ZZ", "00H003Z", "00H00YZ", "00H032Z", "00H033Z", "00H03YZ", "00H042Z",
                  "00H043Z", "00H04YZ", "00H602Z", "00H603Z", "00H60YZ", "00H632Z", "00H633Z", "00H63YZ", "00H642Z", "00H643Z", "00H64YZ",
                  "00P000Z", "00P002Z", "00P003Z", "00P007Z", "00P00JZ", "00P00KZ", "00P00YZ", "00P030Z", "00P032Z", "00P033Z", "00P037Z",
                  "00P03JZ", "00P03KZ", "00P03YZ", "00P040Z", "00P042Z", "00P043Z", "00P047Z", "00P04JZ", "00P04KZ", "00P04YZ", "00P600Z",
                  "00P602Z", "00P603Z", "00P60YZ", "00P630Z", "00P632Z", "00P633Z", "00P63YZ", "00P640Z", "00P642Z", "00P643Z", "00P64YZ",
                  "00P6X2Z", "00W000Z", "00W002Z", "00W003Z", "00W007Z", "00W00MZ", "00W00YZ", "00W030Z", "00W032Z", "00W033Z", "00W037Z",
                  "00W03JZ", "00W03KZ", "00W03MZ", "00W03YZ", "00W040Z", "00W042Z", "00W043Z", "00W047Z", "00W04JZ", "00W04KZ", "00W04MZ",
                  "00W04YZ", "00W600Z", "00W602Z", "00W603Z", "00W60MZ", "00W60YZ", "00W630Z", "00W632Z", "00W633Z", "00W63MZ", "00W63YZ",
                  "00W640Z", "00W642Z", "00W643Z", "00W64MZ", "00W64YZ", "00B70ZZ", "00B73ZZ", "00B74ZZ", "00500ZZ", "00503ZZ", "00504ZZ",
                  "00B00ZZ", "00B03ZZ", "00B04ZZ")
    #procedure codes for ventriculostomy. Table IV also lists Z982, left out: it is the ICD-10-CM status code "presence
    #of cerebrospinal fluid drainage device", never a procedure code, and as a diagnosis it marks a drain or shunt the
    #patient already has (often from before the stay), not a ventriculostomy in the stay, which has a code below
    vPrcdrCodes = ("009600Z", "009630Z", "009640Z", "001607B", "00160JB", "00160KB", "001637B", "00163JB", "00163KB", "001647B",
                   "00164JB", "00164KB", "009130Z", "00913ZZ", "009140Z", "00914ZZ", "009230Z", "00923ZZ", "009240Z", "00924ZZ", "009430Z",
                   "00943ZZ", "009440Z", "00944ZZ", "009530Z", "009540Z", "00954ZZ", "00963ZZ", "00994ZZ")  
    baseDF = baseDF.withColumn("ccvPrcdr",
                               F.when( (F.size( F.expr( f"filter(prcdrCodeAll, x -> x in {ccPrcdrCodes})") )>0)
                                       | (F.size( F.expr( f"filter(prcdrCodeAll, x -> x in {vPrcdrCodes})") )>0), 1).otherwise(0))
    return baseDF

def add_evtPrcdr(baseDF):
    evtPrcdrCodes=("03CG3ZZ","03CH3ZZ","03CJ3ZZ","03CK3ZZ","03CL3ZZ","03CM3ZZ","03CN3ZZ","03CP3ZZ","03CQ3ZZ")
    baseDF = baseDF.withColumn("evtPrcdr", F.when( F.size( F.expr( f"filter(prcdrCodeAll, x -> x in {evtPrcdrCodes})") )>0, 1).otherwise(0))
    #a different approach, not sure if this is slower/faster
    #evtPrcdrCodes=["03CG3ZZ","03CH3ZZ","03CJ3ZZ","03CK3ZZ","03CL3ZZ","03CM3ZZ","03CN3ZZ","03CP3ZZ","03CQ3ZZ"]
    #evtPrcdrCondition = '(' + '|'.join('(F.col(' + f'"ICD_PRCDR_CD{x}"' + ').isin(evtPrcdrCodes))' for x in range(1,26)) +')'
    #evtCondition = '( (F.col("evtDrg")==1) | (F.col("evtPrcdr")==1) )' # do NOT forget the parenthesis!!!
    #baseDF = baseDF.withColumn("evt", 
    #                           F.when(eval(evtCondition) ,1) #set them to true
    #                            .otherwise(0)) #otherwise false
    return baseDF

def add_evt(baseDF):
    '''EVT takes place only in inpatient settings. This is stated in the main reference, in the paragraph where they define the process
    for detecting EVT in the claims.
    Main reference: https://svn.bmj.com/content/6/2/194
    As in the main reference: any of the EVT procedure codes (evtPrcdr), or DRG 23 or 24 with a principal diagnosis of
    ischemic stroke and no craniotomy/craniectomy/ventriculostomy procedure code (evtDrg, ccvPrcdr; see add_ccvPrcdr
    for where its code list differs from the reference's table).'''
    baseDF = add_evtDrg(baseDF)
    baseDF = add_evtPrcdr(baseDF)
    evtCondition = '( (F.col("evtDrg")==1) | (F.col("evtPrcdr")==1) )' # do NOT forget the parenthesis!!!
    baseDF = baseDF.withColumn("evt", F.when(eval(evtCondition) ,1).otherwise(0)) 
    return baseDF

def add_evtOsu(baseDF):
    return baseDF.withColumn("evtOsu", F.col("osu")*F.col("evt"))

def add_tpaDrg(baseDF):
    tpaDrgCodes = [61,62,63]
    tpaDrgCondition = '( (F.col("DRG_CD").isin(tpaDrgCodes)) | ( (F.col("DRG_CD")==65) & ( (F.col("tpaPrcdr")==1)|(F.col("tpaDgns")==1) ) ) )'
    baseDF = baseDF.withColumn("tpaDrg", F.when( eval(tpaDrgCondition), 1).otherwise(0))
    return baseDF

def add_tpaPrcdr(baseDF):
    tpaPrcdrCodes = ("3E03317", "3E03317")
    baseDF = baseDF.withColumn("tpaPrcdr", F.when( F.size( F.expr( f"filter(prcdrCodeAll, x -> x in {tpaPrcdrCodes})") )>0, 1).otherwise(0))
    return baseDF

def add_tpaDgns(baseDF):
    #this diagnostic code is: Status post administration of tPA (rtPA) in a different facility within the last 24 
    #hours prior to admission to current facility, so this code should not be used to identify tpa performed at the provider of the claim (I think)
    tpaDgnsCodes = ("Z9282", "Z9282")
    baseDF = (baseDF.withColumn("tpaDgnsCodes", F.expr( f"filter(dgnsCodeAll, x -> x in {tpaDgnsCodes})")) 
                    .withColumn("tpaDgns", F.when( F.size(F.col("tpaDgnsCodes"))>0,     1).otherwise(0))
                    .drop("tpaDgnsCodes"))
    return baseDF

def add_tpaCpt(baseDF):
    #CPT codes from: https://svn.bmj.com/content/6/2/194
    tpaCptCodes = ("37195", "37201", "37202")
    eachClaim = Window.partitionBy("CLAIMNO")
    #find tpa cpt codes in claims
    baseDF = (baseDF.withColumn("hcpcsCodeAll", F.collect_set(F.col("HCPCS_CD")).over(eachClaim))
                    .withColumn("tpaCptCodes", F.expr(f"filter(hcpcsCodeAll, x -> x in {tpaCptCodes})"))
                    #if tpa cpt codes are found, then tpaCpt was performed
                    .withColumn("tpaCpt", F.when( F.size(F.col("tpaCptCodes"))>0,     1).otherwise(0))
                    .drop("tpaCptCodes"))
    return baseDF

# main reference: https://svn.bmj.com/content/6/2/194
# the current implementation includes two differences with the main reference:
# We did not use CPT codes to find tpa claims.
# We use the 4 DRG codes they used but they coupled DRG code 65 with a DGNS code indicating alteplase receipt and we did not do that.
def add_tpa(baseDF, inpatient=True):
    # tPA can take place in either outpatient or inpatient setting
    # however, in an efficient health care world, tPA would be administered at the outpatient setting
    # perhaps with the help of telemedicine and the bigger hub's guidance, and then the patient would be transferred to the bigger hospital
    # the diagnostic code from IP should be consistent with the procedure code from outpatient but check this
    # tpa can be found in DRG, DGNS and PRCDR codes

    #a different approach, not sure if this is faster/slower
    #tpaDgnsCodes = ["Z9282"]
    #tpaPrcdrCodes = ["3E03317"]
    #tpaPrcdrCondition = '(' + '|'.join('(F.col(' + f'"ICD_PRCDR_CD{x}"' + ').isin(tpaPrcdrCodes))' for x in range(1,26)) +')'
    #tpaDgnsCondition = '(' + '|'.join('(F.col(' + f'"ICD_DGNS_CD{x}"' + ').isin(tpaDgnsCodes))' for x in range(1,26)) +')'
    #if (inpatient):
    #    tpaCondition = '(' + tpaDrgCondition + '|' + tpaPrcdrCondition + '|' + tpaDgnsCondition + ')' # inpatient condition
    #else:
    #    tpaCondition = tpaPrcdrCondition # outpatient condition   
    baseDF = add_tpaPrcdr(baseDF) #common for both inpatient and outpatient
    if (inpatient):
        baseDF = add_tpaDgns(baseDF) #used only in inpatient
        baseDF = add_tpaDrg(baseDF)
        tpaCondition = '( (F.col("tpaDrg")==1) | (F.col("tpaPrcdr")==1) | (F.col("tpaDgns")==1) )' # do NOT forget the parenthesis!!!
    else:
        tpaCondition = '( (F.col("tpaPrcdr")==1) )'
    baseDF = baseDF.withColumn("tpa", F.when(eval(tpaCondition),1).otherwise(0))
    return baseDF

def add_dgnsCodeAll(baseDF):
    dgnsCodeColumns = [f"ICD_DGNS_CD{x}" for x in range(1,26)]
    baseDF = baseDF.withColumn("dgnsCodeAll", F.array(dgnsCodeColumns))
    return baseDF

def add_prcdrCodeAll(baseDF):
    prcdrCodeColumns = [f"ICD_PRCDR_CD{x}" for x in range(1,26)]
    baseDF = baseDF.withColumn("prcdrCodeAll", F.array(prcdrCodeColumns))
    return baseDF

def add_poaCodeAll(baseDF):
    '''Adds a column poaCodeAll that contains an array of all present on admission codes (CLM_POA_IND_SW1 through CLM_POA_IND_SW25).'''
    poaCodeColumns = [f"CLM_POA_IND_SW{x}" for x in range(1,26)]
    baseDF = baseDF.withColumn("poaCodeAll", F.array(poaCodeColumns))
    return baseDF

def add_dgnsPoaCodeAll(baseDF):
    '''Adds a column that contains all the diagnostic codes that were present on admission.'''
    baseDF = (baseDF.withColumn("dgnsPoaCodeStruct", F.arrays_zip("dgnsCodeAll", "poaCodeAll"))
                    .withColumn("dgnsPoaFilteredCodeStruct", F.expr("filter(dgnsPoaCodeStruct, x -> x.poaCodeAll == 'Y')"))
                    .withColumn("dgnsPoaCodeAll", F.expr("transform(dgnsPoaFilteredCodeStruct, x -> x.dgnsCodeAll)"))
                    .drop("dgnsPoaCodeStruct", "dgnsPoaFilteredCodeStruct"))
    return baseDF

def add_tpaOsu(baseDF):
    return baseDF.withColumn("tpaOsu", F.col("osu")*F.col("tpa"))

#def add_beneficiary_info(baseDF,mbsfDF): #assumes add_ssaCounty

    # assumes baseDF includes columns from add_admission_date_info and add_through_date_info
    # county codes can be an issue because MBSF includes a county code for mailing address and 12 county codes 
    # for each month, need to decide at the beginning which county code to use for each patient

    #baseDF = baseDF.join( 
    #                     mbsfDF
    #                         .select(
    #                            F.col("DSYSRTKY"),F.col("SEX"),F.col("RACE"),F.col("AGE"),F.col("RFRNC_YR"),F.col("ssaCounty")),
    #                     on = [ baseDF["DSYSRTKY"]==mbsfDF["DSYSRTKY"],
    #                            F.col("ADMSN_DT_YEAR")==F.col("RFRNC_YR")],
    #                     how = "inner")

    #baseDF=baseDF.drop(mbsfDF["DSYSRTKY"]).drop(mbsfDF["RFRNC_YR"]) #no longer need these

    #return baseDF

def add_beneficiary_info(baseDF, mbsfDF, data, lastObservableDay, claimType="op"):
    '''lastObservableDay makes the mortality flags NULL rather than 0 for claims whose follow-up window
    extends past the end of the loaded data. See add_XDaysAfterYDateDead.'''
    baseDF = add_mbsf_info(baseDF,mbsfDF)
    baseDF = add_daysDeadAfterThroughDate(baseDF)
    baseDF = add_90DaysAfterThroughDateDead(baseDF, lastObservableDay)
    baseDF = add_365DaysAfterThroughDateDead(baseDF, lastObservableDay)
    if (claimType=="ip"):
        baseDF = add_daysDeadAfterAdmissionDate(baseDF)
        baseDF = add_30DaysAfterAdmissionDateDead(baseDF, lastObservableDay)
        baseDF = add_90DaysAfterAdmissionDateDead(baseDF, lastObservableDay)
        baseDF = add_365DaysAfterAdmissionDateDead(baseDF, lastObservableDay)
 
    baseDF = add_fips_info(baseDF, data["cbsa"]) 
    baseDF = add_rucc(baseDF, data["ersRucc"])
    baseDF = add_region(baseDF)

    return baseDF

def add_mbsf_info(baseDF,mbsfDF):
    eachDsysrtkyYear = Window.partitionBy(["DSYSRTKY","RFRNC_YR"]).orderBy("DSYSRTKY")
    #first join will bring in all non-death related information, specific to beneficiary and year
    baseDF = (baseDF.join(mbsfDF.select( F.col("DSYSRTKY"), F.col("RFRNC_YR").alias("THRU_DT_YEAR"), F.col("fipsCounty").alias("mbsfFipsCounty"),
                                         F.col("AGE").alias("mbsfAge"), #aliasing with mbsf to distinguish from similar claim variables that may be different
                                         F.col("ffsFirstMonth"), F.col("anyEsrd").alias("mbsfAnyEsrd"), F.col("medicaidEver"), F.col("SEX").alias("mbsfSex"), 
                                         F.col("RACE").alias("mbsfRace"), F.col("rucc").alias("mbsfRucc"), F.col("region").alias("mbsfRegion"),
                                         F.col("maPenetration").alias("mbsfMaPenetration"),
                                         F.col("meanContinuousFfsAndRfrncYrForCountyYear").alias("mbsfMeanContinuousFfsAndRfrncYrForCountyYear"),
                                         F.col("medianHhIncome").alias("mbsfMedianHhIncome"), 
                                         F.col("medianHhIncomeAdjusted").alias("mbsfMedianHhIncomeAdjusted"),
                                         F.col("medianDistanceEd").alias("mbsfMedianDistanceEd"), 
                                         F.col("medianDistanceIcu").alias("mbsfMedianDistanceIcu"), 
                                         F.col("medianDistanceTrauma").alias("mbsfMedianDistanceTrauma") ),
                                         #I do not have this information for all years so I am excluding them
                                         #F.col("totalNeuroSurgeons"), F.col("cvDeathsRate"), F.col("preventableCvDeathRate"), F.col("strokeDeathRate"), 
                                         #F.col("medianDistanceUc")
                          on = ["DSYSRTKY", "THRU_DT_YEAR"], #this join must be done on both dsysrtky and year
                          how = "left_outer"))
    #second join will bring in all death related information, specific only to beneficiary
    baseDF = add_death_date_info(baseDF, mbsfDF)
    return baseDF

def add_ssaCounty(baseDF):
    '''Beneficiary's SSA county.'''
    baseDF = baseDF.withColumn("ssaCounty", F.concat( F.col("STATE_CD"), F.col("CNTY_CD")))
                                    #F.col("STATE_CD").substr(1,2), F.format_string("%03d",F.col("CNTY_CD"))))
    return baseDF

def add_fipsCounty(baseDF, cbsaDF):
    '''Beneficiary's FIPS county.'''
    baseDF = baseDF.join(cbsaDF.select(F.col("ssaCounty"),F.col("fipsCounty")),
                         on=["ssaCounty"],
                         how="left_outer")
    return baseDF

def add_fipsState(baseDF):
    '''Beneficiary's FIPS state.'''
    baseDF = baseDF.withColumn("fipsState", F.col("fipsCounty").substr(1,2))
    return baseDF

def add_fips_info(baseDF, cbsaDF):
    baseDF = add_fipsCounty(baseDF, cbsaDF)
    baseDF = add_fipsState(baseDF)
    return baseDF

def add_countyName(baseDF,cbsaDF):
    #left: a claim whose county the crosswalk lacks keeps its row, with a null name, an inner join dropped it
    baseDF = baseDF.join(cbsaDF.select(F.col("countyName"),F.col("ssaCounty")),
                         on = ["ssaCounty"],
                         how = "left_outer")
    return baseDF

def add_rucc(baseDF, ersRuccDF):
    baseDF = baseDF.join(ersRuccDF.select(F.col("FIPS").alias("fipsCounty"),F.col("RUCC_2013").alias("rucc")),
                          on="fipsCounty",
                          how="left_outer")
    return baseDF

def add_region(baseDF): 
    '''Beneficiary's region based on the claim's beneficiary's FIPS state code.'''
    westCondition = '(F.col("fipsState").isin(usRegionFipsCodes["west"]))'
    southCondition = '(F.col("fipsState").isin(usRegionFipsCodes["south"]))'
    midwestCondition = '(F.col("fipsState").isin(usRegionFipsCodes["midwest"]))'
    northeastCondition = '(F.col("fipsState").isin(usRegionFipsCodes["northeast"]))'

    baseDF = baseDF.withColumn("region",
                               F.when( eval(westCondition), 4)
                                .when( eval(southCondition), 3)
                                .when( eval(midwestCondition), 2)
                                .when( eval(northeastCondition), 1)
                                .otherwise(F.lit(None)))

    return baseDF

def add_regional_info(baseDF, censusDF):

    baseDF = (baseDF.join(
                           censusDF
                               .select(
                                   F.col("fipsCounty"),
                                   F.col("populationDensity"),
                                   F.col("bsOrHigher"),
                                   F.col("medianHouseholdIncome"),
                                   F.col("unemploymentRate")),
                           on=["fipsCounty"],
                           how="left"))

    return baseDF

def add_regional_info_from_ers(baseDF,ersPeopleDF, ersJobsDF, ersIncomeDF):

     #if you want to use usda ers data for the regional factors

     baseDF = (baseDF.join(
                           ersPeopleDF
                               .select(
                                   F.col("FIPS"),
                                   F.col("PopDensity2010"),F.col("Ed5CollegePlusPct")),
                            on=[F.col("FIPS")==F.col("fipsCounty")],
                            how="left"))

     #drop the duplicate column
     baseDF = baseDF.drop(F.col("FIPS"))

     baseDF = (baseDF.join(
                           ersJobsDF
                               .select(
                                   F.col("FIPS"),
                                   F.col("UnempRate2019")),
                            on=[F.col("FIPS")==F.col("fipsCounty")],
                            how="left"))

     #drop the duplicate column
     baseDF = baseDF.drop(F.col("FIPS"))

     baseDF = (baseDF.join(
                           ersIncomeDF
                               .select(
                                   F.col("FIPS"),
                                   F.col("Median_HH_Inc_ACS")),
                           on=[F.col("FIPS")==F.col("fipsCounty")],
                           how="left"))

     #drop the duplicate column
     baseDF = baseDF.drop(F.col("FIPS"))

     return baseDF

def get_aggregate_summary(baseDF, aggItems, aggBy = ["ssaCounty"], alsoReturnItems=[]): #aggWhat must be an iterable of strings-column names

    baseDF.persist() #since I will use this in a loop make it persist in memory
    baseDF.count()

    eachUnit = Window.partitionBy(aggBy)

    #every row of the unit, also those whose unit is null (unknown county): counting the unit column would skip them and
    #leave those claims with a total of 0 (tests/cms/test_aggregate_summary.py)
    baseDF = baseDF.withColumn("total", #find total in unit
                               F.count(F.lit(1)).over(eachUnit))
    returnItems = aggBy + ["total"] + alsoReturnItems

    for i in aggItems:
        baseDF = baseDF.withColumn(i+"InUnit", #add unit counts
                                   F.sum(F.col(i)).over(eachUnit))
        returnItems = returnItems + [f'{i}InUnit']

        baseDF = baseDF.withColumn(i+"InUnitPerCent", #add unit percentage
                                   F.round(100.*F.col(i+"InUnit") / F.col("total"),1))
        returnItems = returnItems + [f'{i}InUnitPerCent']

    aggregateSummary = baseDF.select(returnItems).distinct() #returnWhat cannot be tuple, list works

    aggregateSummary.persist() #since a loop was involved in calculating this, make it persist in memory
    aggregateSummary.count()

    return aggregateSummary

def add_rehabilitationFromCCN(baseDF):
    #https://www.cms.gov/regulations-and-guidance/guidance/transmittals/downloads/r29soma.pdf
    #this function is using CCN numbers to flag rehabilitation hospitals and rehabilitation units within hospitals
    # an example: https://pubmed.ncbi.nlm.nih.gov/18996234/
    baseDF = baseDF.withColumn("rehabilitationFromCCN",
                               F.when(
                                   ((F.substring(F.col("PROVIDER"),3,4).cast('int') >= 3025) & (F.substring(F.col("PROVIDER"),3,4).cast('int') <= 3099)) |
                                    (F.substring(F.col("PROVIDER"),3,1)=="T"), 1)
                                .otherwise(0))
    return baseDF 

def add_rehabilitation(baseDF):
    baseDF = add_rehabilitationFromCCN(baseDF)
    baseDF = baseDF.withColumn("rehabilitation", F.when( (F.col("rehabilitationFromCCN")==1) | (F.col("rehabilitationFromTaxonomyPrimary")==1), 1)
                                                  .otherwise(0))
    return baseDF

def add_hospitalFromClaim(baseDF):
    baseDF = baseDF.withColumn( "hospitalFromClaim", F.when( F.col("FAC_TYPE") == 1, 1).otherwise(0))
    return baseDF

#two ways of adding some useful hospital information (rural/urban, number of beds etc): from community benefits insight (CBI), from hospital cost report
#right now I prefer cost report data because they seem to be about 99.5% complete, vs 80% complete for cbi
#I have checked the address I get from both with the address that NPI providers file has and all seemed correct
#but the number of beds in cbi and cost report are different quite often, and sometimes off by 50, 60%...
#I have not figured out a way to validate those, for now I trust the CMS cost report data

def add_cbi_info(baseDF,cbiDF):

    #correspondence with RESDAC on using Provider numbers, and why I am not using ORGNPINM to do the join
    #My question: is the NPI to Medicare Provider Number correspondence 1-to-1? If yes, what is the best way to convert a NPI 
    #number to a Medicare Provider Number and vice versa? If not, what do you recommend in this case?
    #NPIs and CCN may not be 1:1 depending on what you are looking for.
    #NPIs can be organizational and individual. CCNs are typically only organizational and only seen in the institutional claims paid under Part A. 
    #They will not correspond to individual physicians/providers. https://www.cms.gov/Regulations-and-Guidance/Guidance/Transmittals/downloads/R29SOMA.pdf
    #Also, a single address/facility may have more than one CCN. CCN’s are 6 digits. The first 2 digits identify the State in which the provider is located. 
    #The last 4 digits identify the type of facility. The CCN continues to serve a critical role in verifying that a provider has been Medicare 
    #certified and for what type of services.
    #Unfortunately, CMS did not create a crosswalk of NPI to CCN. Researchers have to do it themselves.
    #The NPPES is the publicly available file of NPIs. Providers were able to list their CCN on the NPI application form but it is subject to 
    #whether the provider filed out that part of the application so the NPPES is not a perfect resource.
    #There is also the Provider of Service file which has a ‘Provider ID’ which is the CCN. The file does not include the NPI but has facility 
    #name and address so researchers can try to link between facility name and address in the POS and the NPPES file.

    baseDF = baseDF.join(cbiDF.select(
                                   F.col("hospital_bed_count"), F.col("urban_location_f"), F.col("medicare_provider_number")),
                                   #F.col("street_address"), F.col("name")),
                         on=[ F.col("medicare_provider_number")==F.col("PROVIDER") ],
                         how="left_outer")

    baseDF = baseDF.drop(F.col("medicare_provider_number"))

    return baseDF

def add_transferToIn(baseDF):
    '''visits that resulted in a discharge to short term hospital (code 2) or other IPT care (code 5)

    Added to both ip and op claims by cms.utilities.add_preliminary_info, since STUS_CD is in both
    schemas. Trust it far less on op than on ip though: on ip claims the discharge status drives
    transfer payment policy and is coded carefully, whereas op claims are frequently left at code 1
    (discharged home) even when the visit did end in a transfer, so filtering op visits on this flag
    drops real transfers. transfers.get_transfers does not use it -- it establishes a transfer from
    the temporal join of the two stays instead, which is the more reliable route for op.'''
    baseDF = baseDF.withColumn( "transferToIn", F.when( F.col("STUS_CD").isin([2,5]), 1).otherwise(0))
    return baseDF

def add_transferFromDifferentFacility(baseDF):
    '''Visits/admissions where the source of the referral was a different facility/hospital.
    Flags rows that have a SRC_ADMS of 4 (transfer from a different hospital).'''
    baseDF = baseDF.withColumn( "transferFromDifferentFacility", F.when( F.col("SRC_ADMS")==4, 1 ).otherwise(0))
    return baseDF

def add_death_date_info(baseDF, mbsfDF): #assumes that mbsf.add_death_date_info has been run on mbsfDF
    '''Adds the beneficiary's mbsf death date: DEATH_DT_YEAR, DEATH_DT_DAY and DEATH_DT, NULL without a valid death date.'''
    eachDsysrtky = Window.partitionBy(["DSYSRTKY"])
    baseDF = baseDF.join( mbsfDF.filter( F.col("V_DOD_SW")=="V")
                                .withColumn("maxRfrncYr", F.max( F.col("RFRNC_YR") ).over(eachDsysrtky) )
                                .filter( F.col("RFRNC_YR") == F.col("maxRfrncYr") ) #some dsysrky have more than 1 death dates...
                                .select( F.col("DSYSRTKY"),F.col("DEATH_DT_YEAR"),F.col("DEATH_DT_DAY"), F.col("DEATH_DT") )
                                .distinct(), #some beneficiaries death dates appear in two mbsf files, for two years...
                          on="DSYSRTKY",    #this join must be done on dsysrtky only
                          how="left_outer")
    return baseDF

def add_daysDeadAfterThroughDate(baseDF):
    '''Adds daysDeadAfterThroughDate = DEATH_DT_DAY - THRU_DT_DAY (number of days between
    the claim through date and the patient's death). NULL if the patient has no death date.
    Assumes add_through_date_info and add_death_date_info (from cms.utilities and cms.mbsf) have been run.'''
    baseDF = (baseDF.withColumn( "daysDeadAfterThroughDate", F.col("DEATH_DT_DAY")-F.col("THRU_DT_DAY")))
    return baseDF

def add_daysDeadAfterAdmissionDate(baseDF):
    '''Adds daysDeadAfterAdmissionDate = DEATH_DT_DAY - ADMSN_DT_DAY (number of days between
    the claim admission date and the patient's death). NULL if the patient has no death date.
    Assumes add_admission_date_info and add_death_date_info (from cms.base and cms.mbsf) have been run.'''
    baseDF = (baseDF.withColumn( "daysDeadAfterAdmissionDate", F.col("DEATH_DT_DAY")-F.col("ADMSN_DT_DAY")))
    return baseDF

def add_XDaysAfterYDateDead(baseDF, lastObservableDay, X=365, Y="Admission"):
    '''Adds the mortality flag XDaysAfterYDateDead: 1 if the patient died within X days of the Y date
    (inclusive), 0 if the patient was known to be alive X days after it, and NULL if the claim was not
    observed long enough to tell.
    Y is "Admission" or "Through", and selects both the daysDeadAfterYDate column this reads and the
    Y_DT_DAY column that dates the start of follow-up.

    lastObservableDay is the absolute day number (same frame as THRU_DT_DAY, see
    cms.utilities.add_through_date_info) of the last day covered by the mbsf files that were loaded,
    ie December 31 of the final year of the pull, see cms.utilities.get_lastObservableDay.
    Deaths after that day are not in the data, so claims whose X-day window reaches past it are
    administratively right-censored and get NULL rather than being counted as survivors.
    A known death date after the X-day window still yields 0 even when the claim is censored, because
    surviving X days is then observed rather than assumed.

    Assumes add_daysDeadAfterYDate has been run.'''
    daysDead = F.col(f"daysDeadAfter{Y}Date")
    startDay = F.col("ADMSN_DT_DAY") if Y=="Admission" else F.col("THRU_DT_DAY")
    flag = ( F.when( daysDead <= X, 1)                                 #died within the window
              .when( daysDead > X, 0)                                  #known to have outlived the window
              .when( startDay + X <= F.lit(lastObservableDay), 0)      #no death recorded, window fully observed
              .otherwise( F.lit(None).cast('int') ))                   #no death recorded, window truncated
    return baseDF.withColumn( f"{X}DaysAfter{Y}DateDead", flag)

def add_90DaysAfterThroughDateDead(baseDF, lastObservableDay):
    '''90-day mortality flag from the claim through date. See add_XDaysAfterYDateDead.'''
    return add_XDaysAfterYDateDead(baseDF, lastObservableDay, X=90, Y="Through")

def add_30DaysAfterAdmissionDateDead(baseDF, lastObservableDay):
    '''30-day mortality flag from the admission date. See add_XDaysAfterYDateDead.'''
    return add_XDaysAfterYDateDead(baseDF, lastObservableDay, X=30, Y="Admission")

def add_90DaysAfterAdmissionDateDead(baseDF, lastObservableDay):
    '''90-day mortality flag from the admission date. See add_XDaysAfterYDateDead.'''
    return add_XDaysAfterYDateDead(baseDF, lastObservableDay, X=90, Y="Admission")

def add_365DaysAfterThroughDateDead(baseDF, lastObservableDay):
    '''365-day mortality flag from the claim through date. See add_XDaysAfterYDateDead.'''
    return add_XDaysAfterYDateDead(baseDF, lastObservableDay, X=365, Y="Through")

def add_365DaysAfterAdmissionDateDead(baseDF, lastObservableDay):
    '''365-day mortality flag from the admission date. See add_XDaysAfterYDateDead.'''
    return add_XDaysAfterYDateDead(baseDF, lastObservableDay, X=365, Y="Admission")

def add_los(baseDF): #length of stay = los
    #https://resdac.org/cms-data/variables/day-count-length-stay
    baseDF = baseDF.withColumn("los", F.col("THRU_DT_DAY")-F.col("ADMSN_DT_DAY")+1)
    #replace 0 with 1 in length of stay, that is how RESDAC calculates LOS
    #not needed any more, since I added the +1 above according to the definition on the resdac link
    #baseDF = baseDF.replace(0,1,subset="los") 
    return baseDF

def add_losDays(baseDF):
    '''Adds an array of all days of the claim's duration.
    Some claims have both an admission date and a claim through date, and those 2 dates might be different, so I need a sequence.
    Some claims though have only a claim through date, and in that case the array contains only 1 day, the claim through date.
    I checked that all claims have a claim through date which makes sense since that is crucial for billing.'''
    baseDF = baseDF.withColumn("losDays", 
                               F.when( (F.col("ADMSN_DT_DAY").isNotNull() & F.col("THRU_DT_DAY").isNotNull()),  F.sequence( F.col("ADMSN_DT_DAY"),F.col("THRU_DT_DAY") ))
                                .when( (F.col("ADMSN_DT_DAY").isNull() & F.col("THRU_DT_DAY").isNotNull()), F.array(F.col("THRU_DT_DAY")))
                                .otherwise(F.lit(None)))
    return baseDF

def add_losDaysOverXUntilY(baseDF,X="CLAIMNO",Y="THRU_DT_DAY"):
    
    #add a sequence of days that represents length of stay
    #baseDF = add_losDays(baseDF)
    
    #everything here will be done using this X as a partition
    eachX = Window.partitionBy(X)

    XString = "".join(X)

    #find the set of all length of stay days for each X
    baseDF = baseDF.withColumn(f"losDaysOver{XString}",
                               F.array_distinct(
                                    F.flatten(
                                        F.collect_set(F.col("losDays")).over(eachX))))
    
    #now filter that set for all days prior to Y
    baseDF = baseDF.withColumn(f"losDaysOver{XString}Until{Y}",
                              F.expr(f"filter(losDaysOver{XString}, x -> x < {Y})"))

    #replace null values with empty arrays [] so that any concatenation later will happen correctly
    baseDF = baseDF.withColumn(f"losDaysOver{XString}Until{Y}",
                              F.coalesce( F.col(f"losDaysOver{XString}Until{Y}"), F.array() ))
    
    return baseDF

def add_losOverXUntilY(baseDF,X="CLAIMNO",Y="THRU_DT_DAY"):
    #find the sequence of los days over X until Y
    baseDF = add_losDaysOverXUntilY(baseDF,X=X,Y=Y)
    XString = "".join(X)
    #length of stay is then the number of those days
    baseDF = baseDF.withColumn(f"losOver{XString}Until{Y}",
                              F.size(F.col(f"losDaysOver{XString}Until{Y}")))
    return baseDF

def add_providerMaPenetration(baseDF, maPenetrationDF):
    #from one test with stroke inpatient claims, this was about 90% complete
    baseDF = baseDF.join(maPenetrationDF
                          .select(F.col("FIPS").alias("providerFIPS"),
                                  F.col("Penetration").alias("providerMaPenetration"),
                                  F.col("Year").alias("THRU_DT_YEAR")),
                         on=["providerFIPS","THRU_DT_YEAR"],
                         how="left_outer")
    return baseDF

def add_provider_rucc_info(baseDF, ersRuccDF):
    baseDF = baseDF.join(ersRuccDF.select(F.col("FIPS").alias("providerFIPS"),F.col("RUCC_2013").alias("providerRucc"), 
                                          F.col("ruccGroup").alias("providerRuccGroup")),
                         on=["providerFIPS"],
                         how="left_outer")
    return baseDF
     
def add_nihss(baseDF):
    #https://www.ahajournals.org/doi/10.1161/CIRCOUTCOMES.122.009215
    #https://www.cms.gov/files/document/2021-coding-guidelines-updated-12162020.pdf  page 80
    baseDF = (baseDF.withColumn("nihssList", F.expr(f'filter(dgnsCodeAll, x -> x rlike "R297[0-9][0-9]?")'))
                   .withColumn("nihss", F.when( F.size(F.col("nihssList")) == 1, F.substring(F.col("nihssList")[0],5,2))
                                         .otherwise(F.lit(None)))
                   .withColumn("nihss", F.col("nihss").cast('int'))
                   .withColumn("nihss", F.when( F.col("nihss")>42, F.lit(None) ).otherwise(F.col("nihss")))
                   .drop("nihssList"))
    return baseDF

def add_nihssGroup(baseDF):
    baseDF = baseDF.withColumn("nihssGroup",
                               F.when( ((F.col("nihss")>=0)&(F.col("nihss")<10)), F.lit(0) )
                                .when( ((F.col("nihss")>=10)&(F.col("nihss")<20)), F.lit(1) )
                                .when( ((F.col("nihss")>=20)&(F.col("nihss")<30)), F.lit(2) )
                                .when( ((F.col("nihss")>=30)&(F.col("nihss")<40)), F.lit(3) )
                                .when( ((F.col("nihss")>=40)&(F.col("nihss")<43)), F.lit(4) )
                                .otherwise(F.lit(None)))
    return baseDF

def add_nihss_info(baseDF):
    baseDF = add_nihss(baseDF)
    baseDF = add_nihssGroup(baseDF)
    return baseDF

def add_claim_stroke_info(baseDF, inpatient=True):
    baseDF = add_claim_stroke_treatment_info(baseDF, inpatient=inpatient)
    baseDF = add_nihss_info(baseDF)
    return baseDF

def add_claim_stroke_treatment_info(baseDF, inpatient=True):
    baseDF = add_tpa(baseDF, inpatient=inpatient)
    if (inpatient):
        baseDF = add_evt(baseDF)
    return baseDF

def add_processed_name(baseDF,colToProcess="providerName"):

    processedCol = colToProcess + "Processed"

    baseDF = (baseDF.withColumn(processedCol, 
                                F.regexp_replace( 
                                    F.trim( F.lower(F.col(colToProcess)) ), r"\'s|\&|\.|\,| llc| inc| ltd| lp| lc|\(|\)| program", "") ) #replace with nothing
                    .withColumn(processedCol, 
                                F.regexp_replace( 
                                    F.col(processedCol) , "-| at | of | for | and ", " ") )  #replace with space
                    .withColumn(processedCol, 
                                 F.regexp_replace( 
                                     F.col(processedCol) , " {2,}", " ") )) #replace more than 2 spaces with one space 

    return baseDF

def add_cothMember(baseDF, teachingHospitalsDF):

    baseDF = baseDF.join(teachingHospitalsDF
                            .select(
                                F.col("cothMember"),
                                F.col("Medicare ID")),
                         on = [F.col("Medicare ID")==F.col("PROVIDER")],
                         how = "left_outer")

    baseDF = baseDF.drop("Medicare ID")

    return baseDF

def add_rbr(baseDF, teachingHospitalsDF): # resident to bed ratio

    #I tried using the CMS IME/GME public use file to find the RBR but that ended up being much more incomplete
    #than the AAMC data so I am now using AAMC data

    baseDF = baseDF.join(teachingHospitalsDF
                            .select(
                                F.col("FY20 IRB").cast('double').alias("rbr"),
                                F.col("Medicare ID")),
                         on = [F.col("Medicare ID")==F.col("PROVIDER")],
                         how = "left_outer")

    baseDF = baseDF.drop("Medicare ID")

    return baseDF

def add_acgmeXInZip(baseDF,acgmeXDF, X="Sites"):

    eachZip = Window.partitionBy(f"{X.lower()[:-1]}Zip") #Sites->site, Programs->program

    acgmeXDF = acgmeXDF.withColumn(f"acgme{X}InZip",
                                           F.collect_set( F.col(f"{X.lower()[:-1]}NameProcessed")).over(eachZip))

    baseDF = baseDF.join(acgmeXDF
                             .select(
                                 F.col(f"acgme{X}InZip"), F.col(f"{X.lower()[:-1]}Zip"))
                             .distinct(),
                         on=[ F.col("providerZip")==F.col(f"{X.lower()[:-1]}Zip") ],
                         how="left_outer")

    return baseDF

#did not have time to validate extensively this function
def add_acgmeX(baseDF,acgmeXDF, X="Site"):

    baseDF = add_processed_name(baseDF,colToProcess="providerName")
    baseDF = add_processed_name(baseDF,colToProcess="providerOtherName")

    baseDF = add_acgmeXInZip(baseDF,acgmeXDF,X=f"{X}s") #Site->Sites, Program->Programs....

    baseDF = (baseDF.withColumn("nameDistance", 
                                F.expr(f"transform( acgme{X}sInZip, x -> levenshtein(x,providerNameProcessed))"))
                    .withColumn("otherNameDistance", 
                                F.expr(f"transform( acgme{X}sInZip, x -> levenshtein(x,providerOtherNameProcessed))"))
                    .withColumn("minNameDistance", 
                                F.array_min(F.col("nameDistance")))
                    .withColumn("minOtherNameDistance", 
                                F.array_min(F.col("otherNameDistance")))
                    .withColumn("minDistance", 
                                F.least( F.col("minNameDistance"), F.col("minOtherNameDistance")) )
                    .withColumn("providerNameIsContained",
                                F.expr(f"filter( acgme{X}sInZip, x -> x rlike providerNameProcessed )"))
                    .withColumn("providerOtherNameIsContained",
                                F.expr(f"filter( acgme{X}sInZip, x -> x rlike providerOtherNameProcessed )")))

    baseDF = baseDF.withColumn(f"acgme{X}",
                               F.when( (F.col("minDistance") < 4) | #could use either an absolute or relative cutoff
                                       (F.size(F.col("providerNameIsContained"))>0) |
                                       (F.size(F.col("providerOtherNameIsContained"))>0), 1)
                                .otherwise(0))

    baseDF = baseDF.drop("nameDistance","otherNameDistance","minNameDistance","minOtherNameDistance","minDistance","providerNameIsContained","providerOtherNameIsContained", f"acgme{X}sInZip")

    return baseDF

def add_aamc_teaching_info(baseDF,aamcHospitalsDF):
    '''Adds information from AAMC on teaching hospitals. Need to get permission prior to using for each project.
    Q: On line 109 of the file, St Joseph's Hospital and Medical Center is marked as non-teaching even though the FY20 IRB ratio is 
       more than 0.25 (0.3538). Is this due to the fact that this organization was not a COTH member then? In your previous email you had 
       mentioned that major/minor teaching hospitals are commonly defined based on the IRB...
    A:  The source for this data is CMS and sometimes the CMS reported information does not match.  I would go with the IRB ratio.'''
    baseDF = (baseDF.join(aamcHospitalsDF.select(F.col("Medicare ID"),F.col("aamcTeachingStatus"), F.col("aamcMajorTeachingStatus")),
                         on=[F.col("Medicare ID")==F.col("PROVIDER")],
                         how="left_outer")
                    .drop("Medicare ID"))
    return baseDF

#did not have time to validate extensively this function
def add_teachingHospital(baseDF, aamcHospitalsDF, acgmeProgramsDF):

    #definition of a teaching hospital:  https://hcup-us.ahrq.gov/db/vars/hosp_bedsize/nisnote.jsp

    baseDF = add_rbr(baseDF,aamcHospitalsDF)
    baseDF = add_cothMember(baseDF, aamcHospitalsDF)
    baseDF = add_acgmeX(baseDF, acgmeProgramsDF, X="Program")

    baseDF = baseDF.withColumn("teachingHospital",
                                F.when( 
                                    (F.col("cothMember") == 1) |
                                    (F.col("rbr") >= 0.25) |
                                    (F.col("acgmeProgram") == 1), 1)
                                 .otherwise(0))

    return baseDF
  
def add_strokeCenterCamargo(baseDF,strokeCentersCamargoDF):
    baseDF = (baseDF.join(strokeCentersCamargoDF.select(F.col("CCN"),F.col("strokeCenterCamargo")),
                         on=[F.col("CCN")==F.col("PROVIDER")],
                         how="left_outer")
                    .fillna(0,subset="strokeCenterCamargo")
                    .drop("CCN"))
    return baseDF    

def add_numberOfClaims(baseDF):
    eachDsysrtky = Window.partitionBy("DSYSRTKY")
    baseDF = baseDF.withColumn("numberOfClaims", F.size(F.collect_set(F.col("CLAIMNO")).over(eachDsysrtky)))
    return baseDF

def filter_beneficiaries(baseDF, mbsfDF):
    baseDF = baseDF.join(mbsfDF.select(F.col("DSYSRTKY"), F.col("RFRNC_YR").alias("THRU_DT_YEAR")), 
                         on=["DSYSRTKY","THRU_DT_YEAR"],
                         how="left_semi")
    return baseDF

def add_cAppalachiaResident(baseDF):  
    #cAppalachia: central Appalachia, Kentucky, North Carolina, Ohio, Tennessee, Virginia, West Virginia)
    cAppalachiaCond = 'F.col("STATE_CD").isin(["18","34","36","44","49","51"])'
    baseDF = baseDF.withColumn("cAppalachiaResident", 
                               F.when( eval(cAppalachiaCond), 1)
                                .otherwise(0))
    return baseDF
   
def add_denied(baseDF):
    #this applies to the carrier base file, unsure if/how it can extend to other base files
    #the code appears as either "0" or "00", I think it is a 2 character code
    #https://www.cms.gov/priorities/innovation/files/x/bundled-payments-for-care-improvement-carrier-file.pdf
    deniedCond = '(F.col("PMTDNLCD").isin(["0","00"]))' 
    baseDF = baseDF.withColumn("denied",
                               F.when( eval(deniedCond),1)
                                .otherwise(0))
    return baseDF

def add_aha_info(baseDF, ahaDF): #american hospital association info
    #dictionary can be found at https://www.ahadata.com/aha-data-resources
    #annual survey file layouts includes field explanations and information about data sources
    #(source column in ahaDF, output alias) pairs -- the telestroke (STRC*) and teleICU (ahaTeleicu*)
    #columns exist in the AHA source only for years after 2016 (see prep_ahaDF), so when ahaDF includes
    #2015/2016 rows they are absent; any source column not present is filled with null below rather than
    #failing the select with a column-not-found error, an int null, the type those columns have from 2017 on,
    #since an untyped null cannot be written to parquet
    ahaCols = [("MCRNUM","PROVIDER"),
               ("year","THRU_DT_YEAR"),
               ("LAT","ahaProviderLat"),
               ("LONG","ahaProviderLong"),
               ("ahaCah","ahaCah"),                               #critical access hospital
               ("STRCHOS","ahaTelestrokeHos"),                    #telestroke care hospital
               ("STRCSYS","ahaTelestrokeSys"),                    #telestroke care health system
               ("STRCVEN","ahaTelestrokeVen"),                    #telestroke care joint venture
               ("ahaTeleicuHos","ahaTeleicuHos"),                 #teleICU care hospital
               ("ahaTeleicuSys","ahaTeleicuSys"),                 #teleICU care health system
               ("ahaTeleicuVen","ahaTeleicuVen"),                 #teleICU care joint venture
               ("ahaTotalMinusNursingBeds","ahaTotalMinusNursingBeds"), #total facility beds - nursing home beds
               ("ahaTotalHospitalBeds","ahaTotalHospitalBeds"),   #total hospital beds
               ("ahaSize","ahaSize"),
               ("ahaOwner","ahaOwner"),
               ("ahaCbsaType","ahaCbsaType"),
               ("ahaCOTH","ahaCOTH"),                             #member of the AAMC council of teaching hospitals
               ("ahaNisTeachingHospital","ahaNisTeachingHospital"),
               ("ahaResidentToBedRatio","ahaResidentToBedRatio"),
               ("ahaBedsIcu","ahaBedsIcu"),
               ("ahaBedsIcuPrior","ahaBedsIcuPrior"),             #ICU beds in the survey of the year before
               ("ahaIcuHos","ahaIcuHos"),
               ("ahaSystemMember","ahaSystemMember"),
               ("SYSID","ahaSystemMemberId")]                     #member health system ID
    #the prior year's ICU beds come from the survey itself, so they do not depend on which claims or years baseDF holds;
    #get_data also loads the survey of the year before yearInitial, when there, so the first year has them too;
    #ahaDF is unique on (MCRNUM, year), see tests/data/test_external.py
    ahaDF = ahaDF.join(ahaDF.select("MCRNUM", (F.col("year")+1).alias("year"), F.col("ahaBedsIcu").alias("ahaBedsIcuPrior")),
                       on=["MCRNUM","year"], how="left_outer")
    selectCols =[(F.col(src) if src in ahaDF.columns else F.lit(None).cast("int")).alias(alias) for (src,alias) in ahaCols]
    baseDF = baseDF.join(ahaDF.select(selectCols),
                         on=["PROVIDER","THRU_DT_YEAR"],
                         how="left_outer")
    return baseDF

def add_provider_stroke_certification_info(baseDF, ccnDF):
    '''Adds the provider's joint commission stroke certification from the per CCN table of utilities.get_ccn_jc_info
    (see scripts/04_match_jc_pos.py): providerStrokeCertification (the best program among the sites assigned to the
    CCN, eg Advanced Comprehensive Stroke Center, null for a provider with none), providerStrokeCertificationConfidence
    (4 to 1, see jcCertificationConfidence), providerStrokeCertificationSites (how many sites share the CCN) and
    providerStrokeCertificationCcnSource (current, or former for a CCN a certified site billed under before its current
    one, see utilities.get_former_ccn_sites).'''
    #the certification list is current (2025) with no history, so the same value applies to every claim year; a former
    #CCN has claims only up to its termination, so joining on PROVIDER alone gives the old CCN's claims the certification
    baseDF = baseDF.join(ccnDF.select(F.col("posCcn").alias("PROVIDER"),
                                      F.col("jcBestProgram").alias("providerStrokeCertification"),
                                      F.col("jcCertificationConfidence").alias("providerStrokeCertificationConfidence"),
                                      F.col("jcSites").alias("providerStrokeCertificationSites"),
                                      F.col("jcCcnSource").alias("providerStrokeCertificationCcnSource")),
                         on=["PROVIDER"],
                         how="left_outer")
    return baseDF

def add_hcris_info(baseDF, hcrisDF): #medicare cost report (HCRIS 2552-10) provider characteristics
    '''Adds what a hospital reported on its Medicare cost report: the Worksheet S-3 Part I bed counts
    providerHcrisBedsIcu (intensive care), providerHcrisBedsCriticalCare (intensive plus coronary, burn, surgical and
    other special care) and providerHcrisBedsTotal (all hospital beds), the bed days available
    providerHcrisBedDaysIcu, providerHcrisBedDaysCriticalCare and providerHcrisBedDaysTotal that go with
    them, providerHcrisResidents (the number of interns
    and residents the facility employed, stated as an FTE count), providerHcrisResidentToBedRatio (the
    intern and resident to bed ratio CMS computes on Worksheet E Part A for the indirect medical education
    payment, null for a facility with residents that is not paid under IPPS and so does not file it; the
    year specific counterpart of rbr from add_rbr and of ahaResidentToBedRatio), and providerHcrisIsRural from the
    urban/rural classification on Worksheet S-2 Part I. See utilities.get_hcrisDF, which builds
    hcrisDF, for where on the form each one comes from. That function has already reduced the cost
    reports to one row per provider-year, so this join cannot multiply the claims.

    providerHcrisBedsTotalGroup is the only column not taken from the form: it is providerHcrisBedsTotal cut into the
    three sizes analyses tend to want, 0 for under 100 beds, 1 for 100-399 and 2 for 400 and over, the
    same cut ahaSize uses so the two are directly comparable.

    These columns replaced providerNumberOfBeds, providerNumberOfBedsGroup, providerNumberOfResidents
    and providerRuralVersusUrbanIsRural, which came from CMS's derived public use file for 2018 alone
    and applied that one year to claims of every year. The numbers are the same where the two overlap,
    so the rename is the only thing to carry over to analysis code.

    The join is on CCN and year, so a null here means the hospital filed no cost report covering that
    year, whereas a 0 means it filed one and reported no unit of that kind. That distinction matters:
    roughly half of the hospitals in any year are critical access, psychiatric, rehabilitation or long
    term care facilities that genuinely have no intensive care beds, so do NOT fill the nulls with 0.

    providerHcrisBedsIcu is the closest analogue to ahaBedsIcu from add_aha_info and the two are worth comparing
    before either is used, since they come from different surveys with different response universes.

    A bed days column is the beds of the count beside it multiplied by the days the hospital had them, so
    it says how much capacity stood available across the whole reporting period where the count says what
    stood available on the last day of it. Divided by the days in that period it is the average bed count
    over the year, which is what a hospital resizing partway through the year makes different from the
    filed count, and divided into patient days it is an occupancy. The length of the period is NOT carried
    onto the claims: it is hcrisReportDays on hcrisDF, and it is a full year for all but the few percent of
    reports covering a change of ownership or of fiscal year, so treat a bed days column here as a year of
    capacity and go back to hcrisDF when the exact denominator matters.

    The bed counts a handful of providers file are not bed counts at all, so get_hcrisDF replaces one that
    its own Bed Days Available cell contradicts by more than 5 times. What that check does NOT touch, and
    what a comparison against the AHA bed counts still turns up, is a hospital whose cost report is
    internally consistent and several times larger than its AHA record anyway: the cost report counts the
    beds available for use at the end of the reporting period per 42 CFR 412.105(b), which keeps an
    unstaffed bed unless its unit went unoccupied for 3 months or it could not be opened within 24 hours
    for 30 consecutive days, so it follows the size of the facility and is often left unchanged for years,
    while AHA's ahaTotalHospitalBeds counts the beds set up and staffed. A hospital that shrank keeps
    filing the old count (490117 filed 56 beds in a year it had 2143 patient days, an average daily census
    of 6, and AHA said 4), so the two disagreeing by a factor of ten is a real difference between the
    sources rather than a bad cell.'''
    baseDF = baseDF.join(hcrisDF.select(F.col("PRVDR_NUM").alias("PROVIDER"),
                                        F.col("hcrisYear").alias("THRU_DT_YEAR"),
                                        F.col("providerHcrisBedsIcu"),
                                        F.col("providerHcrisBedsCriticalCare"),
                                        F.col("providerHcrisBedsTotal"),
                                        F.col("providerHcrisBedDaysIcu"),
                                        F.col("providerHcrisBedDaysCriticalCare"),
                                        F.col("providerHcrisBedDaysTotal"),
                                        F.col("providerHcrisResidents"),
                                        F.col("providerHcrisResidentToBedRatio"),
                                        F.col("providerHcrisIsRural")),
                         on=["PROVIDER","THRU_DT_YEAR"],
                         how="left_outer")
    baseDF = baseDF.withColumn("providerHcrisBedsTotalGroup", F.when( F.col("providerHcrisBedsTotal")<100, F.lit(0) )
                                                       .when( F.col("providerHcrisBedsTotal")<400, F.lit(1) )
                                                       .when( F.col("providerHcrisBedsTotal")>=400, F.lit(2) ))
    return baseDF

#inputs: baseDF is probably an inpatient or outpatient claims DF, XDF is probably hosp, hha, snf, or ip claims, X specifies claim type
#        lastObservableDay is the last day covered by the loaded data, see cms.utilities.get_lastObservableDay
#outputs: baseDF with four additional columns, losAtX90, losDaysAtX90, losAtX365, losDaysAtX365
#note: due to the complex joins etc I prefer to add the four columns at the same time here
def add_los_at_X_info(baseDF, XDF, lastObservableDay, X="hosp"):
    '''Adds losAt{X}90 and losAt{X}365, the days of the 90 and 365 day windows from the base claim's admission day
    (ADMSN_DT_DAY to ADMSN_DT_DAY + 89, or + 364) that fall in an XDF claim, each day once and the claim's admission
    and through days included, and losDaysAt{X}90 and losDaysAt{X}365, those days. Every XDF claim that overlaps the
    window counts, from whenever it began: the base claim itself when XDF holds it, and a stay under way at the
    admission. A claim with no admission date counts its through day. XDF needs DSYSRTKY, ADMSN_DT_DAY and
    THRU_DT_DAY. Assumes XDF has no claim dated after the death date, see
    cms.utilities.get_cms_data(cleanThroughDates=True).'''
    #such a claim would count facility days after death, pushing homeDays negative
    baseDF = add_XDaysFromYDAY(baseDF, YDAY="ADMSN_DT_DAY", X=90)
    baseDF = add_XDaysFromYDAY(baseDF, YDAY="ADMSN_DT_DAY", X=365)
    #home-time counts "from the first day forward of index hospital admission" (Fonarow 2016, methods): a stay counted
    #only from the base's through date on left the index stay out as home days, and dropped a stay begun before it
    #(the monthly hospice claims carry the election as their admission) with all its days after
    (start, windowEnd) = (F.col("baseADMSN_DT_DAY"), F.col("365DaysFromADMSN_DT_DAY"))
    XDF = (XDF.select(F.col("DSYSRTKY"), F.coalesce(F.col("ADMSN_DT_DAY"), F.col("THRU_DT_DAY")).alias("stayStart"),
                      F.col("THRU_DT_DAY").alias("stayEnd"))
              .join(baseDF.select(F.col("DSYSRTKY"),
                                  F.col("CLAIMNO").alias("baseCLAIMNO"),
                                  F.col("THRU_DT_DAY").alias("baseTHRU_DT_DAY"),
                                  F.col("ADMSN_DT_DAY").alias("baseADMSN_DT_DAY"),
                                  F.col("90DaysFromADMSN_DT_DAY"),
                                  F.col("365DaysFromADMSN_DT_DAY")),
                    on="DSYSRTKY",
                    how="inner")  #inner join ensures that each X claim is matched will all relevant base claims
              #a claim through before its admission adds no day; one overlapping the window counts its days inside it,
              #so a hospice election years back builds no years-long array
              .filter((F.col("stayStart") <= F.col("stayEnd")) & (F.col("stayEnd") >= start) &
                      (F.col("stayStart") < windowEnd))
              .withColumn("losDays", F.sequence(F.greatest(F.col("stayStart"), start),
                                                F.least(F.col("stayEnd"), windowEnd - 1))))

    #a base claim is its beneficiary, CLAIMNO and through day: a CLAIMNO is unique only within a year's file
    claimKeys = ["DSYSRTKY", "baseCLAIMNO", "baseTHRU_DT_DAY"]
    XString = "".join(claimKeys)

    XDF = (add_losOverXUntilY(XDF, X=claimKeys, Y="90DaysFromADMSN_DT_DAY")
           .withColumnRenamed(f"losOver{XString}Until90DaysFromADMSN_DT_DAY", f"losAt{X}90")
           .withColumnRenamed(f"losDaysOver{XString}Until90DaysFromADMSN_DT_DAY", f"losDaysAt{X}90"))

    XDF = (add_losOverXUntilY(XDF, X=claimKeys, Y="365DaysFromADMSN_DT_DAY")
            .withColumnRenamed(f"losOver{XString}Until365DaysFromADMSN_DT_DAY", f"losAt{X}365")
            .withColumnRenamed(f"losDaysOver{XString}Until365DaysFromADMSN_DT_DAY", f"losDaysAt{X}365"))

    #bring results back to base 
    #a CLAIMNO is unique only within a year's file, a beneficiary can have it on a claim of each year, so the through
    #day keeps each result on the claim it was computed for
    baseDF = baseDF.join(XDF.select(F.col("baseCLAIMNO").alias("CLAIMNO"), F.col("DSYSRTKY"),
                                    F.col("baseTHRU_DT_DAY").alias("THRU_DT_DAY"),
                                    F.col(f"losAt{X}90"), F.col(f"losDaysAt{X}90"),
                                    F.col(f"losAt{X}365"), F.col(f"losDaysAt{X}365"))
                            .distinct(),
                         on=["CLAIMNO","DSYSRTKY","THRU_DT_DAY"],
                         how="left_outer")

    # A beneficiary with no matching X claim gets 0 -- but only when the window is fully observed. When the
    # window reaches past the end of the loaded data the left-join null is ambiguous: it could mean "no
    # facility stay" or "the stay is in a year we did not load", and even a matched, non-null count is then
    # only a lower bound. So fill 0 (or keep the observed count) only for an observed window, else keep NULL.
    # A window is observed if it ends on or before lastObservableDay, or if the patient has a recorded death
    # within it -- a recorded death is on or before lastObservableDay and no facility stay runs past the death
    # date (cleanThroughDates), so no later days can be missing. Mirrors get_homeDays exactly, so the
    # losAt{X} columns and the homeDays derived from them agree on which rows are censored.
    for horizon in (90, 365):
        windowEnd = F.col(f"{horizon}DaysFromADMSN_DT_DAY")
        observed = (windowEnd <= F.lit(lastObservableDay)) | (F.col("DEATH_DT_DAY") <= windowEnd)
        baseDF = (baseDF.withColumn(f"losAt{X}{horizon}",
                                    F.when(observed, F.coalesce(F.col(f"losAt{X}{horizon}"), F.lit(0.0))))
                        #replace nulls due to left_outer join with empty arrays [] so concatenation works; an
                        #unobserved window still gets [] here -- the scalar losAt{X}{horizon} carries the censoring
                        .withColumn(f"losDaysAt{X}{horizon}",
                                    F.coalesce(F.col(f"losDaysAt{X}{horizon}"), F.array())))

    return baseDF

def add_los_total_info(baseDF, X="all"):

    #losDays90Columns = [c for c in baseDF.columns if re.match('^losDaysAt[a-zA-Z]+90$', c)]
    #losDays365Columns = [c for c in baseDF.columns if re.match('^losDaysAt[a-zA-Z]+365$', c)]

    #baseDF = (baseDF.withColumn("losDaysTotal90", F.array_distinct( F.concat( baseDF.colRegex("`^losDaysAt[a-zA-Z]+90$`"))))
    #                .withColumn("losDaysTotal365", F.array_distinct( F.concat( baseDF.colRegex("`^losDaysAt[a-zA-Z]+365$`"))))
    #baseDF = (baseDF.withColumn("losDaysTotal90", F.array_distinct( F.concat( *losDays90Columns  )))
    #                .withColumn("losDaysTotal365", F.array_distinct( F.concat( *losDays365Columns )))
    baseDF = (baseDF.withColumn(f"losDaysAt{X}Total90", F.array_distinct( f"losDaysAt{X}90" ))
                    .withColumn(f"losDaysAt{X}Total365", F.array_distinct( f"losDaysAt{X}365" ))
                    .withColumn(f"losAt{X}Total90", F.when( F.col(f"losDaysAt{X}Total90").isNull(), 0)
                                                    .otherwise( F.size(F.col(f"losDaysAt{X}Total90"))))
                    .withColumn(f"losAt{X}Total365", F.when( F.col(f"losDaysAt{X}Total365").isNull(), 0)
                                                     .otherwise( F.size(F.col(f"losDaysAt{X}Total365"))))
                    .drop(f"losDaysAt{X}Total90", f"losDaysAt{X}Total365", f"losDaysAt{X}90", f"losDaysAt{X}365"))
    return baseDF 

def get_homeDays(X, losColumn, lastObservableDay):
    '''Returns the homeDays column expression for the X-day window from the admission day: the days of the window
    the patient spent neither dead nor in one of the facilities counted by losColumn (add_los_at_X_info), the index
    stay included, so a survivor has X - losColumn and one who died in the window DEATH_DT_DAY - ADMSN_DT_DAY + 1 -
    losColumn.
    A patient who died in the index visit has 0 home days, and one who died inside the window has home days
    only up to the death date -- both are known regardless of how much data follows the admission.

    For the remaining claims, those whose window reaches past the end of the loaded data
    (ADMSN_DT_DAY + X > lastObservableDay) are administratively right-censored and get NULL: neither the
    XDaysAfterAdmissionDateDead flag nor losColumn can see the whole window, so counting the unobserved days
    as days at home would overstate the outcome. See cms.utilities.get_lastObservableDay.'''
    diedInWindow = F.col(f"{X}DaysAfterAdmissionDateDead")==1
    return ( F.when( F.col("STUS_CD")==20, F.lit(0))
              .when( diedInWindow, F.col("DEATH_DT_DAY") - F.col("ADMSN_DT_DAY") + 1 - F.col(losColumn))
              .when( F.col("ADMSN_DT_DAY") + X > F.lit(lastObservableDay), F.lit(None).cast('int'))
              .otherwise( X - F.col(losColumn) ))

def get_hhaPeriods(cmsDFS, maxGap=14):
    '''Returns the home health periods of care, one row per period: DSYSRTKY, ADMSN_DT_DAY (its first visit),
    THRU_DT_DAY (its last day of care) and hhaVisitDays (its visit days, sorted). A period is a beneficiary's visit days
    at most maxGap days apart, across claims and agencies, with no ip, snf or hospice admission between them; the care of
    a still a patient claim (STUS_CD 30) reaches its through date, unless an admission falls from its last visit to
    through. add_days_at_home_info builds them from its claims dict, in place of the hha claims.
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
    visits = (cmsDFS["hhaRevenue"].filter(get_hhaVisitCondition())
                                  .select(*claimKeys, get_dayNumber("REV_DT").alias("day"))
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

def add_days_at_home_info(baseDF, cmsDFS, lastObservableDay):
    '''Adds homeDays90 and homeDays365, the days of the 90 and 365 day windows from the admission day the patient was
    alive and out of an inpatient (the index stay included), snf or hospice stay, and homeDaysIndependent90 and
    homeDaysIndependent365, out of a home health period too, each with its Group column and the losAt columns they
    come from (see add_los_at_X_info and get_homeDays). cmsDFS is the dict of cms.utilities.get_cms_data or of
    cms.utilities.get_lookups: its ipBase (holding the base's own claims, so the index stay counts), snfBase and
    hospBase are read, and its hhaBase and hhaRevenue make the home health periods (get_hhaPeriods).
    lastObservableDay makes the homeDays columns (and therefore their Group columns) NULL for admissions
    whose window extends past the end of the loaded data. See get_homeDays.
    Assumes the facility claims are cleaned, see add_los_at_X_info.'''
    #here I am using the definition of Fonarow2016, with the difference that I am including hospice: home-time is "the
    #total number of days alive and out of acute care hospitals, inpatient rehabilitation, or skilled nursing facilities
    #from the first day forward of index hospital admission" (methods). Every setting is stays from a first to a last
    #day: an ip, snf or hospice claim from admission to through, home health a period of its visits, the hha claims
    #having no admission date
    stays = lambda df: df.select(F.col("DSYSRTKY"), F.col("ADMSN_DT_DAY"), F.col("THRU_DT_DAY"))
    snfDF, hhaDF, hospDF, ipDF = [stays(df) for df in (cmsDFS["snfBase"], get_hhaPeriods(cmsDFS), cmsDFS["hospBase"],
                                                       cmsDFS["ipBase"])]
    allDF = reduce(lambda x,y: x.unionByName(y,allowMissingColumns=False), [snfDF, hospDF, ipDF])
    baseDF = add_los_at_X_info(baseDF, allDF, lastObservableDay, X="allMinusHha")
    #baseDF = add_los_total_info(baseDF, X="allMinusHha")
    baseDF = (baseDF.withColumn("homeDays90", get_homeDays(90, "losAtallMinusHha90", lastObservableDay))
                    .withColumn("homeDays90Group", F.when( F.col("homeDays90")==0, 0) #in analyses a categorical variable might be more useful
                                                    .when( F.col("homeDays90")<=30, 1)
                                                    .when( F.col("homeDays90")<=60, 2)
                                                    .when( F.col("homeDays90")<=90, 3))
                    .withColumn("homeDays365", get_homeDays(365, "losAtallMinusHha365", lastObservableDay))
                    .withColumn("homeDays365Group", F.when( F.col("homeDays365")==0, 0) #in analyses a categorical variable might be more useful
                                                     .when( F.col("homeDays365")<=122, 1)
                                                     .when( F.col("homeDays365")<=244, 2)
                                                     .when( F.col("homeDays365")<=365, 3)))

    #now include HHA and label these as home living independently rates
    allDF = reduce(lambda x,y: x.unionByName(y,allowMissingColumns=False), [snfDF, hospDF, ipDF, hhaDF])
    baseDF = add_los_at_X_info(baseDF, allDF, lastObservableDay, X="all")
    #baseDF = add_los_total_info(baseDF, X="all")
    baseDF = (baseDF.withColumn("homeDaysIndependent90", get_homeDays(90, "losAtall90", lastObservableDay))
                    .withColumn("homeDaysIndependent90Group",
                                F.when( F.col("homeDaysIndependent90")==0, 0) #in analyses a categorical variable might be more useful
                                 .when( F.col("homeDaysIndependent90")<=30, 1)
                                 .when( F.col("homeDaysIndependent90")<=60, 2)
                                 .when( F.col("homeDaysIndependent90")<=90, 3))
                    .withColumn("homeDaysIndependent365", get_homeDays(365, "losAtall365", lastObservableDay))
                    .withColumn("homeDaysIndependent365Group",
                                F.when( F.col("homeDaysIndependent365")==0, 0) #in analyses a categorical variable might be more useful
                                 .when( F.col("homeDaysIndependent365")<=122, 1)
                                 .when( F.col("homeDaysIndependent365")<=244, 2)
                                 .when( F.col("homeDaysIndependent365")<=365, 3)))
    return baseDF

def _anchor(claimType, caller):
    '''Returns the date field a claim is anchored on: ip claims on the admission date, op claims on the through date.'''
    #op claims have no admission date, so they anchor on the through date
    anchors = {"ip": "ADMSN_DT", "op": "THRU_DT"}
    if claimType not in anchors:
        raise ValueError(f"{caller}: claimType must be one of {list(anchors)}, got {claimType!r}")
    return anchors[claimType]

def _anchor_columns(claimType, caller):
    '''Returns the (_DAY, _MONTH) columns a lookback ending on the claim is anchored on, see _anchor.'''
    anchor = _anchor(claimType, caller)
    return f"{anchor}_DAY", f"{anchor}_MONTH"

def add_prior_hospitalization_info(baseDF, ipBaseDF, claimType="ip"):
    '''Calculates the number of short term acute inpatient claims (get_shortTermInpatientOrganizationClaims) in the
    12 and 6 months prior to the anchor date of the baseDF claim (ip: admission date, op: through date), comparing the
    inpatient claim through date to the anchor date.
    If there is not enough FFS coverage for a beneficiary, or ffsFirstMonth is missing, then the value is Null.
    baseDF needs DSYSRTKY, CLAIMNO, ffsFirstMonth and the anchor's _DAY and _MONTH columns, ipBaseDF needs
    DSYSRTKY, THRU_DT_DAY and shortTermInpatientOrganization.

    The 6-month lookback window [1,182] is a strict subset of the 12-month window [1,365], so
    both counts are derived from a single ipBaseDF<->baseDF inner join filtered to the widest
    window, a single groupBy aggregation (count for 12 months, conditional sum for 6 months),
    and a single left_outer join back onto baseDF -- halving the join/shuffle work versus
    computing each lookback independently.'''
    anchorDay, anchorMonth = _anchor_columns(claimType, "add_prior_hospitalization_info")
    #a rerun would duplicate the outputs on the join back
    newColumns = ["hospitalizationsIn12Months", "hospitalizedIn12Months", "hospitalizationsIn6Months", "hospitalizedIn6Months"]
    existing = [c for c in newColumns if c in baseDF.columns]
    if existing:
        raise ValueError(f"add_prior_hospitalization_info: the dataframe already has {', '.join(existing)}, drop them "
                         "to recompute (add_comorbidity_info adds them too).")
    #a stay at a rehabilitation, psychiatric, long term care or children's hospital is not a hospitalization
    ipBaseDF = (get_shortTermInpatientOrganizationClaims(ipBaseDF)
                .select(F.col("DSYSRTKY"), F.col("THRU_DT_DAY").alias("ipTHRU_DT_DAY")))

    #one row per claim, so a claim on several baseDF rows (an admission in two transfers) is not counted twice
    priorHospitalizations = (ipBaseDF.join(baseDF.select("DSYSRTKY",anchorDay,"CLAIMNO").distinct(),
                                           on="DSYSRTKY",
                                           how="inner")
                                     .withColumn("daysSinceDischarge", F.col(anchorDay) - F.col("ipTHRU_DT_DAY"))
                                     .filter((F.col("daysSinceDischarge") >= 1) & (F.col("daysSinceDischarge") <= 365))
                                     .groupBy("DSYSRTKY", anchorDay, "CLAIMNO")
                                     .agg(F.count(F.lit(1)).alias("hospitalizationsIn12Months"),
                                          F.sum((F.col("daysSinceDischarge") <= 182).cast('int')).alias("hospitalizationsIn6Months")))

    baseDF = (baseDF.join(priorHospitalizations,
                          on=["DSYSRTKY", "CLAIMNO", anchorDay],
                          how="left_outer")
                    .fillna(0, subset=["hospitalizationsIn12Months", "hospitalizationsIn6Months"])
                    #keep a count only for a fully covered lookback; a NULL ffsFirstMonth also gives NULL
                    .withColumn("hospitalizationsIn12Months", F.when( F.col(anchorMonth) - F.col("ffsFirstMonth") >= 12,
                                                                      F.col("hospitalizationsIn12Months") ))
                    .withColumn("hospitalizationsIn6Months", F.when( F.col(anchorMonth) - F.col("ffsFirstMonth") >= 6,
                                                                     F.col("hospitalizationsIn6Months") ))
                    .withColumn("hospitalizedIn12Months", (F.col("hospitalizationsIn12Months")>0).cast('int'))
                    .withColumn("hospitalizedIn6Months", (F.col("hospitalizationsIn6Months")>0).cast('int')))
    return baseDF

def add_majorDiagnosticOrTherapeuticOrProcedures(baseDF, procedureClassesDF, sparkInstance):
    '''Adds a column that is 1 if any of the claim procedure codes represent a major diagnostic or
    therapeutic operating room procedure and 0 otherwise.
    These are any and all codes for Procedure classes 3 and 4 in the procedure classes dataset by HCUP.
    Reference: https://hcup-us.ahrq.gov/toolssoftware/procedureicd10/procedure_icd10.jsp? 
    The list of ICD10 codes that represent these procedures is about 60K long so some care has been taken to 
    making this a doable computation. 
    It is not clear to me if the ICD10 codes of those procedures can be represented with a regular expression but 
    I assume that it is not since HCUP has not come up with one...'''
    majorPrcdrCodeList = (procedureClassesDF
                           .filter(F.col("PROCEDURE-CLASS").isin([3,4]))
                           .select("ICD-10-PCS-CODE").rdd.flatMap(lambda x: x).collect())
    mpclBroadcast = sparkInstance.sparkContext.broadcast(set(majorPrcdrCodeList))

    del majorPrcdrCodeList

    @F.udf(returnType=IntegerType())
    def hasMajorCodes(prcdrCodeArray):
        if not prcdrCodeArray:
            return 0
        return int(not set(prcdrCodeArray).isdisjoint(mpclBroadcast.value))

    return baseDF.withColumn("majorDiagnosticOrTherapeuticOrProcedures", hasMajorCodes(F.col("prcdrCodeAll")))

def add_acuteOrganFailure(baseDF):
    '''Adds a column with 1 if any of the acute organ failure flags are 1, 0 if none of the acute organ failures are 1'''
    baseDF = baseDF.withColumn("acuteOrganFailure",
                               F.when( 
                                   F.col("shock")+F.col("acuteRespiratoryFailure")+F.col("acuteNeurologicalFailure")+
                                   F.col("coagulopathy")+F.col("acuteHepaticInjuryFailure")+F.col("acuteRenalInjuryFailure")+F.col("acidosis")>0, F.lit(1))
                                .otherwise(F.lit(0)))
    return baseDF  

def add_acuteOrganFailurePoa(baseDF):
    '''Adds a column with 1 if any of the acute organ failure present on admission flags are 1, 0 if none of the acute organ failures poa are 1'''
    baseDF = baseDF.withColumn("acuteOrganFailurePoa",
                               F.when( 
                                   F.col("shockPoa")+F.col("acuteRespiratoryFailurePoa")+F.col("acuteNeurologicalFailurePoa")+
                                   F.col("coagulopathyPoa")+F.col("acuteHepaticInjuryFailurePoa")+F.col("acuteRenalInjuryFailurePoa")+
                                   F.col("acidosisPoa")>0, F.lit(1))
                                .otherwise(F.lit(0)))
    return baseDF  

def add_acute_organ_failure_info(baseDF):
    '''Adds various columns related to acute organ failures'''
    baseDF = add_shock(baseDF)
    baseDF = add_acuteRespiratoryFailure(baseDF)
    baseDF = add_acuteNeurologicalFailure(baseDF)
    baseDF = add_coagulopathy(baseDF) #acute hematological failure
    baseDF = add_acuteHepaticInjuryFailure(baseDF)
    baseDF = add_acuteRenalInjuryFailure(baseDF)
    baseDF = add_acidosis(baseDF)
    baseDF = add_acuteOrganFailure(baseDF)
    return baseDF

def add_acute_organ_failure_poa_info(baseDF):
    '''Adds various columns related to acute organ failures present on admission'''
    baseDF = add_shockPoa(baseDF)
    baseDF = add_acuteRespiratoryFailurePoa(baseDF)
    baseDF = add_acuteNeurologicalFailurePoa(baseDF)
    baseDF = add_coagulopathyPoa(baseDF) #acute hematological failure
    baseDF = add_acuteHepaticInjuryFailurePoa(baseDF)
    baseDF = add_acuteRenalInjuryFailurePoa(baseDF)
    baseDF = add_acidosisPoa(baseDF)
    baseDF = add_acuteOrganFailurePoa(baseDF)
    return baseDF

def get_clean_through_dates(baseDF):
    '''Returns the claims whose through date is on or before the mbsf death date and, when baseDF has ADMSN_DT_DAY,
    whose admission date is on or before the through date.
    baseDF needs THRU_DT_DAY and DEATH_DT_DAY (add_beneficiary_info or add_death_date_info).'''
    #one of the through, admission or mbsf death dates is wrong and we cannot tell which, so the claim is dropped
    #rather than fixed; admission<=through<=death implies admission<=death, so that needs no check of its own
    isDirty = F.col("THRU_DT_DAY") > F.col("DEATH_DT_DAY")
    if "ADMSN_DT_DAY" in baseDF.columns:
        isDirty = isDirty | (F.col("ADMSN_DT_DAY") > F.col("THRU_DT_DAY"))
    #a NULL date (no death, an op claim without admission) is no evidence of a mistake, so the claim is kept
    return baseDF.filter( ~F.coalesce(isDirty, F.lit(False)) )

def add_diedInVisit(baseDF):
    '''Adds a binary column with flag indicating if patient died in this visit.''' 
    baseDF = baseDF.withColumn("diedInVisit", (F.col("STUS_CD")==20).cast('int'))
    return baseDF

def add_dischargeHomeWithin2Days(baseDF):
    '''Adds a binary column with flag indicating if patient was discharged home within 2 days of admission.
    Uses los<=3 because los = THRU_DT_DAY - ADMSN_DT_DAY + 1, so a discharge 2 days after admission
    corresponds to los==3 (los==1 is same-day, los==2 is next-day, los==3 is two days after).'''
    baseDF = baseDF.withColumn("dischargeHomeWithin2Days", F.when( (F.col("STUS_CD")==1) & (F.col("los")<=3), F.lit(1)).otherwise(F.lit(0)))
    return baseDF

def add_shortTermInpatientOrganization(baseDF):
    '''Classifies claims based on whether the claim organization is a short term inpatient care facility or not, for adults only.'''    
    baseDF = baseDF.withColumn("shortTermInpatientOrganization", 
                               F.when( ((F.col("gachAll")==1) | (F.col("rachAll")==1) | (F.col("cahAll")==1)) &
                                       (F.col("rehabilitation")==0) & (F.col("pediatricHospital")==0) & 
                                       (F.col("psychiatricHospital")==0) & (F.col("ltcHospital")==0), F.lit(1)).otherwise(F.lit(0)))
    return baseDF

def get_shortTermInpatientOrganizationClaims(baseDF):
    '''Keeps only the claims of short term inpatient care facilities for adults, and drops the facility type
    columns that identified them (the excluded facility types are constant 0 after the filter).
    shortTermInpatientOrganization stays, constant 1, so this also runs on claims it already filtered.

    Requires add_shortTermInpatientOrganization to have been called first, cms.utilities.add_preliminary_info
    does this for ip and op claims (an op claim can also be at a short term inpatient organization, eg an ED
    visit at a GACH). The gach/rach/cah flags are kept, they distinguish facility types among the short
    term inpatient organizations that survive the filter.

    The facility type columns are dropped here rather than in add_shortTermInpatientOrganization, which is
    what consumes them, because add_preliminary_info adds that flag to every ip claim: dropping there would take
    rehabilitation and ltcHospital off cmsDFS["ipBase"], and stays.get_otherStays reads both of them from
    it to split ip stays into ipRehab/ipLtc/ipOther. Here the drops are scoped to the filtered dataframe.'''
    if "shortTermInpatientOrganization" not in baseDF.columns:
        raise ValueError("get_shortTermInpatientOrganizationClaims: needs shortTermInpatientOrganization, see "
                         "add_shortTermInpatientOrganization")
    #the flag is kept so add_prior_hospitalization_info and stays.add_comorbidity_info can run this on their ip claims
    #whether or not the caller already did
    baseDF = (baseDF.filter(F.col("shortTermInpatientOrganization")==1)
                    .drop("rehabilitation", "rehabilitationFromTaxonomyAll", "rehabilitationFromTaxonomyPrimary",
                          "rehabilitationFromCCN", "pediatricHospital", "psychiatricHospital", "ltcHospital"))
    return baseDF










