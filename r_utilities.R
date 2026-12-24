# r_utilities.R -- reusable R helpers for the transfer-dyad analysis.
# Source this file (source("r_utilities.R")); it defines functions only and has no side effects.

# Transfer-dyad data dictionary.
# Convention: from<Name> = sending hospital / origin claim; to<Name> = receiving hospital / destination claim
# (same beneficiary on both sides). *_DAY / *_MONTH are cumulative counters across study years; *_YEAR is calendar year.
# <Name><Suffix> (transfers.add_dyad_annual_info) = <Name> computed on another transfer set, eg <Name>AllTransfers on
# all IP->IP transfers rather than this cohort.
# <Name>Prior = <Name> in the year before (most via utilities.add_column_prior); each row says when it is 0 or NULL.
# Right-censoring: follow-up outcomes (mortality flags, losAt*, homeDays*) are NULL -- not 0 -- when their
# window extends past the last day of the loaded data (cms.utilities.get_lastObservableDay).
get_data_dictionary <- function() {
  tibble::tribble(
    ~column, ~description,

    # ---- dyad identity & keys ----
    "dyad",            "Transfer-pair key: array [fromORGNPINM, toORGNPINM, fromTHRU_DT_YEAR] (direction-aware)",
    "ORGNPINM",        "Hospital organization NPI",
    "DSYSRTKY",        "Beneficiary ID (same person on both sides)",
    "CLAIMNO",         "Claim number (unique with DSYSRTKY + THRU_DT)",
    "PROVIDER",        "Provider CCN",

    # ---- dates / stay length ----
    "THRU_DT",         "Raw claim through-date (YYYYMMDD)",
    "THRU_DT_YEAR",    "Through-date calendar year (from-side is the dyad's reference year)",
    "THRU_DT_MONTH",   "Through-date as cumulative month number across study years",
    "THRU_DT_DAY",     "Through-date as cumulative day number across study years",
    "ADMSN_DT",        "Raw admission date",
    "ADMSN_DT_YEAR",   "Admission calendar year",
    "ADMSN_DT_MONTH",  "Admission as cumulative month number",
    "ADMSN_DT_DAY",    "Admission as cumulative day number",
    "DSCHRGDT",        "Raw discharge date",
    "DSCHRGDT_YEAR",   "Discharge calendar year",
    "DSCHRGDT_DAY",    "Discharge as cumulative day number",
    "DOB_DT",          "Date of birth",
    "los",             "Length of stay in days (through-day - admission-day + 1)",

    # ---- claim attributes ----
    "CLM_TYPE",        "CMS claim type code",
    "FAC_TYPE",        "Facility type code (1=hospital)",
    "TYPESRVC",        "Type-of-service code",
    "PPS_IND",         "Prospective Payment System indicator",
    "TYPE_ADM",        "Admission type code",
    "SRC_ADMS",        "Source of admission (4=transfer from another hospital)",
    "STUS_CD",         "Discharge/patient status (1=routine home, 2=to short-term hosp, 20=died; etc.)",
    "PTNTSTUS",        "Patient discharge status code (string)",
    "DRGWTAMT",        "DRG weight amount",
    "DRG_CD",          "Diagnosis Related Group code",
    "OUTLR_CD",        "Outlier code",
    "GNRL_CNTL_TYPE_CD","General control/ownership type code",
    "CWF_BENE_MDCR_STUS_CD","Beneficiary Medicare status code",
    "providerIn50StatesOrDc","Provider state (PRSTATE, an SSA code) is one of the 50 states or DC: below 54 and not 40 (Puerto Rico) or 48 (Virgin Islands) (0/1)",
    "denied",          "Carrier claim: payment denied, PMTDNLCD 0 (0/1)",
    "allowed",         "Carrier line: accepted by CMS, line processing indicator PRCNGIND A (allowed), R (reprocessed) or S (secondary payer) (0/1)",
    "level1HCPCS_CD",  "Carrier line: HCPCS_CD as an integer when it is a 5-digit Level I (CPT) code; NULL for Level II and other codes",

    # ---- diagnoses / present-on-admission ----
    "ADMTG_DGNS_CD",   "Admitting diagnosis (ICD-10)",
    "PRNCPAL_DGNS_CD", "Principal diagnosis (ICD-10)",
    "septicShock",     "Septic shock (ICD-10 R65.21) among the claim's 25 diagnosis codes (0/1)",
    "shockPoa",        "Shock present-on-admission (0/1)",
    "acuteRespiratoryFailurePoa","Acute respiratory failure POA (0/1)",
    "acuteNeurologicalFailurePoa","Acute neurological failure POA (0/1)",
    "coagulopathyPoa", "Coagulopathy POA (0/1)",
    "acuteHepaticInjuryFailurePoa","Acute hepatic injury/failure POA (0/1)",
    "acuteRenalInjuryFailurePoa","Acute renal injury/failure POA (0/1)",
    "acidosisPoa",     "Acidosis POA (0/1)",
    "acuteOrganFailurePoa","Any acute organ-failure POA flag (0/1)",

    # ---- patient demographics ----
    "GNDR_CD",         "Sex code (1=male, 2=female)",
    "RACE_CD",         "CMS race code (0=unknown,1=white,2=black,3=other,4=Asian,5=Hispanic,6=N.Am.native)",

    # ---- geography (beneficiary & raw claim) ----
    "CNTY_CD",         "County code (raw claim)",
    "STATE_CD",        "State code (raw claim)",
    "PRSTATE",         "Provider state",
    "fipsCounty",      "Beneficiary FIPS county code",
    "ssaCounty",       "Beneficiary SSA county code (STATE_CD+CNTY_CD)",
    "fipsState",       "Beneficiary FIPS state (first 2 of fipsCounty)",
    "rucc",            "Beneficiary-county RUCC 2013 (1-9)",
    "region",          "Beneficiary US region (1=NE,2=MW,3=S,4=W)",

    # ---- provider identity / taxonomy / AHA ----
    "providerFIPS",    "Provider FIPS county (from POS file)",
    "providerName",    "Facility name",
    "providerOtherName","Alternate facility name",
    "providerAddress", "Facility practice location address from the NPI file (street,city,state,zip5); NULL when the NPI file has none",
    "providerZip",     "Facility ZIP",
    "providerLat",     "Latitude of providerAddress (NPI practice location) from the Google Geocoding API",
    "providerLng",     "Longitude of providerAddress (NPI practice location) from the Google Geocoding API",
    "providerGeocodeLocationType","Precision of the geocoded providerAddress point: ROOFTOP, RANGE_INTERPOLATED, GEOMETRIC_CENTER or APPROXIMATE",
    "providerGeocodeFormattedAddress","Address the Google Geocoding API resolved providerAddress to",
    "providerGeocodePartialMatch","1 if the API could not match the whole providerAddress and returned a similar one, else 0",
    "providerGeocodeStatus","Google Geocoding API status for providerAddress: OK or ZERO_RESULTS",
    "providerCensusBlockGroup","2020 census block group (12-digit GEOID) of providerLat/providerLng from the Census Geocoder; the ADI key",
    "providerCensusTract","2020 census tract (11-digit GEOID) of providerLat/providerLng from the Census Geocoder",
    "providerHsa",     "Dartmouth Atlas hospital service area number of facility ZIP (2019 crosswalk after 2019)",
    "providerHrr",     "Dartmouth Atlas hospital referral region number of facility ZIP (2019 crosswalk after 2019)",
    "providerHrrCity", "City naming the facility hospital referral region",
    "providerHrrState","State of the city naming the facility hospital referral region",
    "providerState",   "Facility state",
    "providerStateFIPS","Facility state FIPS",
    "providerCountyName","Provider county name",
    "providerRegion",  "Provider US census region",
    "providerPrimaryTaxonomy","Provider primary NUCC taxonomy code",
    "gachPrimary",     "General acute-care hospital by primary taxonomy (0/1)",
    "gachAll",         "General acute-care hospital by any taxonomy (0/1)",
    "rachPrimary",     "Rural acute-care hospital by primary taxonomy (0/1)",
    "rachAll",         "Rural acute-care hospital by any taxonomy (0/1)",
    "cahPrimary",      "Critical-access hospital by primary taxonomy (0/1)",
    "cahAll",          "Critical-access hospital by any taxonomy (0/1)",
    "posHospital",     "1 if the POS row is a hospital (PRVDR_CTGRY_CD 01), 0 for other provider categories",
    "posCah",          "Critical-access flag from POS file (0/1)",
    "posShortTerm",    "Short-term hospital flag from POS file (PRVDR_CTGRY_SBTYP_CD 01) (0/1)",
    "posIsRural",      "Rural flag from POS file (0=urban,1=rural)",
    "posActive",       "1 if the provider is active in the POS file (PGM_TRMNTN_CD 00), 0 if terminated",
    "posHospitalType", "Hospital kind from the CCN range: acute, cah, ltch, rehabilitation, childrens, psychiatric, transplant, emergency, federal, other (NA if not a hospital)",
    "posZip",          "5-digit ZIP of the provider address in the POS file",
    "posAddress",      "One-line provider address from the POS file (STREET, CITY, ST ZIP; upper case, trimmed), the geocoding key",
    "posLat",          "Latitude of posAddress from the Google Geocoding API (hospitals only, else NA)",
    "posLng",          "Longitude of posAddress from the Google Geocoding API (hospitals only, else NA)",
    "posGeocodeLocationType","Precision of the geocoded point: ROOFTOP, RANGE_INTERPOLATED, GEOMETRIC_CENTER or APPROXIMATE",
    "posGeocodeFormattedAddress","Address the Google Geocoding API resolved posAddress to",
    "posGeocodePartialMatch","1 if the API could not match the whole posAddress and returned a similar one, else 0",
    "posGeocodeStatus","Google Geocoding API status for posAddress: OK or ZERO_RESULTS",

    # ---- Joint Commission accredited organizations export (one row per site and program) ----
    "jcHcoId",         "Joint Commission health care organization ID",
    "jcOrganizationName","Organization name in the Joint Commission export",
    "jcOrganizationDbaName","Organization doing-business-as name",
    "jcSiteName",      "Site name (falls back to the site DBA name, then the organization name)",
    "jcSiteDbaName",   "Site doing-business-as name",
    "jcStreetAddress", "Site street address as exported",
    "jcCity",          "Site city as exported",
    "jcState",         "Site state as USPS 2-letter abbreviation (the export spells it out; mapped via usStateAbbreviations)",
    "jcPostalCode",    "Site postal code as exported",
    "jcZip",           "5-digit ZIP of the site",
    "jcProgram",       "Joint Commission accreditation program (eg Advanced Comprehensive Stroke Center); the parquet keeps one row per site (HCO ID, site name, jcSearchName), its top-ranked program",
    "jcProgramRank",   "Stroke certification rank of jcProgram: 1 Comprehensive, 2 Thrombectomy-Capable, 3 Primary, 4 Acute Stroke Ready, 5 Stroke Rehabilitation (dropped from the parquet), NA other program",
    "jcEffectiveDate", "Accreditation effective date as exported",
    "jcStatus",        "Accreditation status as exported",
    "jcAddress",       "One-line site address (STREET, CITY, ST ZIP; upper case, trimmed), the geocoding key",
    "jcSearchName",    "Site public name: site DBA name when it names the site (not generic words, a program name or a description such as a division of ...), else site name",
    "jcPlaceQuery",    "jcSearchName plus the state, the Google Places text search key",
    "jcLat",           "Latitude of jcAddress from the Google Geocoding API",
    "jcLng",           "Longitude of jcAddress from the Google Geocoding API",
    "jcGeocodeLocationType","Precision of the geocoded point: ROOFTOP, RANGE_INTERPOLATED, GEOMETRIC_CENTER or APPROXIMATE",
    "jcGeocodeFormattedAddress","Address the Google Geocoding API resolved jcAddress to",
    "jcGeocodePartialMatch","1 if the API could not match the whole jcAddress and returned a similar one, else 0",
    "jcGeocodeStatus", "Google Geocoding API status for jcAddress: OK or ZERO_RESULTS",
    "jcPlaceLat",      "Latitude of the place Google found for jcPlaceQuery (Places text search)",
    "jcPlaceLng",      "Longitude of that place",
    "jcPlaceName",     "Name of that place as Google returns it",
    "jcPlaceAddress",  "Address of that place as Google returns it",
    "jcPlaceTypes",    "Google place types of that place, comma separated (a hospital carries 'hospital')",
    "jcPlaceStatus",   "Places search status: OK or ZERO_RESULTS",
    "jcPlaceIsHospital","1 if the place types include hospital, 0 if not, NA if no place was found",
    "jcPlaceDistanceKm","Geodesic distance between the place and the organization's address point (km)",
    "jcSiteLat",       "Latitude used for the site: the place when found and a hospital, else the organization's address",
    "jcSiteLng",       "Longitude used for the site",
    "jcSiteLocationSource","Where jcSiteLat/jcSiteLng came from: place or address",
    "posNearestCcn",   "CCN of the nearest acute/CAH POS hospital in the site's state from the site point (closed hospitals included)",
    "posNearestFacName","Name of that hospital (for eyeballing only)",
    "posNearestDistanceKm","Geodesic distance from the site point to that hospital (km)",
    "posNearestActive","posActive of that hospital (1 active, 0 terminated)",
    "posNearestGeocodeLocationType","Geocode precision of that hospital's coordinate (ROOFTOP, RANGE_INTERPOLATED, GEOMETRIC_CENTER, APPROXIMATE)",
    "posNearestSecondCcn","CCN of the second nearest hospital from the site point",
    "posNearestSecondFacName","Name of that second hospital (for eyeballing only)",
    "posNearestSecondDistanceKm","Geodesic distance from the site point to the second nearest hospital (km)",
    "posNearestSecondActive","posActive of the second nearest hospital (1 active, 0 terminated)",
    "posParentNearestCcn","Same as posNearestCcn but from the organization's address point (the parent)",
    "posParentNearestFacName","Name of that hospital (for eyeballing only)",
    "posParentNearestDistanceKm","Geodesic distance from the organization's address point to that hospital (km)",
    "posParentNearestActive","posActive of that hospital (1 active, 0 terminated)",
    "posParentNearestGeocodeLocationType","Geocode precision of that hospital's coordinate",
    "posParentNearestSecondCcn","CCN of the second nearest hospital from the organization's address point",
    "posParentNearestSecondFacName","Name of that second hospital (for eyeballing only)",
    "posParentNearestSecondDistanceKm","Geodesic distance from the organization's address point to the second nearest hospital (km)",
    "posParentNearestSecondActive","posActive of the second nearest hospital (1 active, 0 terminated)",
    "posCcn",          "CCN assigned to the site: nearest acute/CAH hospital within 0.5 km of the site point, else within 0.5 km of the organization's address (campus billing under its parent), else NA",
    "posCcnFacName",   "Name of the assigned hospital (for eyeballing only)",
    "posCcnDistanceKm","Geodesic distance from the point used (site or parent) to the assigned hospital (km)",
    "posCcnActive",    "posActive of the assigned hospital (1 active, 0 terminated)",
    "posCcnPass",      "Which lookup gave posCcn: site (the site's own point), parent (the organization's address), named (name checked, within 5 km, or 30 km when only one hospital has the name), NA",
    "posMatchMethod",  "How posCcn was assigned: nearestSite (at the point Google gave for the site name), nearestParent (at the organization's address, also when the hospital nearest the site has an unrelated name and the parent is named like the site or CMS cross references a former CCN of the site to it), nearestNamed (within 5 km, or 30 km when the only one, name checked), override, none",
    "posCcnNameScore", "Name score of a nearestNamed assignment (shared distinctive words / distinctive words of the shorter name, 1 required); NA for the other methods",
    "posMatchAmbiguous","1 if another hospital was within 0.1 km of the assigned one (choice rested on the tie break), 0 otherwise, NA if unmatched",
    "jcSites",         "Number of Joint Commission sites assigned to the CCN (campuses under one provider agreement)",
    "jcBestProgramRank","Best (lowest) jcProgramRank among the sites assigned to the CCN",
    "jcBestProgram",   "jcProgram of that best-ranked site",
    "jcBestProgramSite","Site name that holds the best certification",
    "jcBestProgramMatchMethod","posMatchMethod of that site: nearestSite (strong), nearestParent (a campus credited to the parent CCN, or the nearest hospital had an unrelated name), nearestNamed (name based), former (a CCN the site billed under before its current one)",
    "jcMatchMethods",  "Every posMatchMethod among the sites assigned to the CCN (list)",
    "jcCertificationConfidence","Confidence the certification is the CCN's: 4 nearestSite and only site, 3 nearestSite with other sites on the CCN, 2 nearestParent/override/former, 1 nearestNamed",
    "jcCcnSource",     "current (the CCN the site bills under today) or former (a CCN the site billed under before its current one, terminated since 2016)",
    "jcSiteNames",     "Site names assigned to the CCN (list)",
    "jcMaxCcnDistanceKm","Largest site-to-hospital distance among the sites assigned to the CCN (km)",
    "ccnCah",          "CAH flag derived from CCN range",
    "hospitalFromClaim","1 if claim facility type = hospital, else 0",
    "providerRucc",    "Provider Rural-Urban Continuum Code (1-9)",
    "providerRuccGroup","RUCC grouped (0=1-3 metro,1=4-6 nonmetro adj,2=7-9 nonmetro non-adj)",
    "providerMaPenetration","County Medicare Advantage penetration (%)",
    "providerHcrisIsRural","Rural flag from the cost report, at the start of the reporting period (0=urban,1=rural)",
    "providerHcrisBedsTotal","Total hospital beds from the cost report: available (not staffed) at the end of the period per 42 CFR 412.105(b), adults and peds plus all special care, newborn bassinets excluded",
    "providerHcrisBedsTotalGroup","Bed-size group (0=<100,1=100-399,2=>=400)",
    "providerHcrisBedsIcu","Intensive care beds from the cost report (available, not staffed)",
    "providerHcrisBedsCriticalCare","Intensive plus coronary, burn, surgical and other special care beds (available, not staffed)",
    "providerHcrisBedDaysTotal","Bed days available over the reporting period for providerHcrisBedsTotal (beds times days; a year of capacity)",
    "providerHcrisBedDaysIcu","Bed days available over the reporting period for providerHcrisBedsIcu",
    "providerHcrisBedDaysCriticalCare","Bed days available over the reporting period for providerHcrisBedsCriticalCare",
    "providerHcrisResidents","Number of interns and residents (FTE) from the cost report, whole facility including subproviders",
    "providerStrokeCertification","Joint Commission stroke certification of the provider CCN (best program among its sites, a site's former CCNs included; today's status for every claim year; NA if none)",
    "providerStrokeCertificationConfidence","How sure the certification is the CCN's: 4 site found by name and only site, 3 other sites share the CCN, 2 placed at the organization's address or a former CCN of the site, 1 name based",
    "providerStrokeCertificationCcnSource","current, or former when the provider CCN is one a certified site billed under before its current one (drop for a sensitivity analysis)",
    "providerStrokeCertificationSites","Number of Joint Commission sites assigned to the provider CCN",
    "providerHcrisResidentToBedRatio","Intern and resident to bed ratio (IRB) CMS computes for the IME payment (Worksheet E Part A line 19); 0 if no residents, NULL if residents but no IME calculation filed (non-IPPS)",
    "ahaProviderLat",  "AHA latitude",
    "ahaProviderLong", "AHA longitude",
    "ahaCah",          "AHA critical-access flag (0/1)",
    "ahaTelestrokeHos","AHA telestroke at hospital level (0/1; NULL pre-2017)",
    "ahaTelestrokeSys","AHA telestroke at system level (0/1; NULL pre-2017)",
    "ahaTelestrokeVen","AHA telestroke via joint venture (0/1; NULL pre-2017)",
    "ahaTeleicuHos",   "AHA teleICU at hospital level (0/1; NULL pre-2017)",
    "ahaTeleicuSys",   "AHA teleICU at system level (0/1; NULL pre-2017)",
    "ahaTeleicuVen",   "AHA teleICU via joint venture (0/1; NULL pre-2017)",
    "ahaTotalMinusNursingBeds","AHA total facility beds set up and staffed minus nursing-home beds (raw field BDH; heavy missingness)",
    "ahaTotalHospitalBeds","AHA total hospital beds set up and staffed (raw field HOSPBD)",
    "ahaSize",         "AHA bed-size category (0=<100,1=100-399,2=>=400, NULL=missing)",
    "ahaOwner",        "Ownership (0=govt non-fed,1=nonprofit,2=for-profit,3=govt federal)",
    "ahaCbsaType",     "CBSA type (0=metro,1=micro,2=rural)",
    "ahaCOTH",         "Member of the AAMC Council of Teaching Hospitals (0/1, raw field MAPP8)",
    "ahaNisTeachingHospital","NIS teaching hospital (1 if COTH/ACGME/resident-to-bed>=0.25)",
    "ahaResidentToBedRatio","FTE residents-to-beds ratio",
    "ahaBedsIcu",      "Staffed medical/surgical ICU beds (AHA)",
    "ahaBedsIcuPrior", "ICU beds (AHA) in the survey of the year before the claim's through year (NULL when the hospital is not in that survey, or that survey is not available)",
    "ahaIcuHos",       "AHA medical/surgical ICU at hospital level (0/1, raw field MSICHOS)",
    "ahaSystemMember", "AHA health-system member (1 if MHSMEMB=1, else 0)",
    "ahaSystemMemberId","AHA system identifier (last 4 digits of SYSID)",
    "providerSysId",   "Provider system ID (SYSID)",
    "providerIsVI",    "Vertically integrated / in a health system (0/1, from CHSP)",
    "providerHrrVIProportion","Proportion of the hospitals of the facility HRR with a stay in the cohort that year that are vertically integrated",
    "providerCmi",     "Case-mix index",

    # ---- MBSF beneficiary / county context ----
    "mbsfFipsCounty",  "Beneficiary residence FIPS county (MBSF)",
    "mbsfAge",         "Beneficiary age (MBSF, year-end/at death)",
    "ffsFirstMonth",   "First month of FFS eligibility (cumulative; NULL if never FFS)",
    "mbsfAnyEsrd",     "Any ESRD indicator (0/1)",
    "medicaidEver",    "Medicaid dual-eligible any month that year (0/1)",
    "mbsfSex",         "MBSF sex (1=male,2=female)",
    "mbsfRace",        "MBSF race (1=white,2=black,3=other)",
    "mbsfRucc",        "Beneficiary-county RUCC 2013 (1-9)",
    "mbsfRegion",      "Beneficiary US region (1=NE,2=MW,3=S,4=W)",
    "mbsfMaPenetration","Beneficiary-county Medicare Advantage penetration in July of that year, a whole percent (the CMS value truncated)",
    "mbsfMeanContinuousFfsAndRfrncYrForCountyYear","County-year mean proportion with continuous FFS + reference-year coverage",
    "mbsfMedianHhIncome","County median household income (nominal)",
    "mbsfMedianHhIncomeAdjusted","County median household income (inflation-adjusted)",
    "mbsfMedianDistanceEd","County median distance (mi) to nearest ED",
    "mbsfMedianDistanceIcu","County median distance (mi) to nearest ICU",
    "mbsfMedianDistanceTrauma","County median distance (mi) to nearest trauma center",
    # the mbsf frame of get_cms_data, one row per beneficiary and year; the claims get some of these with an mbsf prefix
    "anyEsrd",         "ESRD that year: ESRD_IND Y, OREC or CREC 2 or 3, or a monthly MDCR_STUS_CD 11, 21 or 31 (0/1; mbsfAnyEsrd on claims)",
    "fivePercentSample","In CMS's 5% beneficiary sample that year, the beneficiaries of the 5% carrier files: SAMPLE_GROUP 01 or 04 (0/1)",
    "continuousFfs",   "FFS (ffs) in every loaded year, and January Part A and B coverage (BUYIN1) never lost from one year to the next (0/1; the same on all of the beneficiary's rows)",
    "continuousRfrncYr","No gap between the beneficiary's mbsf years (0/1; the same on all of the beneficiary's rows)",
    "continuousFfsAndRfrncYr","ffs that year, continuousFfs and continuousRfrncYr all 1 (0/1)",
    "meanContinuousFfsAndRfrncYrForCountyYear","Mean of continuousFfsAndRfrncYr over the county's (fipsCounty) beneficiaries that year (mbsfMeanContinuousFfsAndRfrncYrForCountyYear on claims)",
    "willDie",         "The beneficiary has a death date in a loaded mbsf year (0/1; the same on all of the beneficiary's rows)",
    "ruccGroup",       "Beneficiary-county RUCC 2013 grouped: 0 for 1-3 (metro), 1 for 4-6, 2 for 7-9",
    "maPenetration",   "County Medicare Advantage penetration in July of that year, a whole percent (the CMS value truncated; mbsfMaPenetration on claims)",
    "totalPopulation", "County total population that year (Census ACS 5-year B01001_001E)",
    "medianHouseholdIncome","County median household income that year (Census ACS 5-year B19013_001E, nominal)",
    "medianHhIncome",  "County median household income that year (AHRQ SDOH ACS_MEDIAN_HH_INC, nominal; 2020 values used for 2021-2022; mbsfMedianHhIncome on claims)",
    "medianHhIncomeAdjusted","medianHhIncome in 2024 dollars by the GDP deflator (mbsfMedianHhIncomeAdjusted on claims)",
    "medianDistanceEd","County median distance (mi) to the nearest ED, from population-weighted tract centroids (AHRQ SDOH POS_MEDIAN_DIST_ED; mbsfMedianDistanceEd on claims)",
    "medianDistanceIcu","County median distance (mi) to the nearest medical-surgical ICU, from population-weighted tract centroids (AHRQ SDOH POS_MEDIAN_DIST_MEDSURG_ICU; mbsfMedianDistanceIcu on claims)",
    "medianDistanceTrauma","County median distance (mi) to the nearest trauma center, from population-weighted tract centroids (AHRQ SDOH POS_MEDIAN_DIST_TRAUMA; mbsfMedianDistanceTrauma on claims)",

    # ---- mortality ----
    "DEATH_DT_YEAR",   "Year of (validated) death; NULL if alive",
    "DEATH_DT_DAY",    "Death as cumulative day number; NULL if alive",
    "DEATH_DT",        "Raw validated death date; NULL if alive/unvalidated",
    "daysDeadAfterThroughDate","Days from through-date to death (neg if before)",
    "90DaysAfterThroughDateDead","Died within 90d of through-date (0/1; NULL if window unobserved)",
    "365DaysAfterThroughDateDead","Died within 365d of through-date (0/1; NULL if window unobserved)",
    "daysDeadAfterAdmissionDate","Days from admission to death",
    "30DaysAfterAdmissionDateDead","Died within 30d of admission (0/1; NULL if window unobserved)",
    "90DaysAfterAdmissionDateDead","Died within 90d of admission (0/1; NULL if window unobserved)",
    "365DaysAfterAdmissionDateDead","Died within 365d of admission (0/1; NULL if window unobserved)",

    # ---- days at home / facility days from the admission day: the stay's, for a transfer its first inpatient admission
    #      (the sending stay of ip->ip, the receiving stay of ED->ip); Fonarow 2016 home-time, hospice included ----
    "90DaysFromADMSN_DT_DAY","End of the 90-day follow-up window (cumulative day number)",
    "365DaysFromADMSN_DT_DAY","End of the 365-day follow-up window (cumulative day number)",
    "losAtallMinusHha90","Days of the 90 from the admission day in an SNF/hospice/inpatient stay, the index stay and stays begun before it included (NULL if window unobserved)",
    "losAtallMinusHha365","Days of the 365 from the admission day in an SNF/hospice/inpatient stay, the index stay and stays begun before it included (NULL if window unobserved)",
    "losDaysAtallMinusHha90","Array of the individual days counted by losAtallMinusHha90, in no particular order",
    "losDaysAtallMinusHha365","Array of the individual days counted by losAtallMinusHha365, in no particular order",
    "losAtall90","Days of the 90 from the admission day in an SNF/hospice/inpatient stay or a home health period, the index stay included (NULL if window unobserved)",
    "losAtall365","Days of the 365 from the admission day in an SNF/hospice/inpatient stay or a home health period, the index stay included (NULL if window unobserved)",
    "losDaysAtall90","Array of the individual days counted by losAtall90, in no particular order",
    "losDaysAtall365","Array of the individual days counted by losAtall365, in no particular order",
    "homeDays90",      "Days alive and out of an inpatient (the index stay too), SNF or hospice stay in the 90 from the admission day, Fonarow 2016 home-time plus hospice (0 if died in visit; up to death date if died in window)",
    "homeDays90Group", "homeDays90 grouped (0=0,1=<=30,2=<=60,3=<=90)",
    "homeDays365",     "Days alive and out of an inpatient (the index stay too), SNF or hospice stay in the 365 from the admission day",
    "homeDays365Group","homeDays365 grouped (0=0,1=<=122,2=<=244,3=<=365)",
    "homeDaysIndependent90","homeDays90 with the days of a home health period also away (living independently)",
    "homeDaysIndependent90Group","homeDaysIndependent90 grouped (0=0,1=<=30,2=<=60,3=<=90)",
    "homeDaysIndependent365","homeDays365 with the days of a home health period also away",
    "homeDaysIndependent365Group","homeDaysIndependent365 grouped (0=0,1=<=122,2=<=244,3=<=365)",
    "hhaVisitDays",    "Home health period (base.get_hhaPeriods, visits at most 14 days apart, split at an ip/snf/hospice admission; ADMSN_DT_DAY its first visit, THRU_DT_DAY its last day of care): its visit days, sorted cumulative day numbers",

    # ---- revenue-center flags ----
    "ed",              "Emergency-dept revenue center present (0/1)",
    "mri",             "MRI revenue center present (0/1)",
    "ct",              "CT revenue center present (0/1)",
    "icu",             "ICU revenue center present (0/1)",

    # ---- stroke (claim flags) ----
    "ishStroke",       "Ischemic stroke: principal diagnosis I63*, or on inpatient claims also DRG 61-63 (0/1)",
    "tpa",             "tPA: procedure 3E03317 on the claim; inpatient claims also count DRG 61-63 and any diagnosis Z92.82 (tPA given at another facility in the 24 h before admission) (0/1)",
    "evt",             "Endovascular thrombectomy: procedure 03CG3ZZ-03CQ3ZZ (percutaneous extirpation from an intracranial, carotid or vertebral artery), or DRG 23-24 with a principal diagnosis I63* and no craniectomy, craniotomy or ventriculostomy procedure (0/1)",
    "nihss",           "NIH Stroke Scale score 0-42 from the diagnosis code R29.7xx; NULL when the claim has none, more than one, or a score above 42",
    "nihssGroup",      "nihss in bands: 0 (0-9), 1 (10-19), 2 (20-29), 3 (30-39), 4 (40-42); NULL when nihss is",

    # ---- procedures / outcomes (receiving claim only) ----
    "ecmo",            "ECMO performed (0/1); intraoperative ECMO (codes from FY2020) counted only with add_ecmo(intraoperative=True)",
    "imv",             "Invasive mechanical ventilation performed (ICD-10-PCS 5A1935Z, 5A1945Z or 5A1955Z) (0/1)",
    "rrt",             "RRT performed (0/1)",
    "endoscopy",       "Endoscopy performed (0/1)",
    "majorDiagnosticOrTherapeuticOrProcedures","Any HCUP class 3/4 major OR procedure (0/1)",
    "diedInVisit",     "Died during the stay (STUS_CD=20) (0/1)",
    "dischargeHomeWithin2Days","Discharged home (STUS_CD=1) within 2 days of admission (LOS<=3) (0/1)",
    "transferToIn",    "Discharged to a short-term hospital or other inpatient care (STUS_CD in 2,5) (0/1)",
    "transferFromDifferentFacility","Admitted as a transfer from another hospital (SRC_ADMS=4) (0/1)",
    "shortTermInpatientOrganization","Claim organization is a short-term adult inpatient facility (GACH/RACH/CAH and not rehab/pediatric/psychiatric/LTC) (0/1)",

    # ---- stay source / destination (from the beneficiary's other stays; independent of STUS_CD, used to validate it) ----
    # Setting values: hosp=hospice, ipRehab=inpatient rehab, snf=SNF, ipLtc=long-term-care hospital,
    # ipOther=other inpatient, home=no qualifying stay. Priority when several match the same day:
    # hosp > ipRehab > snf > ipLtc > ipOther; the boundary day outranks the day beyond it.
    "admissionSource", "Setting the stay was admitted from (see values above; a one-day stay does not count a stay starting that day and running on, that is where the patient went; NULL = admission on firstObservableDay, the day before is outside the loaded data)",
    "admissionSourceLag","Which day matched admissionSource: 0=admission day, 1=day before; NULL when no stay matched",
    "thruDestination", "Setting the stay was discharged to (a one-day stay does not count a stay that ended that day, that is where the patient came from); died = MBSF death date on/before the discharge day and no matching stay; NULL = discharge on lastObservableDay, the day after is outside the loaded data",
    "thruDestinationLag","Which day matched thruDestination: 0=discharge/visit day, 1=day after; NULL when no stay matched (home/died/censored)",
    "firstObservableDay","First day covered by the loaded claims (Jan 1 of the first loaded year, cumulative day number)",
    "lastObservableDay","Last day covered by the loaded claims (Dec 31 of the last loaded year, cumulative day number)",

    # ---- first stay (add_first_stay_info, within the stays it is given) ----
    "onDayOfFirstStay","1 if the stay was admitted on the beneficiary's earliest admission day, else 0 (NULL if ADMSN_DT_DAY is)",
    "onDayOfFirstStaySum","Beneficiary's stays admitted on that earliest admission day (sum of onDayOfFirstStay)",
    "singleDayStay",   "1 if los = 1, else 0 (NULL if los is)",
    "singleDayStaySum","Beneficiary's single-day stays admitted on this stay's admission day (sum of singleDayStay)",
    "firstStay",       "1 if definitely the beneficiary's first stay: alone on the earliest admission day, or the only single-day stay among several that day (so discharged first); 0 otherwise, including when it cannot be told",

    # ---- provider stay counts ----
    "providerAnnualDischarges","Hospital stays discharged that year (THRU_DT_YEAR)",
    "providerAnnualAdmissions","Hospital stays admitted that year (ADMSN_DT_YEAR)",

    # ---- provider discharge mix (thruDestination of the hospital's stays; Mean = share of its discharges that year
    # (THRU_DT_YEAR) with a known thruDestination, deaths and ipOther included, so the seven Means sum to 1; censored
    # discharges (NULL thruDestination) left out; NULL when none is known) ----
    "providerThruDestinationHospVol","Hospital's discharges that year whose thruDestination is hosp (hospice)",
    "providerThruDestinationHospMean","Share of the hospital's discharges that year that went to hospice (thruDestination hosp)",
    "providerThruDestinationIpRehabVol","Hospital's discharges that year whose thruDestination is ipRehab (inpatient rehabilitation facility)",
    "providerThruDestinationIpRehabMean","Share of the hospital's discharges that year that went to an inpatient rehabilitation facility (thruDestination ipRehab)",
    "providerThruDestinationSnfVol","Hospital's discharges that year whose thruDestination is snf",
    "providerThruDestinationSnfMean","Share of the hospital's discharges that year that went to a SNF (thruDestination snf)",
    "providerThruDestinationIpLtcVol","Hospital's discharges that year whose thruDestination is ipLtc (long-term care hospital)",
    "providerThruDestinationIpLtcMean","Share of the hospital's discharges that year that went to a long-term care hospital (thruDestination ipLtc)",
    "providerThruDestinationIpOtherVol","Hospital's discharges that year whose thruDestination is ipOther (other inpatient stay, incl. at the same hospital)",
    "providerThruDestinationIpOtherMean","Share of the hospital's discharges that year that went to another inpatient stay (thruDestination ipOther)",
    "providerThruDestinationHomeVol","Hospital's discharges that year whose thruDestination is home (no qualifying stay; includes home health)",
    "providerThruDestinationHomeMean","Share of the hospital's discharges that year that went home (thruDestination home)",
    "providerThruDestinationDiedVol","Hospital's discharges that year whose thruDestination is died",
    "providerThruDestinationDiedMean","Share of the hospital's discharges that year that died (thruDestination died)",
    "providerLosMeanExclIpOther","Mean los of the hospital's stays discharged that year (THRU_DT_YEAR), direct admissions and transfers in, excluding those discharged to another inpatient stay (thruDestination ipOther, the stand-in for transfers out) and censored discharges (NULL thruDestination); NULL if none",
    "providerLosMeanExclIpOtherAndDied","providerLosMeanExclIpOther over survivors only: also excluding in-hospital deaths (thruDestination died); NULL if none",

    # ---- provider capability / volume (sepsis-shock cohort) ----
    # AnnualCapability = performed it at least once that year (each year independent, does not carry forward);
    # EverCapability = performed it in any year up to and including this one (never resets, no backfill);
    # AnnualVolume = its stays that year with it (each year independent).
    "providerSepticShockAnnualVolume","Hospital septic-shock case volume that year",
    "providerSepticShockAnnualVolumePrior","Hospital prior-year septic-shock volume",
    "providerImvAnnualCapability","Hospital invasive mechanical ventilation capability that year (0/1)",
    "providerImvAnnualCapabilityPrior","Hospital prior-year IMV capability (0/1)",
    "providerImvEverCapability","Hospital IMV capability observed in this or any earlier year (0/1)",
    "providerImvAnnualVolume","Hospital IMV case volume that year",
    "providerImvAnnualVolumePrior","Hospital prior-year IMV volume",
    "providerRrtAnnualCapability","Hospital renal replacement therapy capability that year (0/1)",
    "providerRrtAnnualCapabilityPrior","Hospital prior-year RRT capability (0/1)",
    "providerRrtEverCapability","Hospital RRT capability observed in this or any earlier year (0/1)",
    "providerRrtAnnualVolume","Hospital RRT case volume that year",
    "providerRrtAnnualVolumePrior","Hospital prior-year RRT volume",
    "providerMajorDiagnosticOrTherapeuticOrProceduresAnnualCapability","Hospital major OR-procedure capability that year (0/1)",
    "providerMajorDiagnosticOrTherapeuticOrProceduresAnnualCapabilityPrior","Hospital prior-year major OR-procedure capability (0/1)",
    "providerMajorDiagnosticOrTherapeuticOrProceduresEverCapability","Hospital major OR-procedure capability observed in this or any earlier year (0/1)",
    "providerMajorDiagnosticOrTherapeuticOrProceduresAnnualVolume","Hospital major OR-procedure case volume that year",
    "providerMajorDiagnosticOrTherapeuticOrProceduresAnnualVolumePrior","Hospital prior-year major OR-procedure volume",

    # ---- provider volume (stroke cohort) ----
    "providerIshStrokeAnnualVolume","Hospital ischemic-stroke case volume that year",
    "providerIshStrokeAnnualVolumePrior","Hospital prior-year ischemic-stroke volume",
    "providerIchStrokeAnnualVolume","Hospital intracerebral-hemorrhage stroke case volume that year",
    "providerIchStrokeAnnualVolumePrior","Hospital prior-year intracerebral-hemorrhage stroke volume",
    "providerAnyStrokeAnnualVolume","Hospital any-stroke case volume that year: stays with ishStroke, ichStroke or tiaStroke (whichever the stays have)",
    "providerAnyStrokeAnnualVolumePrior","Hospital prior-year any-stroke volume",
    "providerAnyStrokeAnnualVolumeGroup","Hospital any-stroke volume group that year: 0 = none, 1/2/3 = low/average/high tercile among the cohort's hospitals with >= 1 that year (ties share a group)",
    "providerEvtAnnualVolume","Hospital thrombectomy (evt) case volume that year",
    "providerEvtAnnualVolumeGroup","Hospital thrombectomy (evt) volume group that year: 0 = none, 1/2/3 = low/average/high tercile among the cohort's hospitals with >= 1 that year (ties share a group)",

    # ---- provider treatment and imaging (by hospital and year over the stays given; NULL flags left out) ----
    "providerTpaVol",  "Hospital stays with tPA that year (sum of tpa)",
    "providerTpaMean", "Share of the hospital's stays with tPA that year (mean of tpa)",
    "providerEvtVol",  "Hospital stays with thrombectomy (evt) that year (sum of evt; added for inpatient stays only)",
    "providerEvtMean", "Share of the hospital's stays with thrombectomy (evt) that year (mean of evt; added for inpatient stays only)",
    "providerEdVol",   "Hospital stays with an ED revenue center that year (sum of ed)",
    "providerEdMean",  "Share of the hospital's stays with an ED revenue center that year (mean of ed)",
    "providerCtVol",   "Hospital stays with a CT revenue center that year (sum of ct)",
    "providerCtMean",  "Share of the hospital's stays with a CT revenue center that year (mean of ct)",
    "providerMriVol",  "Hospital stays with an MRI revenue center that year (sum of mri)",
    "providerMriMean", "Share of the hospital's stays with an MRI revenue center that year (mean of mri)",

    # ---- transfer network: node & dyad metrics ----
    # transfer set = one get_transfers call (ED->IP or IP->IP); entries are per transfer set unless they say
    # pooled; fromproviderAnnualDischarges/Admissions and toproviderAnnualAdmissions count the hospital's stays, not transfers
    "transferType",    "Transfer set the row belongs to: 1=ED->IP (ED visit to inpatient admission), 2=IP->IP (inpatient to inpatient)",
    "firstTransfer",   "1 if this is the patient's earliest transfer (min from-through-day) within its transfer set (ED->IP or IP->IP), else 0; when built with a year, the earliest of the transfers with a from-through year after it, 0 for the others",
    "nodeOutVol",      "Sending hospital: transfers sent out that year within its transfer set",
    "nodeInVol",       "Receiving hospital: transfers received that year within its transfer set",
    "nodeOutVolPrior", "Prior-year value of nodeOutVol (0 if it sent none that year; NULL in the hospital's first observed year)",
    "nodeInVolPrior",  "Prior-year value of nodeInVol (0 if it received none that year; NULL in the hospital's first observed year)",
    "nodeFromSetOfToNodes","Sending hospital: array of distinct destination NPIs that year within its transfer set, in no particular order",
    "nodeFromSizeOfToNodes","Sending hospital: count of distinct destinations that year within its transfer set",
    "nodeToSetOfFromNodes","Receiving hospital: array of distinct source NPIs that year within its transfer set, in no particular order",
    "nodeToSizeOfFromNodes","Receiving hospital: count of distinct sources that year within its transfer set",
    "nodeFromEdVol",   "Sending hospital: sum of ED flags over its outgoing transfers within its transfer set",
    "nodeFromEdMean",  "Sending hospital: mean ED flag over its outgoing transfers within its transfer set",
    "nodeFromCtVol",   "Sending hospital: sum of CT flags over its outgoing transfers within its transfer set",
    "nodeFromCtMean",  "Sending hospital: mean CT flag over its outgoing transfers within its transfer set",
    "nodeFromMriVol",  "Sending hospital: sum of MRI flags over its outgoing transfers within its transfer set",
    "nodeFromMriMean", "Sending hospital: mean MRI flag over its outgoing transfers within its transfer set",
    "nodeToEdVol",     "Receiving hospital: sum of ED flags over its incoming transfers within its transfer set",
    "nodeToEdMean",    "Receiving hospital: mean ED flag over its incoming transfers within its transfer set",
    "nodeToCtVol",     "Receiving hospital: sum of CT flags over its incoming transfers within its transfer set",
    "nodeToCtMean",    "Receiving hospital: mean CT flag over its incoming transfers within its transfer set",
    "nodeToMriVol",    "Receiving hospital: sum of MRI flags over its incoming transfers within its transfer set",
    "nodeToMriMean",   "Receiving hospital: mean MRI flag over its incoming transfers within its transfer set",
    "transfertpa",     "Transfer got tPA at either hospital (totpa or fromtpa) (0/1; NULL flags count as not received)",
    "transferct",      "Transfer had CT at either hospital (toct or fromct) (0/1; NULL flags count as none)",
    "transfermri",     "Transfer had MRI at either hospital (tomri or frommri) (0/1; NULL flags count as none)",
    "transferEvtOrTpa","Transfer got EVT at the receiving hospital (toevt) or tPA at either (transfertpa) (0/1; NULL flags count as not received)",
    "transfernihss",   "NIHSS score of the sending stay (fromnihss), else of the receiving one (tonihss); NULL if neither has one",
    "transfernihssGroup","NIHSS group of the sending stay (fromnihssGroup), else of the receiving one (tonihssGroup): 0 = score 0-9, 1 = 10-19, 2 = 20-29, 3 = 30-39, 4 = 40-42; NULL if neither has one",
    "transferTpaOnly", "Transfer got tPA at either hospital (transfertpa) and no EVT at the receiving one (toevt) (0/1; NULL flags count as not received)",
    "transferEvtOnly", "Transfer got EVT at the receiving hospital (toevt) and no tPA at either (transfertpa) (0/1; NULL flags count as not received)",
    "transferEvtAndTpa","Transfer got both tPA (transfertpa) and EVT (toevt) (0/1; NULL flags count as not received)",
    "transferNoEvtNorTpa","Transfer got neither tPA (transfertpa) nor EVT (toevt) (0/1; NULL flags count as not received; = 1 - transferEvtOrTpa)",
    "nodeFromEvtVol",  "Sending hospital: sum of EVT flags (toevt) over its outgoing transfers that year within its transfer set (NULL flags left out)",
    "nodeFromEvtMean", "Sending hospital: mean EVT flag (toevt) over its outgoing transfers that year within its transfer set (NULL flags left out)",
    "nodeFromTpaVol",  "Sending hospital: outgoing transfers that got tPA (transfertpa) that year within its transfer set",
    "nodeFromTpaMean", "Sending hospital: share of its outgoing transfers that got tPA (transfertpa) that year within its transfer set",
    "nodeFromEvtOrTpaVol","Sending hospital: outgoing transfers that got EVT or tPA (transferEvtOrTpa) that year within its transfer set",
    "nodeFromEvtOrTpaMean","Sending hospital: share of its outgoing transfers that got EVT or tPA (transferEvtOrTpa) that year within its transfer set",
    "nodeToEvtVol",    "Receiving hospital: sum of EVT flags (toevt) over its incoming transfers that year within its transfer set (NULL flags left out)",
    "nodeToEvtMean",   "Receiving hospital: mean EVT flag (toevt) over its incoming transfers that year within its transfer set (NULL flags left out)",
    "nodeToTpaVol",    "Receiving hospital: incoming transfers that got tPA (transfertpa) that year within its transfer set",
    "nodeToTpaMean",   "Receiving hospital: share of its incoming transfers that got tPA (transfertpa) that year within its transfer set",
    "nodeToEvtOrTpaVol","Receiving hospital: incoming transfers that got EVT or tPA (transferEvtOrTpa) that year within its transfer set",
    "nodeToEvtOrTpaMean","Receiving hospital: share of its incoming transfers that got EVT or tPA (transferEvtOrTpa) that year within its transfer set",
    "nodeFromTpaOnlyVol","Sending hospital: outgoing transfers that got tPA only (transferTpaOnly) that year within its transfer set",
    "nodeFromTpaOnlyMean","Sending hospital: share of its outgoing transfers that got tPA only (transferTpaOnly) that year within its transfer set",
    "nodeFromEvtOnlyVol","Sending hospital: outgoing transfers that got EVT only (transferEvtOnly) that year within its transfer set",
    "nodeFromEvtOnlyMean","Sending hospital: share of its outgoing transfers that got EVT only (transferEvtOnly) that year within its transfer set",
    "nodeFromEvtAndTpaVol","Sending hospital: outgoing transfers that got both tPA and EVT (transferEvtAndTpa) that year within its transfer set",
    "nodeFromEvtAndTpaMean","Sending hospital: share of its outgoing transfers that got both tPA and EVT (transferEvtAndTpa) that year within its transfer set",
    "nodeFromNoEvtNorTpaVol","Sending hospital: outgoing transfers that got neither tPA nor EVT (transferNoEvtNorTpa) that year within its transfer set",
    "nodeFromNoEvtNorTpaMean","Sending hospital: share of its outgoing transfers that got neither tPA nor EVT (transferNoEvtNorTpa) that year within its transfer set (the four nodeFrom*Mean sum to 1)",
    "nodeToTpaOnlyVol","Receiving hospital: incoming transfers that got tPA only (transferTpaOnly) that year within its transfer set",
    "nodeToTpaOnlyMean","Receiving hospital: share of its incoming transfers that got tPA only (transferTpaOnly) that year within its transfer set",
    "nodeToEvtOnlyVol","Receiving hospital: incoming transfers that got EVT only (transferEvtOnly) that year within its transfer set",
    "nodeToEvtOnlyMean","Receiving hospital: share of its incoming transfers that got EVT only (transferEvtOnly) that year within its transfer set",
    "nodeToEvtAndTpaVol","Receiving hospital: incoming transfers that got both tPA and EVT (transferEvtAndTpa) that year within its transfer set",
    "nodeToEvtAndTpaMean","Receiving hospital: share of its incoming transfers that got both tPA and EVT (transferEvtAndTpa) that year within its transfer set",
    "nodeToNoEvtNorTpaVol","Receiving hospital: incoming transfers that got neither tPA nor EVT (transferNoEvtNorTpa) that year within its transfer set",
    "nodeToNoEvtNorTpaMean","Receiving hospital: share of its incoming transfers that got neither tPA nor EVT (transferNoEvtNorTpa) that year within its transfer set (the four nodeTo*Mean sum to 1)",
    "nodeToProportionFromEd","Receiving hospital: ED->IP / (ED->IP + IP->IP) transfers received that year, pooled across both transfer sets (computed on their union; NULL if none)",
    "nodeFromProportionFromEd","Sending hospital: ED->IP / (ED->IP + IP->IP) transfers sent that year, pooled across both transfer sets (computed on their union; NULL if none); 1 minus it is the share sent after an inpatient admission",
    "nodeInVolFromEd", "Receiving hospital: ED->IP transfers received that year (0 if none; present when ED->IP transfers were included)",
    "nodeInVolFromIp", "Receiving hospital: IP->IP transfers received that year (0 if none; present when IP->IP transfers were included)",
    "nodeInVolFromEdOrIp","Receiving hospital: distinct admissions received that year by ED->IP or IP->IP transfer, pooled across both transfer sets (an admission in both counts once; present only when both were included)",
    "fromproviderAnnualDischarges","Sending hospital: its inpatient stays discharged in the transfer year (0 if none)",
    "fromproviderAnnualAdmissions","Sending hospital: its inpatient stays admitted in the transfer year (0 if none)",
    "toproviderAnnualAdmissions","Receiving hospital: its inpatient stays admitted in the transfer year, transferred-in included (0 if none)",
    "nodeProportionTransferredOut","Sending hospital: share of its patients that year it transferred out within the row's transfer set; IP->IP: nodeOutVol / fromproviderAnnualDischarges (NULL if 0), ED->IP: nodeOutVol / (fromproviderAnnualAdmissions + nodeOutVol)",
    "nodeFromLosMean", "Sending hospital: mean los of its IP->IP transfers out that year, the days at the sending hospital before the transfer (NA on ED->IP rows: outpatient claims have no admission date, so an ED visit has no los)",
    "nodeProportionTransferredInFromEd","nodeInVolFromEd / toproviderAnnualAdmissions, the receiving hospital's admissions that year incl. transferred-in (NULL if toproviderAnnualAdmissions is 0)",
    "nodeProportionTransferredInFromIp","nodeInVolFromIp / toproviderAnnualAdmissions (NULL if toproviderAnnualAdmissions is 0)",
    "nodeProportionTransferredInFromEdOrIp","nodeInVolFromEdOrIp / toproviderAnnualAdmissions, pooled across both transfer sets (NULL if toproviderAnnualAdmissions is 0; present only when both were included)",
    "dyadVi",          "1 if sending & receiving share the same system (SYSID), else 0",
    "newDyad",         "1 if this is the earliest observed year of the (sending, receiving) pair within its transfer set, else 0 (left-censored by the loaded years; a pair returning after a gap is not re-flagged)",
    "dyadTransferVol", "Number of transfers along this specific dyad (year) within its transfer set",
    "dyadTransferVolPrior","Prior-year value of dyadTransferVol (0 if the pair had no transfers that year; NULL only when neither hospital of the pair had a transfer in an earlier year)",
    "dyadProportionTransfersOut","dyadTransferVol / sending hospital's nodeOutVol",
    "dyadProportionTransfersIn","dyadTransferVol / receiving hospital's nodeInVol",
    "dyadProportionTransfersOutPrior","Prior-year value of dyadProportionTransfersOut (0 if the pair had no transfers that year, also when the sending hospital sent none; NULL only when neither hospital of the pair had a transfer in an earlier year)",
    "dyadProportionTransfersInPrior","Prior-year value of dyadProportionTransfersIn (0 if the pair had no transfers that year, also when the receiving hospital received none; NULL only when neither hospital of the pair had a transfer in an earlier year)",
    "dyadAcrossCounties","1 if sending & receiving in different counties, 0 same (NULL if missing)",
    "dyadAcrossStates","1 if sending & receiving in different states, 0 same (NULL if missing)",
    "dyadEvtVol",      "Sum of EVT flags (toevt) over this dyad's (year) transfers within its transfer set (NULL flags left out)",
    "dyadEvtMean",     "Mean EVT flag (toevt) over this dyad's (year) transfers within its transfer set (NULL flags left out)",
    "dyadIncludesEvt", "1 if any of this dyad's (year) transfers got EVT (toevt), else 0, within its transfer set (NULL if toevt is NULL on all of them)",
    "dyadTpaVol",      "This dyad's (year) transfers that got tPA (transfertpa) within its transfer set",
    "dyadTpaMean",     "Share of this dyad's (year) transfers that got tPA (transfertpa) within its transfer set",
    "dyadIncludesTpa", "1 if any of this dyad's (year) transfers got tPA (transfertpa), else 0, within its transfer set",
    "nodeHhi",         "Sending hospital: Herfindahl index of outgoing-transfer concentration within its transfer set (1=all to one dest)",
    "nodeHhiPrior",    "Prior-year value of nodeHhi",

    # ---- patient comorbidity & hospitalization history (transferred beneficiary, at the episode's first inpatient admission: receiving stay for ED->IP, sending stay for IP->IP) ----
    # ---- with transfers add_comorbidity_info(lookbackFromReceiving=True) the IP->IP comorbidity flags look back from the receiving stay's discharge, both stays' principal dgns left out; the hospitalization counts stay on the sending stay ----
    # ---- the hospitalization counts and the inpatient dgns of the comorbidity flags read only claims of short-term acute hospitals (shortTermInpatientOrganization); outpatient dgns come from every claim ----
    "hospitalizationsIn12Months","Count of short-term acute inpatient claims in the 365 days before the anchor date (ip: admission, op: through) (NULL if <12mo FFS or ffsFirstMonth missing)",
    "hospitalizedIn12Months","1 if >=1 short-term acute inpatient claim in the 12 months before the anchor date (ip: admission, op: through), else 0 (NULL if <12mo FFS or ffsFirstMonth missing)",
    "hospitalizationsIn6Months","Count of short-term acute inpatient claims in the 182 days before the anchor date (ip: admission, op: through) (NULL if <6mo FFS or ffsFirstMonth missing)",
    "hospitalizedIn6Months","1 if >=1 short-term acute inpatient claim in the 6 months before the anchor date (ip: admission, op: through), else 0 (NULL if <6mo FFS or ffsFirstMonth missing)",
    "hospiceIn12Months","1 if any hospice stay overlaps the 365 days ending on the anchor date (ip: admission, op: through), else 0 (NULL if <12mo FFS or ffsFirstMonth missing)",
    "myocardialInfraction","Myocardial infarction (0/1) [sic spelling]",
    "congestiveHeartFailure","Congestive heart failure (0/1)",
    "peripheralVascular","Peripheral vascular disease (0/1)",
    "cerebrovascular", "Cerebrovascular disease (0/1)",
    "dementia",        "Dementia (0/1)",
    "chronicPulmonary","Chronic pulmonary disease (0/1)",
    "rheumatic",       "Rheumatic disease (0/1)",
    "pepticUlcer",     "Peptic ulcer disease (0/1)",
    "liverMild",       "Mild liver disease (0/1; zeroed if liverSevere=1)",
    "diabetesWithoutCC","Diabetes without complications (0/1)",
    "renalMild",       "Mild renal disease (0/1; zeroed if renalSevere=1)",
    "diabetesWithCC",  "Diabetes with complications (0/1)",
    "hemiplegia",      "Hemiplegia/paraplegia (0/1)",
    "malignancy",      "Malignancy (0/1; zeroed if metastaticSolidTumor=1)",
    "liverSevere",     "Severe liver disease (0/1)",
    "renalSevere",     "Severe renal disease (0/1)",
    "hiv",             "HIV (0/1; zeroed if aids=1)",
    "metastaticSolidTumor","Metastatic solid tumor (0/1)",
    "aids",            "AIDS (0/1)",
    "comorbidityIndex","Glasheen-2019 weighted comorbidity index (numeric)",

    # ---- Area Deprivation Index (hospital location: its census block group, utilities.add_adi_info) ----
    "providerAdiNatRank","Area Deprivation Index national percentile rank of providerCensusBlockGroup (1-100; higher = more deprived; NA if suppressed: GQ, PH, QDI)",
    "providerAdiNatRankGroup","providerAdiNatRank group: 4 = 1-25 (least deprived), 3 = 26-50, 2 = 51-75, 1 = 76-100",
    "providerAdiStaRank","Area Deprivation Index state decile rank of providerCensusBlockGroup (1-10; higher = more deprived; NA if suppressed)",

    # ---- transfer-dyad distance / travel (between the dyad's two hospitals) ----
    "dyadGeodesicDistanceKm","Great-circle (straight-line) distance between the dyad's hospitals' geocoded addresses (km)",
    "dyadDrivingDistanceKm","Road driving distance from the sending to the receiving hospital, Google Routes API without traffic (km)",
    "dyadDrivingTimeMin","Road driving time from the sending to the receiving hospital, Google Routes API without traffic (minutes)",
    "dyadDrivingStatus","Google Routes API status for the dyad: OK, or ZERO_RESULTS when no road connects them (NA if a hospital was not geocoded)",
    "nodeFromGeodesicDistanceKmMean","Sending hospital: mean dyadGeodesicDistanceKm over its transfers out that year within its transfer set (each transfer counts once; transfers without a distance left out; NA if none)",
    "nodeFromDrivingDistanceKmMean","Sending hospital: mean dyadDrivingDistanceKm over its transfers out that year within its transfer set (each transfer counts once; transfers without a route left out; NA if none)",
    "nodeFromDrivingTimeMinMean","Sending hospital: mean dyadDrivingTimeMin over its transfers out that year within its transfer set (each transfer counts once; transfers without a route left out; NA if none)",
    "nodeToGeodesicDistanceKmMean","Receiving hospital: mean dyadGeodesicDistanceKm over its transfers in that year within its transfer set (each transfer counts once; transfers without a distance left out; NA if none)",
    "nodeToDrivingDistanceKmMean","Receiving hospital: mean dyadDrivingDistanceKm over its transfers in that year within its transfer set (each transfer counts once; transfers without a route left out; NA if none)",
    "nodeToDrivingTimeMinMean","Receiving hospital: mean dyadDrivingTimeMin over its transfers in that year within its transfer set (each transfer counts once; transfers without a route left out; NA if none)"
  )
}

# The dictionary entry a column name resolves to, as c(base, suffix, prefix): the name itself (prefix "") or the name
# without its from/to prefix (prefix "from" or "to"), with suffix ""; else the longest entry the name starts with followed
# by a capitalized suffix (eg nodeOutVol and AllTransfers for nodeOutVolAllTransfers); NA for all three if none.
resolve_dictionary_column <- function(column, entries = get_data_dictionary()$column) {
  side <- regmatches(column, regexpr("^(from|to)", column))
  candidates <- c(column, if (length(side) > 0) substring(column, nchar(side) + 1))
  prefixes <- c("", side)
  # an exact match on either candidate wins over a suffix match on the other, eg fromproviderAnnualDischarges is an entry
  for (i in seq_along(candidates)) {
    if (candidates[i] %in% entries) return(c(base = candidates[i], suffix = "", prefix = prefixes[i]))
  }
  for (i in seq_along(candidates)) {
    candidate <- candidates[i]
    bases <- entries[startsWith(candidate, entries) & nchar(entries) < nchar(candidate)]
    if (length(bases) == 0) next
    bases <- bases[grepl("^[A-Z]", substring(candidate, nchar(bases) + 1))]
    if (length(bases) == 0) next
    base <- bases[which.max(nchar(bases))]
    return(c(base = base, suffix = substring(candidate, nchar(base) + 1), prefix = prefixes[i]))
  }
  c(base = NA_character_, suffix = NA_character_, prefix = NA_character_)
}

# Descriptions of columns (eg names(df)) from their dictionary entries (resolve_dictionary_column): tagged Sending or
# Receiving when matched without their from/to prefix, led by the suffix when matched as an entry plus a suffix; NA if
# no entry resolves the column.
describe_columns <- function(columns, dictionary = get_data_dictionary()) {
  sides <- c(from = "Sending \u2014 ", to = "Receiving \u2014 ")
  vapply(columns, function(column) {
    r <- resolve_dictionary_column(column, dictionary$column)
    if (is.na(r[["base"]])) return(NA_character_)
    description <- dictionary$description[match(r[["base"]], dictionary$column)]
    if (r[["suffix"]] != "") description <- paste0(r[["suffix"]], " \u2014 ", description)
    if (r[["prefix"]] != "") description <- paste0(sides[[r[["prefix"]]]], description)
    description
  }, character(1), USE.NAMES = FALSE)
}

# Checks columns (eg names(df)) against the dictionary: list(undocumented = the columns no entry resolves,
# suffixes = one row per suffix with its column count and the entries it follows).
check_data_dictionary <- function(columns, dictionary = get_data_dictionary()) {
  # a suffix match is reported rather than counted as documented: a suffix can name another transfer set
  # (add_dyad_annual_info), but it can also be a new column built on an old name (eg edInClaim) that needs its own entry
  # USE.NAMES left TRUE: with FALSE vapply also drops the base/suffix/prefix row names indexed below
  resolved <- vapply(columns, resolve_dictionary_column, c(base = "", suffix = "", prefix = ""),
                     entries = dictionary$column)
  bases <- resolved["base", ]
  suffixes <- resolved["suffix", ]
  matched <- !is.na(suffixes) & suffixes != ""
  distinct <- unique(suffixes[matched])
  list(
    undocumented = tibble::tibble(column = columns[is.na(bases)]),
    suffixes = tibble::tibble(
      suffix  = distinct,
      columns = vapply(distinct, function(s) sum(matched & suffixes == s), integer(1), USE.NAMES = FALSE),
      bases   = vapply(distinct, function(s) paste(unique(bases[matched & suffixes == s]), collapse = ", "),
                       character(1), USE.NAMES = FALSE)
    )
  )
}

# One row per column of df (a data frame): its type (first class), its description (describe_columns) and
# levels_or_range, the sorted distinct values of a character, factor or logical column (their count when more than
# maxLevels) or the range of a numeric (to digits significant digits), Date or date-time column; NA when the column has
# no value or is of another type (eg a list).
get_column_summary <- function(df, dictionary = get_data_dictionary(), maxLevels = 15, digits = 4) {
  summarize_values <- function(x) {
    if (is.factor(x) || is.character(x) || is.logical(x)) {
      values <- unique(as.character(x[!is.na(x)]))
      if (length(values) == 0) return(NA_character_)
      if (length(values) > maxLevels) return(paste0(length(values), " unique values"))
      return(paste(sort(values), collapse = ", "))
    }
    if (!is.numeric(x) && !inherits(x, c("Date", "POSIXt"))) return(NA_character_)
    x <- x[!is.na(x)]
    # range() of no values warns and gives [Inf, -Inf], eg a right-censored outcome that is NULL in every row
    if (length(x) == 0) return(NA_character_)
    limits <- range(x)
    if (is.numeric(x)) limits <- signif(limits, digits)
    sprintf("[%s, %s]", format(limits[1]), format(limits[2]))
  }
  tibble::tibble(
    variable        = names(df),
    type            = vapply(df, function(x) class(x)[1], character(1), USE.NAMES = FALSE),
    description     = describe_columns(names(df), dictionary),
    levels_or_range = vapply(df, summarize_values, character(1), USE.NAMES = FALSE)
  )
}

# Names SAS accepts for columns (eg names(df)), as tibble(original, sas_name): at most 32 characters, a letter or
# underscore then letters, digits or underscores, unique ignoring case. Stops naming the columns that break a rule.
get_sas_names <- function(columns) {
  # applied in order, so a pattern comes before a shorter one it contains (SepticShockAnnualVolume before AnnualVolume,
  # fromprovider before ^from); a new long column gets a rule here rather than a truncated name in the export
  rules <- c(
    "[Mm]ajorDiagnosticOrTherapeuticOrProcedures"  = "MDTP",
    "mbsfMeanContinuousFfsAndRfrncYrForCountyYear" = "mbsfMeanCtsFfs",
    "RuralVersusUrbanIsRural"                      = "IsRural",
    "365DaysAfterAdmissionDateDead"                = "Dead365d",
    "transferFromDifferentFacility"                = "XferFromDiffFac",
    "shortTermInpatientOrganization"               = "ShortTermInptOrg",
    "SepticShockAnnualVolume"                      = "SepShkAnnVol",
    "ImvAnnualCapability"                          = "ImvAnnCap",
    "RrtAnnualCapability"                          = "RrtAnnCap",
    "EverCapability"                               = "EverCap",
    "AnnualCapability"                             = "AnnCap",
    "AnnualVolume"                                 = "AnnVol",
    "ProportionTransfers"                          = "PropXfers",
    "ProportionTransferred"                        = "PropXfrd",
    "AllTransfers"                                 = "AllXfers",
    "Prior"                                        = "Pr",
    "fromprovider"                                 = "fp",
    "toprovider"                                   = "tp",
    "^from"                                        = "f",
    "^to"                                          = "t",
    "^dyad"                                        = "d"
  )
  sasNames <- columns
  for (pattern in names(rules)) sasNames <- gsub(pattern, rules[[pattern]], sasNames)
  tooLong <- nchar(sasNames) > 32
  invalid <- !grepl("^[A-Za-z_][A-Za-z0-9_]*$", sasNames)
  # SAS names ignore case, so ImvX and imvX would be one variable
  repeated <- duplicated(tolower(sasNames)) | duplicated(tolower(sasNames), fromLast = TRUE)
  problems <- c(
    if (any(tooLong)) paste0("over 32 characters: ", paste(columns[tooLong], collapse = ", ")),
    if (any(invalid)) paste0("not a valid SAS name: ", paste(columns[invalid], collapse = ", ")),
    if (any(repeated)) paste0("same SAS name as another column: ", paste(columns[repeated], collapse = ", "))
  )
  if (length(problems) > 0) stop("get_sas_names: ", paste(problems, collapse = "; "), call. = FALSE)
  tibble::tibble(original = columns, sas_name = sasNames)
}

# Columns a descriptive summary leaves out by default (get_summary_columns), as base names matched with or without a
# from/to prefix, or as whole names (toTHRU_DT_YEAR): identifiers, dates and day counters, geographic codes and
# coordinates, names and addresses, diagnosis and DRG codes.
get_summary_excluded_columns <- function() {
  # listed even when a character column with many values would be dropped anyway, as the type in the parquet varies
  # (eg a code read as a number would be summarized as a meaningless mean)
  c(
    # identifiers
    "dyad", "ORGNPINM", "PROVIDER", "CLAIMNO", "DSYSRTKY", "ahaSystemMemberId", "providerSysId",
    # dates, day and month counters; the receiving years repeat the sending ones
    "THRU_DT", "THRU_DT_DAY", "THRU_DT_MONTH", "ADMSN_DT", "ADMSN_DT_DAY", "ADMSN_DT_MONTH", "DSCHRGDT", "DSCHRGDT_DAY",
    "DEATH_DT", "DEATH_DT_DAY", "DEATH_DT_YEAR", "toTHRU_DT_YEAR", "toADMSN_DT_YEAR", "toDSCHRGDT_YEAR",
    # geography
    "fipsCounty", "ssaCounty", "fipsState", "CNTY_CD", "STATE_CD", "PRSTATE", "mbsfFipsCounty", "providerFIPS",
    "providerStateFIPS", "providerState", "providerCountyName", "providerZip", "providerHrrCity",
    "providerCensusBlockGroup", "providerLat", "providerLng", "ahaProviderLat", "ahaProviderLong",
    # names and addresses
    "providerName", "providerOtherName", "providerAddress",
    # codes
    "ADMTG_DGNS_CD", "PRNCPAL_DGNS_CD", "DRG_CD",
    # other
    "providerNumberOfResidents", "mbsfMeanContinuousFfsAndRfrncYrForCountyYear"
  )
}

# The columns of df (a data frame) a descriptive summary (eg gtsummary::tbl_summary) uses, as list(keep = their names,
# dropped = tibble(column, reason)): reason is "excluded" when the column, or its name without a from/to prefix, is in
# exclude, "list" for a list column, "levels" for a character or factor column with more than maxLevels values.
get_summary_columns <- function(df, maxLevels = 60, exclude = get_summary_excluded_columns()) {
  # 60 keeps a state column (the states, DC and the territories) and drops names, addresses, ZIPs and codes
  reasons <- vapply(names(df), function(column) {
    x <- df[[column]]
    if (column %in% exclude || sub("^(from|to)", "", column) %in% exclude) return("excluded")
    if (is.list(x)) return("list")
    if ((is.character(x) || is.factor(x)) && length(unique(x[!is.na(x)])) > maxLevels) return("levels")
    NA_character_
  }, character(1), USE.NAMES = FALSE)
  list(
    keep    = names(df)[is.na(reasons)],
    dropped = tibble::tibble(column = names(df)[!is.na(reasons)], reason = reasons[!is.na(reasons)])
  )
}
