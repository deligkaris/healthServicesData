import pyspark.sql.functions as F
from pyspark.sql.window import Window
import re

#Notes from a RESDAC tutorial: https://youtu.be/dwWdZPnSNB4?si=5ChQr4fFMZ9yh_UE&t=2989 and from communication with RESDAC
#
#provider specialty codes may or may not align with board certification of the provider
#there is no requirement to pick the most specific specialty (eg can choose IM for a gastroenterologist)
#Unfortunately, there’s no gold standard for provider specialty as far as Medicare goes. 
#Provider specialty codes are self-reported codes that the provider gives when applying to Medicare - we know these codes can and do change.
#You could explore purchasing the AMA database - I believe that has provider specialty. Although I’m not certain the accuracy of that database.
#The MAC provider specialty should match the NPPES data.
#the provider specialty is self-reported when the physician applies for an NPI via NPPES. 
#The NPPES database does allow for physicians to update their taxonomy, but I don’t believe it’s required 
#and thus it’s not clear how often physicians do.
#The PRVDR_SPCLTY variable is populated by the Medicare Administrative Contractor (MAC) based on the corresponding 
#provider identification number (performing NPI or UPIN), which is pulled from NPPES.
#
#about 20% of carrier claims include at least one line item that CMS denied
#denied codes can be found here: https://www.cms.gov/priorities/innovation/files/x/bundled-payments-for-care-improvement-carrier-file.pdf
#
#RESDAC recommends using both DSYSRTKY and CLAIMNO to identify unique claims, and since CLAIMNO resets every year I also need
#the THRU_DT (RESDAC videos refer to the use of CMS RIF not the LDS ones)
#this is why every window over each claim I make, I include "DSYSRTKY","CLAIMNO","THRU_DT"

#the E/M codes of a residence, the home and the domiciliary (assisted living facility, group home) families, merged into
#99341-99350 on January 1, 2023; CMS tells home from domiciliary by the place of service (Medicare Claims Processing
#Manual, Chapter 12, section 30.6.14, page 67), see add_homeEmService and add_domiciliaryEmService
residenceEmCodesCond = '''( ((F.col("level1HCPCS_CD")>=99324)&(F.col("level1HCPCS_CD")<=99328)) |
                            ((F.col("level1HCPCS_CD")>=99334)&(F.col("level1HCPCS_CD")<=99337)) |
                            ((F.col("level1HCPCS_CD")>=99341)&(F.col("level1HCPCS_CD")<=99345)) |
                            ((F.col("level1HCPCS_CD")>=99347)&(F.col("level1HCPCS_CD")<=99350)) )'''

#a service furnished by telehealth, see add_telehealth; the LDS line keeps only its first 2 modifiers, so a telehealth
#modifier in position 3 or 4 is missed
telehealthCond = '''( F.col("PLCSRVC").isin([2, 10]) |
                      F.col("MDFR_CD1").isin(["95", "GT", "GQ", "G0", "93", "FQ"]) |
                      F.col("MDFR_CD2").isin(["95", "GT", "GQ", "G0", "93", "FQ"]) )'''

def add_level1HCPCS_CD(lineDF):

    #level 1 HCPCS codes do not include any characters, only numbers
    lineDF = lineDF.withColumn("level1HCPCS_CD",
                   F.when( (F.regexp_extract( F.col("HCPCS_CD"), r'^[\d]{5}$',0) !=''), F.col("HCPCS_CD").cast('int'))
                    .otherwise( F.lit(None) ))

    return lineDF

def add_pcp(lineDF, inClaim=False):

    pcpCond = 'F.col("HCFASPCL").isin(["01","08","11"])'

    if (inClaim):
        eachClaim = Window.partitionBy(["DSYSRTKY","CLAIMNO","THRU_DT"])
        lineDF = (lineDF.withColumn("pcp", F.when( eval(pcpCond), 1).otherwise(0))
                        .withColumn("pcpInClaim", F.max(F.col("pcp")).over(eachClaim)))
    else:
        lineDF = lineDF.withColumn("pcp", F.when( eval(pcpCond), 1).otherwise(0))

    return lineDF

def add_pcpFromTaxonomy(lineDF, inClaim=False):

    pcpCond = 'F.col("primaryTaxonomy").isin(["207Q00000X","208D00000X","207R00000X"])'

    if (inClaim):
        eachClaim = Window.partitionBy(["DSYSRTKY","CLAIMNO","THRU_DT"])
        lineDF = (lineDF.withColumn("pcpFromTaxonomy", F.when( eval(pcpCond), 1).otherwise(0))
                        .withColumn("pcpFromTaxonomyInClaim", F.max(F.col("pcpFromTaxonomy")).over(eachClaim)))
    else:
        lineDF = lineDF.withColumn("pcpFromTaxonomy", F.when( eval(pcpCond), 1).otherwise(0))

    return lineDF

def add_telehealth(lineDF, inClaim=False):
    '''Services furnished by telehealth, wherever the patient was: place of service 02 (from 2017) or 10 (the patient at
    home, from 2022), or a telehealth modifier among the line's first 2: 95 (the COVID-19 public health emergency, with
    the place of service of an in person visit), GT (interactive audio and video, on professional claims until 2018), GQ
    (asynchronous, the Alaska and Hawaii demonstrations), G0 (acute stroke, from 2019), 93 and FQ (audio only, from 2022).
    Sources:
      place of service  Medicare Claims Processing Manual, Chapter 26, section 10.5, pages 22 and 24 (Rev. 14466),
                        https://www.cms.gov/Regulations-and-Guidance/Guidance/Manuals/downloads/clm104c26.pdf
      95                MLN Matters SE20011, page 9, https://www.cms.gov/files/document/se20011.pdf
      GT                MLN Matters MM10583, page 1, https://www.cms.gov/sites/default/files/repo-new/21/mm10583.pdf
      GQ, G0            Medicare Claims Processing Manual, Chapter 12, section 190, pages 182 and 175 (Rev. 13753),
                        https://www.cms.gov/Regulations-and-Guidance/Guidance/Manuals/downloads/clm104c12.pdf
      93                CMS memo of May 4, 2022, page 1,
                        https://www.cms.gov/files/document/hpmsmemorapsandedssubmissionupdate042722g.pdf
      FQ                transmittal 11175 (January 14, 2022), page 1, https://www.cms.gov/files/document/r11175otn.pdf'''

    if (inClaim):
        eachClaim = Window.partitionBy(["DSYSRTKY","CLAIMNO","THRU_DT"])
        lineDF = (lineDF.withColumn("telehealth", F.when( eval(telehealthCond), 1).otherwise(0))
                        .withColumn("telehealthInClaim", F.max(F.col("telehealth")).over(eachClaim)))
    else:
        lineDF = lineDF.withColumn("telehealth", F.when( eval(telehealthCond), 1).otherwise(0))

    return lineDF

def add_domiciliaryEmService(lineDF, inClaim=False):
    '''In person domiciliary, rest home or custodial care E/M services: the home and domiciliary E/M codes (CPT
    99324-99328, 99334-99337, 99341-99345, 99347-99350) at place of service 13 (assisted living facility), 14 (group
    home), 33 (custodial care facility) or 55 (residential substance abuse treatment facility), not furnished by
    telehealth (add_telehealth).
    Source: Medicare Claims Processing Manual, Chapter 12, section 30.6.14, page 67 (Rev. 13753, issued 05-07-26),
    https://www.cms.gov/Regulations-and-Guidance/Guidance/Manuals/downloads/clm104c12.pdf'''

    #the place of service, not the code family, tells domiciliary from home, so the flag means the same before and after
    #the domiciliary codes 99324-99337 were merged into the home codes on January 1, 2023 (page 67)
    domiciliaryPlaceCond = 'F.col("PLCSRVC").isin([13, 14, 33, 55])'
    #telehealth is null on a line with no place of service and no modifier, so it is made false before it is negated
    domiciliaryEmService = (eval(residenceEmCodesCond) & eval(domiciliaryPlaceCond)
                            & ~F.coalesce(eval(telehealthCond), F.lit(False)))

    if (inClaim):
        eachClaim = Window.partitionBy(["DSYSRTKY","CLAIMNO","THRU_DT"])
        lineDF = (lineDF.withColumn("domiciliaryEmService", F.when( domiciliaryEmService, 1).otherwise(0))
                        .withColumn("domiciliaryEmServiceInClaim", F.max(F.col("domiciliaryEmService")).over(eachClaim)))
    else:
        lineDF = lineDF.withColumn("domiciliaryEmService", F.when( domiciliaryEmService, 1).otherwise(0))

    return lineDF

def add_officeEmService(lineDF, inClaim=False):
    '''Office/outpatient E/M visits: CPT 99201-99205 (new patient) and 99211-99215 (established patient).
    Source: Medicare Claims Processing Manual, Chapter 12, section 30.6.7, page 41 (Rev. 13753, issued 05-07-26),
    https://www.cms.gov/Regulations-and-Guidance/Guidance/Manuals/downloads/clm104c12.pdf
    The manual lists 99202-99215 because 99201 was deleted on January 1, 2021 (CMS fact sheet, January 11, 2021,
    page 1, https://www.cms.gov/files/document/physician-fee-schedule-pfs-payment-officeoutpatient-evaluation-and-management-em-visits-fact-sheet.pdf);
    99201 is kept for the claims of 2020 and before. 99206-99210 do not exist.'''

    officeEmServiceCond = '''( ((F.col("level1HCPCS_CD")>=99201)&(F.col("level1HCPCS_CD")<=99205)) |
                     ((F.col("level1HCPCS_CD")>=99211)&(F.col("level1HCPCS_CD")<=99215)) )'''

    if (inClaim):
        eachClaim = Window.partitionBy(["DSYSRTKY","CLAIMNO","THRU_DT"])
        lineDF = (lineDF.withColumn("officeEmService", F.when( eval(officeEmServiceCond), 1).otherwise(0))
                        .withColumn("officeEmServiceInClaim", F.max(F.col("officeEmService")).over(eachClaim)))
    else:
        lineDF = lineDF.withColumn("officeEmService", F.when( eval(officeEmServiceCond), 1).otherwise(0))

    return lineDF

def add_hospitalEmService(lineDF, inClaim=False):
    '''Hospital inpatient, emergency department, critical care and inpatient/ED telehealth consultation E/M services.
    Source: Medicare Claims Processing Manual, Chapter 12 (Rev. 13753, issued 05-07-26), PDF pages,
    https://www.cms.gov/Regulations-and-Guidance/Guidance/Manuals/downloads/clm104c12.pdf
      99221-99223, 99234-99236  initial hospital care, admitted and discharged the same day, section 30.6.9.1, p48-49
      99231-99233, 99238-99239  subsequent hospital care, discharge day management, section 30.6.9.2, p52
      99251-99255               inpatient consultations, section 30.6.10, p53
      99281-99285               emergency department visits, section 30.6.11, p54, and p56
      99291-99292               critical care, section 30.6.12, p56
      G0425-G0427               ED or initial inpatient telehealth consultations, section 190.3.2, p170-171
      G0406-G0408               follow-up inpatient telehealth consultations, section 190.3.3, p171-172
      G0508-G0509               critical care telehealth consultations, initial and follow-up, from 2017: not in Chapter
                                12, added to the telehealth services by transmittal 3676 (December 16, 2016), page 3,
                                https://www.cms.gov/Regulations-and-Guidance/Guidance/Transmittals/Downloads/R3676CP.pdf'''

    #every code is in the PFS relative value file of each year 2016-2022 (January releases, cms.gov), G0508-G0509 from
    #2017 ("Crit care telehea consult 60" and "50"), 99251-99255 with
    #status I: not recognized for Medicare payment since 2010 (p53), consultants bill 99221-99223 instead, kept because a
    #denied line still shows the service was done
    #a physician the ED physician asks to see the patient bills an ED code (p56), so the office/outpatient codes
    #99202-99215 (officeEmService) are left out
    #left out: observation care 99217-99220 and 99224-99226 (the patient is still an outpatient), the prolonged service
    #add-ons (they come with a base code), e-consults 99446-99452 (no service to the patient), and 99499
    #the G codes have a letter, so their level1HCPCS_CD is null and they are matched on HCPCS_CD
    hospitalEmServiceCond = '''( ((F.col("level1HCPCS_CD")>=99221)&(F.col("level1HCPCS_CD")<=99223)) |
                               ((F.col("level1HCPCS_CD")>=99231)&(F.col("level1HCPCS_CD")<=99236)) |
                               ((F.col("level1HCPCS_CD")>=99238)&(F.col("level1HCPCS_CD")<=99239)) |
                               ((F.col("level1HCPCS_CD")>=99251)&(F.col("level1HCPCS_CD")<=99255)) |
                               ((F.col("level1HCPCS_CD")>=99281)&(F.col("level1HCPCS_CD")<=99285)) |
                               ((F.col("level1HCPCS_CD")>=99291)&(F.col("level1HCPCS_CD")<=99292)) |
                               F.col("HCPCS_CD").isin(["G0406","G0407","G0408","G0425","G0426","G0427","G0508","G0509"]) )'''

    if (inClaim):
        eachClaim = Window.partitionBy(["DSYSRTKY","CLAIMNO","THRU_DT"])
        lineDF = (lineDF.withColumn("hospitalEmService", F.when( eval(hospitalEmServiceCond), 1).otherwise(0))
                        .withColumn("hospitalEmServiceInClaim", F.max(F.col("hospitalEmService")).over(eachClaim)))
    else:
        lineDF = lineDF.withColumn("hospitalEmService", F.when( eval(hospitalEmServiceCond), 1).otherwise(0))

    return lineDF

def add_cardiology(lineDF, inClaim=False):
    '''Lines of a cardiologist: provider specialty 06 (cardiology), 21 (cardiac electrophysiology), C3 (interventional
    cardiology, from January 2015) or C7 (advanced heart failure and transplant cardiology, from October 2017).
    Source: Medicare Claims Processing Manual, Chapter 26, section 10.8.2, pages 42-43, and the transmittal history of the
    chapter, pages 67 and 69 (Rev. 13765), https://www.cms.gov/Regulations-and-Guidance/Guidance/Manuals/downloads/clm104c26.pdf'''

    #78 (cardiac surgery) is a surgeon and 31 (intensive cardiac rehabilitation) a program, not cardiologists
    cardiologyCond = 'F.col("HCFASPCL").isin(["06","21","C3","C7"])'

    if (inClaim):
        eachClaim = Window.partitionBy(["DSYSRTKY","CLAIMNO","THRU_DT"])
        lineDF = (lineDF.withColumn("cardiology", F.when( eval(cardiologyCond), 1).otherwise(0))
                        .withColumn("cardiologyInClaim", F.max(F.col("cardiology")).over(eachClaim)))
    else:
        lineDF = lineDF.withColumn("cardiology", F.when( eval(cardiologyCond), 1).otherwise(0))

    return lineDF

def add_neurology(lineDF, inClaim=False):

    neurologyCond = 'F.col("HCFASPCL")=="13"'

    if (inClaim):
        eachClaim = Window.partitionBy(["DSYSRTKY","CLAIMNO","THRU_DT"])
        lineDF = (lineDF.withColumn("neurology", F.when( eval(neurologyCond), 1).otherwise(0))
                        .withColumn("neurologyInClaim", F.max(F.col("neurology")).over(eachClaim)))
    else:
        lineDF = lineDF.withColumn("neurology", F.when( eval(neurologyCond), 1).otherwise(0))

    return lineDF

def add_neurologyFromTaxonomy(lineDF, inClaim=False):

    neurologyCond = 'F.col("primaryTaxonomy")=="2084N0400X"'

    if (inClaim):
        eachClaim = Window.partitionBy(["DSYSRTKY","CLAIMNO","THRU_DT"])
        lineDF = (lineDF.withColumn("neurologyFromTaxonomy", F.when( eval(neurologyCond), 1).otherwise(0))
                        .withColumn("neurologyFromTaxonomyInClaim", F.max(F.col("neurologyFromTaxonomy")).over(eachClaim)))
    else:
        lineDF = lineDF.withColumn("neurologyFromTaxonomy", F.when( eval(neurologyCond), 1).otherwise(0))
    
    return lineDF

def add_neuropsychiatry(lineDF, inClaim=False):

    #note: specialty code 86 is not used frequently
    #note: specialty codes 62, 68 are used much more frequently
    #      and they are used mainly with level 1 HCPCS codes 90837, 90834, 90832 which indicate individual outpatient psychotherapy sessions
    neuropsychiatryCond = 'F.col("HCFASPCL").isin(["62","68","86"])'

    if (inClaim):
        eachClaim = Window.partitionBy(["DSYSRTKY","CLAIMNO","THRU_DT"])
        lineDF = (lineDF.withColumn("neuropsychiatry", F.when( eval(neuropsychiatryCond), 1).otherwise(0))
                        .withColumn("neuropsychiatryInClaim", F.max(F.col("neuropsychiatry")).over(eachClaim)))
    else:
        lineDF = lineDF.withColumn("neuropsychiatry", F.when( eval(neuropsychiatryCond), 1).otherwise(0))

    return lineDF

def add_neuropsychiatryFromTaxonomy(lineDF, inClaim=False):

    neuropsychiatryCond = 'F.col("primaryTaxonomy")=="2084B0040X"'

    if (inClaim):
        eachClaim = Window.partitionBy(["DSYSRTKY","CLAIMNO","THRU_DT"])
        lineDF = (lineDF.withColumn("neuropsychiatryFromTaxonomy", F.when( eval(neuropsychiatryCond), 1).otherwise(0))
                        .withColumn("neuropsychiatryFromTaxonomyInClaim", F.max(F.col("neuropsychiatryFromTaxonomy")).over(eachClaim)))
    else:
        lineDF = lineDF.withColumn("neuropsychiatryFromTaxonomy", F.when( eval(neuropsychiatryCond), 1).otherwise(0))

    return lineDF

def add_geriatric(lineDF, inClaim=False):

    geriatricCond = 'F.col("HCFASPCL")=="38"'

    if (inClaim):
        eachClaim = Window.partitionBy(["DSYSRTKY","CLAIMNO","THRU_DT"])
        lineDF = (lineDF.withColumn("geriatric", F.when( eval(geriatricCond), 1).otherwise(0))
                        .withColumn("geriatricInClaim", F.max(F.col("geriatric")).over(eachClaim)))
    else:
        lineDF = lineDF.withColumn("geriatric", F.when( eval(geriatricCond), 1).otherwise(0))

    return lineDF

def add_geriatricFromTaxonomy(lineDF, inClaim=False):

    geriatricCond = 'F.col("primaryTaxonomy").isin(["207QG0300X","207RG0300X"])'

    if (inClaim):
        eachClaim = Window.partitionBy(["DSYSRTKY","CLAIMNO","THRU_DT"])
        lineDF = (lineDF.withColumn("geriatricFromTaxonomy", F.when( eval(geriatricCond), 1).otherwise(0))
                        .withColumn("geriatricFromTaxonomyInClaim", F.max(F.col("geriatricFromTaxonomy")).over(eachClaim)))
    else:
        lineDF = lineDF.withColumn("geriatricFromTaxonomy", F.when( eval(geriatricCond), 1).otherwise(0))

    return lineDF

def add_neurologyOfficeEmService(lineDF, inClaim=False):

    lineDF = add_neurology(lineDF, inClaim=False)
    lineDF = add_officeEmService(lineDF, inClaim=False)

    if (inClaim):
        eachClaim = Window.partitionBy(["DSYSRTKY","CLAIMNO","THRU_DT"])
        lineDF = (lineDF.withColumn("neurologyOfficeEmService", F.col("neurology")*F.col("officeEmService"))
                        .withColumn("neurologyOfficeEmServiceInClaim", F.max(F.col("neurologyOfficeEmService")).over(eachClaim)))
    else:
        lineDF = lineDF.withColumn("neurologyOfficeEmService", F.col("neurology")*F.col("officeEmService"))

    return lineDF

#the specialty and the service are taken from the same line: a claim can hold the lines of several providers of a group,
#so the claim level flags of one provider's specialty and another's service would pair up
def add_neurologyHospitalEmService(lineDF, inClaim=False):
    '''Lines of a neurologist (add_neurology) that are a hospital, ED, critical care or telehealth consultation E/M service
    (add_hospitalEmService).'''

    lineDF = add_neurology(lineDF, inClaim=False)
    lineDF = add_hospitalEmService(lineDF, inClaim=False)

    if (inClaim):
        eachClaim = Window.partitionBy(["DSYSRTKY","CLAIMNO","THRU_DT"])
        lineDF = (lineDF.withColumn("neurologyHospitalEmService", F.col("neurology")*F.col("hospitalEmService"))
                        .withColumn("neurologyHospitalEmServiceInClaim", F.max(F.col("neurologyHospitalEmService")).over(eachClaim)))
    else:
        lineDF = lineDF.withColumn("neurologyHospitalEmService", F.col("neurology")*F.col("hospitalEmService"))

    return lineDF

def add_cardiologyHospitalEmService(lineDF, inClaim=False):
    '''Lines of a cardiologist (add_cardiology) that are a hospital, ED, critical care or telehealth consultation E/M
    service (add_hospitalEmService).'''

    lineDF = add_cardiology(lineDF, inClaim=False)
    lineDF = add_hospitalEmService(lineDF, inClaim=False)

    if (inClaim):
        eachClaim = Window.partitionBy(["DSYSRTKY","CLAIMNO","THRU_DT"])
        lineDF = (lineDF.withColumn("cardiologyHospitalEmService", F.col("cardiology")*F.col("hospitalEmService"))
                        .withColumn("cardiologyHospitalEmServiceInClaim", F.max(F.col("cardiologyHospitalEmService")).over(eachClaim)))
    else:
        lineDF = lineDF.withColumn("cardiologyHospitalEmService", F.col("cardiology")*F.col("hospitalEmService"))

    return lineDF

def add_pcpOfficeEmService(lineDF, inClaim=False):

    lineDF = add_pcp(lineDF)
    lineDF = add_officeEmService(lineDF)

    if (inClaim):
        eachClaim = Window.partitionBy(["DSYSRTKY","CLAIMNO","THRU_DT"])
        lineDF = (lineDF.withColumn("pcpOfficeEmService", F.col("pcp")*F.col("officeEmService"))
                        .withColumn("pcpOfficeEmServiceInClaim", F.max(F.col("pcpOfficeEmService")).over(eachClaim))) 
    else:
        lineDF = lineDF.withColumn("pcpOfficeEmService", F.col("pcp")*F.col("officeEmService"))

    return lineDF

def add_ct(lineDF, inClaim=False):

    ctCond = 'F.col("level1HCPCS_CD").isin([70450,70460,70470])'

    if (inClaim):
        eachClaim = Window.partitionBy(["DSYSRTKY","CLAIMNO","THRU_DT"])
        lineDF = (lineDF.withColumn("ct", F.when( eval(ctCond), 1).otherwise(0))
                        .withColumn("ctInClaim", F.max(F.col("ct")).over(eachClaim)))
    else:
        lineDF = lineDF.withColumn("ct", F.when( eval(ctCond), 1).otherwise(0))

    return lineDF

def add_mri(lineDF, inClaim=False):
    '''Brain MRI: CPT 70551 (without contrast), 70552 (with contrast), 70553 (without and with contrast).
    Source: the PFS relative value files, January releases 2016-2022, where all 3 are active every year,
    https://www.cms.gov/medicare/payment/fee-schedules/physician/pfs-relative-value-files'''

    mriCond = 'F.col("level1HCPCS_CD").isin([70551,70552,70553])'

    if (inClaim):
        eachClaim = Window.partitionBy(["DSYSRTKY","CLAIMNO","THRU_DT"])
        lineDF = (lineDF.withColumn("mri", F.when( eval(mriCond), 1).otherwise(0))
                        .withColumn("mriInClaim", F.max(F.col("mri")).over(eachClaim)))
    else:
        lineDF = lineDF.withColumn("mri", F.when( eval(mriCond), 1).otherwise(0))

    return lineDF

def add_homeEmService(lineDF, inClaim=False):
    '''In person home E/M services: the home and domiciliary E/M codes (CPT 99324-99328, 99334-99337, 99341-99345,
    99347-99350) at place of service 12 (home), not furnished by telehealth (add_telehealth).
    Source: Medicare Claims Processing Manual, Chapter 12, section 30.6.14 "Home or Residence Services (Codes 99341 -
    99350)", pages 66-67 (Rev. 13753, issued 05-07-26), https://www.cms.gov/Regulations-and-Guidance/Guidance/Manuals/downloads/clm104c12.pdf
    Before 2023 the home codes were the services in a private residence, POS 12 only (the 2020 edition, Rev. 4339,
    section 30.6.14, page 81, https://www.cms.gov/sites/default/files/2020-05/clm104c12_0.pdf).'''

    #the place of service, not the code family, tells home from domiciliary, so the flag means the same before and after
    #the domiciliary codes 99324-99337 were merged into the home codes on January 1, 2023 (page 67)
    homePlaceCond = 'F.col("PLCSRVC")==12'
    #telehealth is null on a line with no place of service and no modifier, so it is made false before it is negated
    homeEmService = eval(residenceEmCodesCond) & eval(homePlaceCond) & ~F.coalesce(eval(telehealthCond), F.lit(False))

    if (inClaim):
        eachClaim = Window.partitionBy(["DSYSRTKY","CLAIMNO","THRU_DT"])
        lineDF = (lineDF.withColumn("homeEmService", F.when( homeEmService, 1).otherwise(0))
                        .withColumn("homeEmServiceInClaim", F.max(F.col("homeEmService")).over(eachClaim)))
    else:
        lineDF = lineDF.withColumn("homeEmService", F.when( homeEmService, 1).otherwise(0))

    return lineDF

#source: https://www.apaservices.org/practice/reimbursement/health-codes/testing/neuropsychological-testing.pdf
def add_nptesService(lineDF, inClaim=False): #nptes: neuropsychological testing evaluation services

    nptesUntil2018Cond = '((F.col("level1HCPCS_CD").isin([96118, 96119, 96116])) & (F.col("THRU_DT_YEAR")<=2018))'
    nptesSince2019Cond = '((F.col("level1HCPCS_CD").isin([96132, 96133, 96136, 96137, 96138, 96139, 96116, 96121])) & (F.col("THRU_DT_YEAR")>=2019))'
    nptesCond = nptesUntil2018Cond + '|' + nptesSince2019Cond

    if (inClaim):
        eachClaim = Window.partitionBy(["DSYSRTKY","CLAIMNO","THRU_DT"])
        lineDF = (lineDF.withColumn("nptesService", F.when( eval(nptesCond), 1).otherwise(0))
                        .withColumn("nptesServiceInClaim", F.max(F.col("nptesService")).over(eachClaim)))
    else:
        lineDF = lineDF.withColumn("nptesService", F.when( eval(nptesCond), 1).otherwise(0))

    return lineDF

def add_pcpHomeEmService(lineDF, inClaim=False):

    lineDF = add_pcp(lineDF, inClaim=False)
    lineDF = add_homeEmService(lineDF, inClaim=False)

    if (inClaim):
        eachClaim = Window.partitionBy(["DSYSRTKY","CLAIMNO","THRU_DT"])
        lineDF = (lineDF.withColumn("pcpHomeEmService", F.col("pcp")*F.col("homeEmService"))
                        .withColumn("pcpHomeEmServiceInClaim", F.max(F.col("pcpHomeEmService")).over(eachClaim)))
    else:
        lineDF = lineDF.withColumn("pcpHomeEmService", F.col("pcp")*F.col("homeEmService"))

    return lineDF

def add_pcpDomiciliaryEmService(lineDF, inClaim=False):

    lineDF = add_pcp(lineDF, inClaim=False)
    lineDF = add_domiciliaryEmService(lineDF, inClaim=False)

    if (inClaim):
        eachClaim = Window.partitionBy(["DSYSRTKY","CLAIMNO","THRU_DT"])
        lineDF = (lineDF.withColumn("pcpDomiciliaryEmService", F.col("pcp")*F.col("domiciliaryEmService"))
                        .withColumn("pcpDomiciliaryEmServiceInClaim", F.max(F.col("pcpDomiciliaryEmService")).over(eachClaim)))
    else:
        lineDF = lineDF.withColumn("pcpDomiciliaryEmService", F.col("pcp")*F.col("domiciliaryEmService"))

    return lineDF

def add_geriatricOfficeEmService(lineDF, inClaim=False):

    lineDF = add_geriatric(lineDF, inClaim=False)
    lineDF = add_officeEmService(lineDF, inClaim=False)

    if (inClaim):
        eachClaim = Window.partitionBy(["DSYSRTKY","CLAIMNO","THRU_DT"])
        lineDF = (lineDF.withColumn("geriatricOfficeEmService", F.col("geriatric")*F.col("officeEmService"))
                        .withColumn("geriatricOfficeEmServiceInClaim", F.max(F.col("geriatricOfficeEmService")).over(eachClaim)))
    else:
        lineDF = lineDF.withColumn("geriatricOfficeEmService", F.col("geriatric")*F.col("officeEmService"))

    return lineDF

def add_neuropsychiatryOfficeEmService(lineDF, inClaim=False):

    lineDF = add_neuropsychiatry(lineDF, inClaim=False)
    lineDF = add_officeEmService(lineDF, inClaim=False)

    if (inClaim):
        eachClaim = Window.partitionBy(["DSYSRTKY","CLAIMNO","THRU_DT"])
        lineDF = (lineDF.withColumn("neuropsychiatryOfficeEmService", F.col("neuropsychiatry")*F.col("officeEmService"))
                        .withColumn("neuropsychiatryOfficeEmServiceInClaim", F.max(F.col("neuropsychiatryOfficeEmService")).over(eachClaim)))
    else:
        lineDF = lineDF.withColumn("neuropsychiatryOfficeEmService", F.col("neuropsychiatry")*F.col("officeEmService"))

    return lineDF

def add_neuropsychiatryNptesService(lineDF, inClaim=False):
 
    lineDF = add_neuropsychiatry(lineDF, inClaim=False)
    lineDF = add_nptesService(lineDF, inClaim=False)

    if (inClaim):
        eachClaim = Window.partitionBy(["DSYSRTKY","CLAIMNO","THRU_DT"])
        lineDF = (lineDF.withColumn("neuropsychiatryNptesService", F.col("neuropsychiatry")*F.col("nptesService"))
                        .withColumn("neuropsychiatryNptesServiceInClaim", F.max(F.col("neuropsychiatryNptesService")).over(eachClaim)))
    else:
        lineDF = lineDF.withColumn("neuropsychiatryNptesService", F.col("neuropsychiatry")*F.col("nptesService"))

    return lineDF

def filter_claims(lineDF, baseDF):

    #CLAIMNO resets every year, so I need CLAIMNO, DSYSRTKY and THRU_DT to uniquely link base and line files
    lineDF = lineDF.join(baseDF.select(F.col("CLAIMNO"),F.col("DSYSRTKY"),F.col("THRU_DT")),
                         on=["CLAIMNO","DSYSRTKY","THRU_DT"],
                         how="left_semi")

    return lineDF

def add_allowed(lineDF):
    '''A line CMS accepted: line processing indicator (PRCNGIND) A (allowed), R (reprocessed, adjusted) or S (secondary
    payer).
    Source: CCW Technical Guidance: Getting Started with CMS Medicare Administrative Research Files, version 2.9
    (September 2026), section 3.3.4.3, page 43,
    https://www2.ccwdata.org/documents/10280/19002248/ccw-technical-guidance-getting-started-with-cms-medicare-administrative-research-files.pdf'''

    #every other value is a denial (non-covered care, duplicate, Medicare secondary payer cost avoided, ...): CCW
    #codebook, Medicare FFS claims version L, V 1.18, page 238; 2019-2021 at OSC: A 82-84% of the carrier lines, R and
    #S together under 1%
    allowedCond = '(F.col("PRCNGIND").isin(["A","R","S"]))'
     
    lineDF = lineDF.withColumn("allowed", F.when( eval(allowedCond), 1).otherwise(0))

    return lineDF

def add_primaryTaxonomy(lineDF,npiProvidersDF):

    lineDF = lineDF.join(npiProvidersDF.select(F.col("NPI").alias("PRF_NPI"),F.col("primaryTaxonomy")),
                         on=["PRF_NPI"],
                         how="left_outer")

    return lineDF

def get_line_summary(lineDF):

    #the only summary I think I typically need are the inClaim summaries, and those columns now end with InClaim
    #include a few other columns so that I can link the summary to the base 
    lineSummaryDF = lineDF.select("DSYSRTKY", "CLAIMNO", "THRU_DT", lineDF.colRegex("`^[a-zA-Z]+(InClaim)$`")).distinct()

    #the summary will be joined to base, so the InClaim is no longer needed
    namesWithoutInClaim = [re.sub("InClaim","",x) for x in lineSummaryDF.columns]

    lineSummaryDF = lineSummaryDF.toDF(*namesWithoutInClaim)

    return lineSummaryDF


