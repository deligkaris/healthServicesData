'''The library's HCPCS code lists (CPT codes included) against codes/library_hcpcs.csv, the calendar years each code
is in CMS's Physician Fee Schedule relative value files and its status there: a code in no year never matches a line,
and a code deleted on a January 1, or not valid for Medicare, marks the lines of some years only (99201, deleted on
January 1, 2021). scripts/09_hcpcs_codes.py reads the lists off the source and writes the csv from the relative value
files, which stay outside the repo (the AMA's license for CPT): after a change to a code list the test fails until the
script is rerun with them. No Spark.'''
import csv
import importlib.util
import io
import zipfile
from pathlib import Path

import pytest

repoRoot = Path(__file__).parents[2]

#(function, list): (the codes not active, status A, in every year of the files, why that is right); a new one fails
#until reviewed here: a code CMS added is fine, a code that replaced another needs the other matched too
acknowledged = {
    ("<module>", "residenceEmCodesCond"):
        ("99324 99325 99326 99327 99328 99334 99335 99336 99337 99343",
         "the domiciliary E/M codes and home visit 99343, deleted on January 1, 2023 when the two families merged into "
         "99341-99350, all in the condition (see cms/line.py)"),
    ("add_hospitalEmService", "hospitalEmServiceCond"):
        ("G0508 G0509 99251 99252 99253 99254 99255",
         "G0508-G0509, critical care telehealth consultations, added in 2017, replacing none; the inpatient "
         "consultations 99251-99255 have status I every year (not valid for Medicare, which pays the visit under "
         "another code) and 99251 was deleted on January 1, 2023: they mark only lines Medicare does not pay"),
    ("add_nptesService", "nptesSince2019Cond"):
        ("96121 96132 96133 96136 96137 96138 96139", "added on January 1, 2019, replacing 96118-96119, matched until 2018"),
    ("add_nptesService", "nptesUntil2018Cond"):
        ("96118 96119", "deleted on January 1, 2019, replaced by 96132-96139, matched from 2019"),
    ("add_officeEmService", "officeEmServiceCond"):
        ("99201", "deleted on January 1, 2021, replacing none: a new patient visit is 99202-99205 since"),
    ("add_echo", "echoCodes"):
        ("93315 93317", "transesophageal echo for congenital anomalies, status C every year (priced by the contractor): "
                        "payable, with no national price"),
}

#known problems, strict xfails below until the library is fixed: (function, list, code, what is wrong)
knownInNoYear = []

def load_script():
    spec = importlib.util.spec_from_file_location("hcpcs_codes", repoRoot / "scripts" / "09_hcpcs_codes.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module

@pytest.fixture(scope="module")
def script():
    return load_script()

@pytest.fixture(scope="module")
def collected(script):
    return script.collect()

@pytest.fixture(scope="module")
def rows():
    with open(repoRoot / "codes" / "library_hcpcs.csv", newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))

@pytest.fixture(scope="module")
def years(script):
    '''(first, newest) calendar year of the relative value files the csv was written from.'''
    with open(repoRoot / "codes" / "hcpcs_sources.csv", newline="", encoding="utf-8") as f:
        read = [int(row["year"]) for row in csv.DictReader(f)]
    return (min(read), max(read))

def get_rvu(lines):
    '''A relative value zip holding the lines after CMS's notes and column names.'''
    content = io.BytesIO()
    notes = ["2022 National Physician Fee Schedule Relative Value File,,,,", ",,,STATUS,NOT USED FOR,WORK",
             "HCPCS,MOD,DESCRIPTION,CODE,MEDICARE PAYMENT,RVU"]
    with zipfile.ZipFile(content, "w") as archive:
        archive.writestr("PPRRVU22_OCT.csv", "\n".join(notes + lines) + "\n")
        archive.writestr("PPRRVU22_OCT.txt", "the same table at fixed widths")
        archive.writestr("OPPSCAP_OCT.csv", "HCPCS,MOD\n70450,TC\n")
    return content.getvalue()

def test_the_collector_reads_each_form(script):
    source = '''
officeCond = \'\'\'( ((F.col("level1HCPCS_CD")>=99201)&(F.col("level1HCPCS_CD")<=99205)) |
                 F.col("HCPCS_CD").isin(["G0406","G0425"]) )\'\'\'
def add_ct(lineDF):
    ctCond = 'F.col("level1HCPCS_CD").isin([70450,70460])'
    return lineDF.withColumn("ct", F.when(eval(ctCond), 1))
def add_echo(revenueDF):
    echoCodes = ["93304", "93306"]
    return revenueDF.filter(F.col("HCPCS_CD").isin(echoCodes) | (F.col("HCPCS_CD") == "G0508")
                            | F.col("HCPCS_CD").startswith("G04") | F.col("level1HCPCS_CD").between(99281, 99285)
                            | ((F.col("level1HCPCS_CD") > 99290) & (F.col("level1HCPCS_CD") < 99293)))
def add_other(baseDF):
    \'\'\'Not a code list: F.col("HCPCS_CD").isin(["G9999"]).\'\'\'
    return baseDF.filter(F.col("ICD_DGNS_CD1").isin(["I639"]) & (F.col("REV_CNTR") >= 450))
'''
    (entries, unread) = script.collect_source("cms/x.py", source)
    assert sorted(entries) == [
        ("cms/x.py", "<module>", "officeCond", "exact", "G0406"), ("cms/x.py", "<module>", "officeCond", "exact", "G0425"),
        ("cms/x.py", "<module>", "officeCond", "range", "99201-99205"),
        ("cms/x.py", "add_ct", "ctCond", "exact", "70450"), ("cms/x.py", "add_ct", "ctCond", "exact", "70460"),
        ("cms/x.py", "add_echo", "echoCodes", "exact", "93304"), ("cms/x.py", "add_echo", "echoCodes", "exact", "93306"),
        ("cms/x.py", "add_echo", "exact", "exact", "G0508"), ("cms/x.py", "add_echo", "prefix", "prefix", "G04"),
        ("cms/x.py", "add_echo", "range", "range", "99281-99285"), ("cms/x.py", "add_echo", "range", "range", "99291-99292")]
    assert not unread

def test_a_form_not_read_is_reported(script):
    #one end of a range without the other, a list built at run time, a pattern
    source = ('def add_x(df):\n'
              '    return df.filter((F.col("level1HCPCS_CD") >= 99201) | F.col("HCPCS_CD").isin(get_codes())\n'
              '                     | F.col("HCPCS_CD").rlike("^G04"))\n')
    (entries, unread) = script.collect_source("cms/x.py", source)
    assert not entries and len(unread) == 3

def test_the_collector_finds_the_lists_of_the_library(collected):
    found = {(e[1], e[2], e[3], e[4]) for e in collected[0]}
    anchors = {("add_ct", "ctCond", "exact", "70450"), ("add_echo", "echoCodes", "exact", "93306"),
               ("add_hospitalEmService", "hospitalEmServiceCond", "exact", "G0508"),
               ("add_hospitalEmService", "hospitalEmServiceCond", "range", "99221-99223"),
               ("<module>", "residenceEmCodesCond", "range", "99347-99350"),
               ("add_nptesService", "nptesUntil2018Cond", "exact", "96118")}
    assert anchors <= found, f"the collector no longer finds {sorted(anchors - found)}"

def test_no_hcpcs_comparison_is_unread(collected):
    #a code list written in a form scripts/09_hcpcs_codes.py does not read would go unchecked
    assert not collected[1], f"comparisons with an HCPCS column the collector does not read (file, line): {collected[1]}"

def test_reading_a_relative_value_file(script):
    #a code with modifiers takes the status of its row without one; the lines of notes and the other files are left out
    lines = [f"{code},,Description,A,,1.00" for code in range(10000, 10000 + script.fewestCodes)]
    lines += ["70450,TC,Ct head w/o dye,C,,0.00", "70450,,Ct head w/o dye,A,,0.85", "99201,,Office visit,I,,0.00",
              "G0508,26,Crit care telehea,R,,4.00"]
    statuses = script.read_rvu(get_rvu(lines), "RVU22D.zip")
    assert (statuses["70450"], statuses["99201"], statuses["G0508"], statuses["10000"]) == ("A", "I", "R", "A")
    assert "HCPCS" not in statuses and len(statuses) == script.fewestCodes + 3

def get_two_tables(nonQpp, qpp):
    '''A relative value zip of 2026 on: a table for each conversion factor.'''
    content = io.BytesIO()
    names = "HCPCS,MOD,DESCRIPTION,CODE,MEDICARE PAYMENT,RVU"
    with zipfile.ZipFile(content, "w") as archive:
        archive.writestr("PPRRVU2026_Oct_nonQPP.csv", "\n".join([names] + nonQpp) + "\n")
        archive.writestr("PPRRVU2026_Oct_QPP.csv", "\n".join([names] + qpp) + "\n")
    return content.getvalue()

def test_reading_the_two_tables_of_a_year(script):
    #the QPP table leaves out the rows the fee schedule does not pay: 99252 (I), and of 83020 the row without a
    #modifier (X), whose status is still the code's
    paid = [f"{code},,Description,A,,1.00" for code in range(10000, 10000 + script.fewestCodes)]
    paid += ["83020,26,Hemoglobin electrophoresis,A,,0.37"]
    nonQpp = paid + ["83020,,Hemoglobin electrophoresis,X,,0.00", "99252,,Inpatient consultation,I,,0.00"]
    statuses = script.read_rvu(get_two_tables(nonQpp, paid), "rvu26d.zip")
    assert (statuses["83020"], statuses["99252"], statuses["10000"]) == ("X", "I", "A")
    assert len(statuses) == script.fewestCodes + 2
    #a row with one status in a table and another in the other
    with pytest.raises(SystemExit):
        script.read_rvu(get_two_tables(nonQpp, paid[:-1] + ["83020,26,Hemoglobin electrophoresis,R,,0.37"]), "rvu26d.zip")

def test_a_file_laid_out_otherwise_is_refused(script):
    #the status in another column: read as it is, the descriptions would become statuses
    lines = [f"{code},,A,Description,,1.00" for code in range(10000, 10000 + script.fewestCodes)]
    with pytest.raises(SystemExit):
        script.read_rvu(get_rvu(lines), "RVU22D.zip")

def test_the_years_and_status_of_a_code(script):
    table = {"99201": {2019: "A", 2020: "A", 2021: "I", 2022: "I"}, "99202": {y: "A" for y in range(2019, 2023)},
             "99203": {2022: "A"}, "G0406": {2019: "A", 2022: "A"}}
    entries = [("cms/line.py", "add_x", "xCond", "range", "99201-99204"), ("cms/line.py", "add_x", "xCond", "exact", "G0406"),
               ("cms/line.py", "add_x", "xCond", "prefix", "G04")]
    assert [row[3:] for row in script.get_rows(entries, table, 2022)] == [
        ["range 99201-99204", "99201", "2019-", "A 2019-2020;I 2021-"], ["range 99201-99204", "99202", "2019-", "A"],
        ["range 99201-99204", "99203", "2022-", "A"],
        #the end of a range that is in no file
        ["range 99201-99204", "99204", "none", ""],
        ["exact", "G0406", "2019;2022-", "A"], ["prefix G04", "G0406", "2019;2022-", "A"]]

def test_a_changed_list_leaves_the_csv_out_of_date(script):
    entries = [("cms/line.py", "add_x", "xCond", "range", "99201-99205"), ("cms/line.py", "add_x", "xCond", "exact", "G0406")]
    rows = [["cms/line.py", "add_x", "xCond", "range 99201-99205", "99201", "2019-", "A"],
            ["cms/line.py", "add_x", "xCond", "exact", "G0406", "2019-", "A"]]
    assert script.get_uncovered(entries, rows) == ([], [])
    #a code added to the list, a range widened, a code taken out
    added = entries + [("cms/line.py", "add_x", "xCond", "exact", "G0425")]
    assert script.get_uncovered(added, rows) == ([added[-1]], [])
    widened = [("cms/line.py", "add_x", "xCond", "range", "99201-99215"), entries[1]]
    assert script.get_uncovered(widened, rows) == ([widened[0]], [rows[0]])
    assert script.get_uncovered(entries[:1], rows) == ([], [rows[1]])

def test_the_inventory_is_current(script, collected, rows):
    (missing, stale) = script.get_uncovered(collected[0], [[row[c] for c in script.columns] for row in rows])
    assert not missing and not stale, (
        f"codes/library_hcpcs.csv is out of date, rerun python scripts/09_hcpcs_codes.py --rvu FOLDER with the "
        f"relative value files: {len(missing)} lists or codes not in it, eg {missing[:3]}; {len(stale)} rows of "
        f"no list, eg {stale[:3]}")

def test_every_code_is_in_some_year(rows):
    known = {(function, listName, code) for function, listName, code, _ in knownInNoYear}
    inNoYear = [(r["function"], r["list"], r["code"]) for r in rows
                if r["years"] == "none" and (r["function"], r["list"], r["code"]) not in known]
    assert not inNoYear, f"codes in no relative value file (function, list, code): {inNoYear}"

@pytest.mark.parametrize("function, listName, code, reason", knownInNoYear, ids=[k[2] for k in knownInNoYear])
@pytest.mark.xfail(strict=True, reason="a code of the library in no relative value file, see knownInNoYear")
def test_known_codes_in_no_year(rows, function, listName, code, reason):
    assert not [r for r in rows if (r["function"], r["list"], r["code"], r["years"]) == (function, listName, code, "none")], reason

def test_codes_not_active_every_year_are_acknowledged(rows, years):
    always = f"{years[0]}-"
    partial = {}
    for r in rows:
        if r["years"] != "none" and (r["years"] != always or r["status"] != "A"):
            partial.setdefault((r["function"], r["list"]), set()).add(r["code"])
    listed = {k: set(codes.split()) for k, (codes, _) in acknowledged.items()}
    new = {k: sorted(v - listed.get(k, set())) for k, v in partial.items() if v - listed.get(k, set())}
    stale = {k: sorted(v - partial.get(k, set())) for k, v in listed.items() if v - partial.get(k, set())}
    assert not new, (f"codes not active (status A) in every year {years[0]}-{years[1]}, to review and add to "
                     f"acknowledged (function, list): {new}")
    assert not stale, f"acknowledged codes no longer in the list or now active every year, to take out: {stale}"
