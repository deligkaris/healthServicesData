'''The library's ICD-10 code lists against codes/icd10cm.csv and codes/icd10pcs.csv, CMS's valid codes of each fiscal
year: a code in no year never matches a claim, a code of the other system sits in the wrong list, and a code valid in
some years only marks the claims of those years (5A15223, ECMO until FY2018, was the one code of the list until
5A1522F/G/H were added). scripts/07_library_codes.py reads the lists off the source and writes their inventory,
codes/library_codes.csv. Quan2005 is not checked, it is written for WHO ICD-10. A string matched against an HCPCS
column is an HCPCS code, whatever its shape (G0406, J1100 look like ICD-10-CM codes). No Spark.'''
import ast
import csv
import importlib.util
from collections import defaultdict
from pathlib import Path

import pytest

repoRoot = Path(__file__).parents[2]

#the HCRIS worksheet line codes of utilities.get_hcrisDF, shaped like ICD-10 codes
nonIcdStrings = {"S300001", "S200001", "E00A18A"}

#Glasheen 2019's codes that match no ICD-10-CM code, kept as published (see cms/comorbidities.py); the test fails the
#first year CMS adds a code starting with one
glasheenMatchingNothing = {"I64", "J46", "E100", "C87", "C89", "A16"}

#(function, list): (the codes of the list valid in some of the fiscal years only, why that is right); a new one fails
#until reviewed here: a code CMS added is fine, a code that replaced another needs the other in the list too
acknowledged = {
    ("add_ccvPrcdr", "ccPrcdrCodes"):
        ("00H00YZ 00H03YZ 00H04YZ 00H60YZ 00H63YZ 00H64YZ 00P00YZ 00P03YZ 00P04YZ 00P60YZ 00P63YZ 00P64YZ "
         "00W00YZ 00W03YZ 00W04YZ 00W60YZ 00W63YZ 00W64YZ",
         "insertion, removal and revision of other device in brain and ventricle, added in FY2018, replacing none"),
    ("add_ccvPrcdr", "vPrcdrCodes"):
        ("001647B 00164JB 00164KB",
         "percutaneous endoscopic bypass of cerebral ventricle to cisterns, added in FY2018, replacing none"),
    ("add_ecmoPrcdr", "ecmoPrcdrCodes"):
        ("5A15223 5A1522F 5A1522G 5A1522H", "5A15223 until FY2018, replaced in FY2019 by 5A1522F/G/H, all in the list"),
    ("add_ecmoPrcdr", "ecmoPrcdrCodes (+=)"):
        ("5A15A2F 5A15A2G 5A15A2H", "intraoperative ECMO, added in FY2020, see add_ecmoPrcdr"),
    ("add_endoscopyPrcdr", "endoscopyPrcdrCodes"):
        ("0DD18ZX 0DD28ZX 0DD38ZX 0DD48ZX 0DD58ZX 0DD68ZX 0DD78ZX 0DD88ZX 0DD98ZX 0DDA8ZX 0DDB8ZX 0DDC8ZX 0DDE8ZX "
         "0DDF8ZX 0DDG8ZX 0DDH8ZX 0DDK8ZX 0DDL8ZX 0DDM8ZX 0DDN8ZX 0DH00YZ 0DH03YZ 0DH04YZ 0DH07YZ 0DH08YZ 0DH53YZ "
         "0DH54YZ 0DH57YZ 0DH58YZ 0DH63YZ 0DH64YZ 0DH67YZ 0DH68YZ 0DP03YZ 0DP04YZ 0DP07YZ 0DP08YZ 0DP63YZ 0DP64YZ "
         "0DP67YZ 0DP68YZ 0DW03YZ 0DW04YZ 0DW07YZ 0DW08YZ 0DW50YZ 0DW53YZ 0DW54YZ 0DW57YZ 0DW58YZ 0DW63YZ 0DW64YZ "
         "0DW67YZ 0DW68YZ 0DWD3YZ 0DWD4YZ 0DWD7YZ 0DWD8YZ 3E0G4GC",
         "diagnostic extraction, other device and other therapeutic substance codes added in FY2018, replacing none"),
    ("add_nihss", "rlike"): ("R297", "the NIHSS score codes R29.7xx, added in FY2017; claims before carry no score"),
    ("get_acuteNeurologicalFailureCondition", "anfDgnsCodes"):
        ("F53 F531 R402A", "F53 until FY2018, split in FY2019 into F53.1 (puerperal psychosis, in the list) and F53.0 "
                           "(postpartum depression, left out); R40.2A, nontraumatic coma, added in FY2024"),
    ("get_acuteRespiratoryFailureCondition", "arfDgnsCodes"):
        ("R0603", "acute respiratory distress, added in FY2018, replacing none"),
    ("get_codes", "Glasheen2019 diabetesWithoutCC"):
        ("E111", "type 2 diabetes with ketoacidosis, added in FY2018, replacing none"),
}

#known problems, strict xfails below until the library is fixed: (function, list, code, what is wrong)
knownInNoYear = []
knownGaps = []

def load_script():
    spec = importlib.util.spec_from_file_location("library_codes", repoRoot / "scripts" / "07_library_codes.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module

@pytest.fixture(scope="module")
def libraryCodes():
    return load_script()

@pytest.fixture(scope="module")
def collected(libraryCodes):
    return libraryCodes.collect()

@pytest.fixture(scope="module")
def tables(libraryCodes):
    return libraryCodes.get_tables()

def get_in_no_year(libraryCodes, entries, tables):
    '''{(function, list, code): a note on it} of the codes and prefixes matching no valid code of their system.'''
    other = {"cm": "pcs", "pcs": "cm"}
    found = {}
    for entry in entries:
        (_, function, listName, system, match, code) = entry
        if not libraryCodes.get_matched(entry, tables)[0]:
            inOther = any(c == code if match == "exact" else c.startswith(code) for c in tables[other[system]][0])
            found[(function, listName, code)] = f"a {other[system]} code in a {system} list" if inOther else match
    return found

def get_partial(libraryCodes, entries, tables):
    '''{(function, list): codes valid in some of the fiscal years FY2016 to the newest only}.'''
    partial = defaultdict(set)
    for entry in entries:
        years = libraryCodes.get_matched(entry, tables)[0]
        allYears = set(range(libraryCodes.firstYear, tables[entry[3]][2] + 1))
        if years and years != allYears:
            partial[(entry[1], entry[2])].add(entry[5])
    return partial

def test_the_inventory_is_current(libraryCodes, collected, tables):
    rows = [libraryCodes.columns] + libraryCodes.get_rows(collected[0], tables)
    with open(repoRoot / "codes" / "library_codes.csv", newline="", encoding="utf-8") as f:
        saved = list(csv.reader(f))
    (new, gone) = ([r for r in rows if r not in saved], [r for r in saved if r not in rows])
    assert not new and not gone, (f"codes/library_codes.csv is out of date, rerun python scripts/07_library_codes.py: "
                                  f"{len(new)} rows new, eg {new[:3]}; {len(gone)} rows gone, eg {gone[:3]}")

def test_the_collector_finds_each_form(collected):
    found = {(e[1], e[2], e[5]) for e in collected[0]}
    anchors = {("add_ecmoPrcdr", "ecmoPrcdrCodes", "5A15223"), ("add_ecmoPrcdr", "ecmoPrcdrCodes (+=)", "5A15A2F"),
               ("add_ishStrokeDgns", "regexp_extract", "I63"), ("add_rrtPrcdr", "regexp_extract", "5A1D"),
               ("add_nihss", "rlike", "R297"), ("add_parkinsons", "rlike", "G20"),
               ("get_shockCondition", "startswith", "R57"), ("add_pegDgns", "array_contains", "Z931"),
               ("get_codes", "Glasheen2019 cerebrovascular", "I63")}
    assert anchors <= found, f"the collector no longer finds {sorted(anchors - found)}"

def test_hcpcs_codes_are_told_from_icd_by_their_column(libraryCodes):
    #J1100 is an HCPCS code (dexamethasone injection) and an ICD-10-CM code (J11.00, influenza with pneumonia): the
    #column it is matched on tells which
    tree = ast.parse('F.col("HCPCS_CD").isin(["J1100"]) | F.col("ICD_DGNS_CD1").isin(["J1100"]) | '
                     '(F.col("level1HCPCS_CD") == "G0406")', mode="eval")
    hcpcs = libraryCodes.get_hcpcs_strings(tree)
    assert sorted(c.value for c in libraryCodes.get_strings(tree) if id(c) in hcpcs) == ["G0406", "J1100"]

def test_hcpcs_codes_of_condition_strings(libraryCodes):
    #the conditions of cms/line.py are strings run with eval
    condition = '''( ((F.col("level1HCPCS_CD")>=99221)&(F.col("level1HCPCS_CD")<=99223)) |
                     F.col("HCPCS_CD").isin(["G0406","G0425"]) | F.col("PRNCPAL_DGNS_CD").isin(["I639"]) )'''
    assert libraryCodes.get_hcpcs_values(condition) == {"G0406", "G0425"}
    assert libraryCodes.get_hcpcs_values("not code (") == set()

def test_a_prefix_on_an_hcpcs_column_is_not_read_as_icd(libraryCodes):
    collector = libraryCodes.Collector("cms/x.py")
    collector.visit(ast.parse('def add_xDgns(df):\n'
                              '    return df.filter(F.col("HCPCS_CD").startswith("G04") | F.col("ICD_DGNS_CD1").startswith("G04"))'))
    assert [(e[2], e[5]) for e in collector.entries] == [("startswith", "G04")]

def test_no_code_outside_the_lists_read(collected):
    #a code list written in a form scripts/07_library_codes.py does not read would go unchecked
    unread = [u for u in collected[1] if u[2] not in nonIcdStrings]
    assert not unread, f"strings shaped like ICD-10 codes the collector does not read as a list (file, line): {unread}"

def test_every_code_matches_a_valid_code(libraryCodes, collected, tables):
    known = {(function, listName, code) for function, listName, code, _ in knownInNoYear}
    known |= {("get_codes", listName, code) for (_, _, listName, _, _, code) in collected[0]
              if listName.startswith("Glasheen2019") and code in glasheenMatchingNothing}
    inNoYear = {k: v for k, v in get_in_no_year(libraryCodes, collected[0], tables).items() if k not in known}
    assert not inNoYear, f"codes matching no valid code of any fiscal year (function, list, code): {inNoYear}"

@pytest.mark.parametrize("code", sorted(glasheenMatchingNothing))
def test_the_glasheen_codes_known_to_match_nothing_still_do(tables, code):
    matched = sorted(c for c in tables["cm"][0] if c.startswith(code))
    assert not matched, (f"{code} now matches ICD-10-CM codes {matched[:5]}: review cms/comorbidities.py and "
                         f"glasheenMatchingNothing")

@pytest.mark.parametrize("function, listName, code, reason", knownInNoYear, ids=[k[2] for k in knownInNoYear])
@pytest.mark.xfail(strict=True, reason="a code of the library in no fiscal year, see knownInNoYear")
def test_known_codes_in_no_year(libraryCodes, collected, tables, function, listName, code, reason):
    assert (function, listName, code) not in get_in_no_year(libraryCodes, collected[0], tables), reason

def test_partial_year_codes_are_acknowledged(libraryCodes, collected, tables):
    partial = get_partial(libraryCodes, collected[0], tables)
    for (function, listName, code, _) in knownGaps:
        partial[(function, listName)].discard(code)
    partial = {k: v for k, v in partial.items() if v}
    listed = {k: set(codes.split()) for k, (codes, _) in acknowledged.items()}
    new = {k: sorted(v - listed.get(k, set())) for k, v in partial.items() if v - listed.get(k, set())}
    stale = {k: sorted(v - partial.get(k, set())) for k, v in listed.items() if v - partial.get(k, set())}
    assert not new, f"codes valid in some fiscal years only, to review and add to acknowledged (function, list): {new}"
    assert not stale, f"acknowledged codes no longer in the list or now valid every year, to take out: {stale}"

@pytest.mark.parametrize("function, listName, code, reason", knownGaps, ids=[k[2] for k in knownGaps])
@pytest.mark.xfail(strict=True, reason="a list missing the codes that replaced one of its codes, see knownGaps")
def test_known_partial_year_gaps(libraryCodes, collected, tables, function, listName, code, reason):
    assert code not in get_partial(libraryCodes, collected[0], tables).get((function, listName), set()), reason
