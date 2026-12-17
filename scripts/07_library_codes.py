'''Writes codes/library_codes.csv: every ICD-10-CM (diagnosis) and ICD-10-PCS (procedure) code the library matches
claims on, one row each, with the fiscal years it is valid in and its CMS title from codes/icd10cm.csv and
codes/icd10pcs.csv. Every change to a code list then shows in the diff of the csv with its titles.
tests/cms/test_code_lists.py imports the functions below and checks the lists against the code tables.

Usage: python scripts/07_library_codes.py

The csv columns: file, function, list (the variable holding the codes, or the call matching them, or the comorbidity
condition), system (cm or pcs), match (exact, or prefix: every code starting with it), code (a prefix without the X of
the comorbidity lists), years (as in codes/, an open range valid through the newest fiscal year; for a prefix the years
of the codes it matches; none for a code in no year) and title (for a prefix the number of valid codes it matches,
the tables hold no category titles).

The lists are read off the source with ast, in the forms the library writes them:
    - a tuple assigned (or added with +=) to a name ending PrcdrCodes (pcs) or DgnsCodes (cm): exact codes
    - x.startswith("J960"): a prefix
    - regexp_extract(col, r'^I63[\\d]*', 0) and x rlike "R297[0-9][0-9]?" in F.expr text: a prefix, the literal start
      of the regular expression
    - array_contains(col, "Z931"): an exact code
    - cms.comorbidities.get_codes("Glasheen2019"): prefixes (Quan2005 is not checked, it is written for WHO ICD-10)
For the forms with no variable, the system is pcs in a function whose name ends in Prcdr and cm elsewhere.
A string matched against an HCPCS column (F.col("HCPCS_CD").isin([...]), F.col("level1HCPCS_CD") == ..., also in the
condition strings run with eval) is an HCPCS code, not ICD-10, even when shaped like one (G0406): neither read as a
code list nor reported as a code outside them.
'''
import ast
import csv
import importlib.util
import os
import re
import sys
import textwrap

pathToRepo = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
libraryFiles = (sorted(f"cms/{name}" for name in os.listdir(os.path.join(pathToRepo, "cms")) if name.endswith(".py")) +
                ["utilities.py", "geocoding.py", "census.py"])
inventoryPath = os.path.join(pathToRepo, "codes", "library_codes.csv")
columns = ["file", "function", "list", "system", "match", "code", "years", "title"]
#the first fiscal year of ICD-10, October 1 2015
firstYear = 2016
#a diagnosis code: a letter, a digit, then 1 to 5 digits or letters; a procedure code: 7 of the PCS characters (no I
#or O), starting with a section character, with a digit among them. A prefix: the start of either
icdShape = re.compile(r"^(?:[A-Z][0-9][0-9A-Z]{1,5}|(?=[0-9A-HJ-NP-Z]*[0-9])[0-9BCDFGHX][0-9A-HJ-NP-Z]{6})$")
prefixShape = re.compile(r"^(?:[A-Z][0-9][0-9A-Z]{0,5}|(?=[0-9A-HJ-NP-Z]*[0-9])[0-9BCDFGHX][0-9A-HJ-NP-Z]{1,6})$")

def get_sources():
    '''scripts/06_icd10_codes.py's {system: {fiscal year: url}}, without running it.'''
    path = os.path.join(pathToRepo, "scripts", "06_icd10_codes.py")
    spec = importlib.util.spec_from_file_location("icd10_codes", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.sources

def get_years(ranges, newest):
    '''The fiscal years of a years field of codes/, eg "2016-2018;2021-" with newest 2027 -> {2016, 2017, 2018,
    2021, ..., 2027}.'''
    years = set()
    for part in ranges.split(";"):
        (start, dash, end) = part.partition("-")
        years.update(range(int(start), (int(end) if end else newest) + 1 if dash else int(start) + 1))
    return years

def get_tables():
    '''{system: ({code: set of fiscal years}, {code: title}, newest fiscal year)} from codes/.'''
    tables = {}
    for system, urls in get_sources().items():
        newest = max(urls)
        with open(os.path.join(pathToRepo, "codes", f"icd10{system}.csv"), encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
        tables[system] = ({r["code"]: get_years(r["years"], newest) for r in rows},
                          {r["code"]: r["title"] for r in rows}, newest)
    return tables

def get_regex_prefix(regex):
    '''The literal start of a regular expression, the prefix every code it matches starts with: "^I63[\\d]*" -> "I63",
    "G20[0-9]?" -> "G20"; a literal character made optional by the quantifier after it is left out.'''
    literal = re.match(r"\^?([A-Z0-9]*)", regex).group(1)
    rest = regex[len(regex) - len(regex.lstrip("^")) + len(literal):]
    return literal[:-1] if literal and rest[:1] in ("?", "*", "{") else literal

def get_strings(node):
    '''The str constants under node, the literal parts of f-strings included.'''
    return [n for n in ast.walk(node) if isinstance(n, ast.Constant) and isinstance(n.value, str)]

def is_hcpcs_column(node):
    '''Whether node is F.col("...HCPCS...") (or col(...)), a column of HCPCS codes, eg HCPCS_CD or level1HCPCS_CD.'''
    return (isinstance(node, ast.Call) and getattr(node.func, "attr", getattr(node.func, "id", "")) == "col"
            and bool(node.args) and isinstance(node.args[0], ast.Constant) and isinstance(node.args[0].value, str)
            and "HCPCS" in node.args[0].value.upper())

def get_hcpcs_strings(tree):
    '''The ids of the str constants of tree matched against an HCPCS column: the arguments of a method called on one
    (F.col("HCPCS_CD").isin([...]), .startswith(...)) and the other side of a comparison with one.'''
    found = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and is_hcpcs_column(node.func.value):
            found |= {id(c) for arg in node.args for c in get_strings(arg)}
        elif isinstance(node, ast.Compare) and any(is_hcpcs_column(n) for n in [node.left, *node.comparators]):
            found |= {id(c) for n in [node.left, *node.comparators] if not is_hcpcs_column(n) for c in get_strings(n)}
    return found

def get_hcpcs_values(text):
    '''The HCPCS codes of a string that is itself code, eg a condition run with eval: the values get_hcpcs_strings finds
    once it is parsed; none when it does not parse as an expression.'''
    try:
        tree = ast.parse(textwrap.dedent(text).strip(), mode="eval")
    except (SyntaxError, ValueError):
        return set()
    ids = get_hcpcs_strings(tree)
    return {c.value for c in get_strings(tree) if id(c) in ids}

def get_docstrings(tree):
    '''The bare string statements (docstrings and the like), which hold codes only as text.'''
    return {id(n.value) for n in ast.walk(tree)
            if isinstance(n, ast.Expr) and isinstance(n.value, ast.Constant) and isinstance(n.value.value, str)}

class Collector(ast.NodeVisitor):
    '''The code lists of one file, as entries (file, function, list, system, match, code), and the ids of the
    constants they were read from.'''
    def __init__(self, path):
        self.path = path
        self.functions = []
        self.entries = []
        self.used = set()

    def add(self, listName, system, match, code, node, named=False):
        #a call matching something else (eg array_contains(placeTypes, "hospital"), an HCPCS regex) is not a code list;
        #a list named as one (named) is, whatever its strings look like, so a malformed code in it gets checked
        if not named and not (icdShape if match == "exact" else prefixShape).match(code):
            return
        function = self.functions[-1] if self.functions else "<module>"
        self.entries.append((self.path, function, listName, system, match, code))
        self.used.add(id(node))

    def system(self):
        return "pcs" if self.functions and self.functions[-1].endswith("Prcdr") else "cm"

    def visit_FunctionDef(self, node):
        self.functions.append(node.name)
        self.generic_visit(node)
        self.functions.pop()

    def visit_list_assignment(self, target, value, added):
        name = getattr(target, "id", "")
        system = "pcs" if name.endswith("PrcdrCodes") else "cm" if name.endswith("DgnsCodes") else None
        if system:
            for constant in get_strings(value):
                self.add(f"{name} (+=)" if added else name, system, "exact", constant.value, constant, named=True)

    def visit_Assign(self, node):
        for target in node.targets:
            self.visit_list_assignment(target, node.value, added=False)
        self.generic_visit(node)

    def visit_AugAssign(self, node):
        self.visit_list_assignment(node.target, node.value, added=True)
        self.generic_visit(node)

    def visit_Call(self, node):
        name = getattr(node.func, "attr", getattr(node.func, "id", ""))
        args = node.args
        #a call on an HCPCS column (the receiver of startswith, the first argument of a function) matches HCPCS codes
        column = node.func.value if isinstance(node.func, ast.Attribute) and name == "startswith" else (args or [None])[0]
        if is_hcpcs_column(column):
            self.generic_visit(node)
            return
        if name == "startswith" and args and isinstance(args[0], ast.Constant):
            self.add("startswith", self.system(), "prefix", args[0].value, args[0])
        elif name == "regexp_extract" and len(args) > 1 and isinstance(args[1], ast.Constant):
            self.add("regexp_extract", self.system(), "prefix", get_regex_prefix(args[1].value), args[1])
        elif name == "array_contains" and len(args) > 1 and isinstance(args[1], ast.Constant):
            self.add("array_contains", self.system(), "exact", args[1].value, args[1])
        elif name == "expr":
            for constant in get_strings(node):
                for regex in re.findall(r'rlike "([^"{}]+)"', constant.value):
                    self.add("rlike", self.system(), "prefix", get_regex_prefix(regex), constant)
        self.generic_visit(node)

def get_comorbidity_codes(method):
    '''{condition: prefixes} of cms.comorbidities.get_codes(method), the X of "any continuation" taken off.'''
    sys.path.insert(0, pathToRepo)
    from cms.comorbidities import get_codes
    return {condition: sorted({code.rstrip("X") for code in codes}) for condition, codes in get_codes(method).items()}

def collect():
    '''(entries, uncollected): every code the library matches, as sorted unique (file, function, list, system, match,
    code), and the str constants outside them that look like an ICD-10 code, as (file, line, value).'''
    (entries, uncollected) = (set(), [])
    comorbidityCodes = {code for method in ("Glasheen2019", "Quan2005")
                        for codes in get_comorbidity_codes(method).values() for code in codes}
    for path in libraryFiles:
        with open(os.path.join(pathToRepo, path), encoding="utf-8") as f:
            tree = ast.parse(f.read())
        collector = Collector(path)
        collector.visit(tree)
        entries.update(collector.entries)
        skipped = collector.used | get_docstrings(tree) | get_hcpcs_strings(tree)
        for constant in get_strings(tree):
            if id(constant) in skipped:
                continue
            #a whole string shaped like a code, or a quoted code inside a longer one (eg Spark SQL text), less the HCPCS
            #codes of a condition string run with eval
            hcpcs = get_hcpcs_values(constant.value) if len(constant.value) > 7 else set()
            tokens = [constant.value] + re.findall(r"""['"]([0-9A-Z]{3,7})['"]""", constant.value)
            for token in [t for t in tokens if t not in hcpcs]:
                comorbidity = path == "cms/comorbidities.py" and token.rstrip("X") in comorbidityCodes
                if icdShape.match(token) and not comorbidity:
                    uncollected.append((path, constant.lineno, token))
    for condition, codes in get_comorbidity_codes("Glasheen2019").items():
        entries.update(("cms/comorbidities.py", "get_codes", f"Glasheen2019 {condition}", "cm", "prefix", code)
                       for code in codes)
    return sorted(entries), sorted(set(uncollected))

def get_ranges(years, newest):
    '''The years as the codes/ tables write them, a range reaching newest left open; "none" for no year.'''
    ranges = []
    for year in sorted(years):
        if ranges and year == ranges[-1][1] + 1:
            ranges[-1][1] = year
        else:
            ranges.append([year, year])
    return ";".join(f"{a}-" if b == newest else f"{a}-{b}" if a != b else f"{a}" for a, b in ranges) or "none"

def get_matched(entry, tables):
    '''(the fiscal years the entry covers, the codes it matches): an exact code's own years, a prefix's union of the
    years of the codes starting with it.'''
    (_, _, _, system, match, code) = entry
    (years, _, _) = tables[system]
    if match == "exact":
        return set(years.get(code, ())), [code] if code in years else []
    matched = [c for c in years if c.startswith(code)]
    return set().union(*[years[c] for c in matched]), matched

def get_rows(entries, tables):
    '''The rows of codes/library_codes.csv.'''
    rows = []
    for entry in entries:
        (years, matched) = get_matched(entry, tables)
        (_, titles, newest) = tables[entry[3]]
        title = titles.get(entry[5], "") if entry[4] == "exact" else f"{len(matched)} codes"
        rows.append([*entry[:6], get_ranges(years, newest), title])
    return rows

def main():
    (entries, uncollected) = collect()
    rows = get_rows(entries, get_tables())
    with open(inventoryPath, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(columns)
        writer.writerows(rows)
    print(f"{len(rows)} codes of {len({r[:3] for r in map(tuple, rows)})} lists written to {inventoryPath}")
    if uncollected:
        print(f"strings shaped like ICD-10 codes outside the lists read (see tests/cms/test_code_lists.py): "
              f"{uncollected}")

if __name__ == "__main__":
    main()
