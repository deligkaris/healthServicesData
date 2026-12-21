'''Writes codes/library_hcpcs.csv: every HCPCS code (CPT codes included) the library matches claims on, one row each,
with the calendar years it is in CMS's Physician Fee Schedule relative value files and its status there, and
codes/hcpcs_sources.csv, the files that were read. A code deleted on a January 1 matches no line from that year on, as
an ICD-10 code in no fiscal year matches no claim. tests/cms/test_hcpcs_codes.py imports the functions below and
checks the lists against the csv.

Usage: python scripts/09_hcpcs_codes.py --rvu FOLDER

    --rvu   the folder of the relative value files, the RVUyyA.zip to RVUyyD.zip of each calendar year from
            https://www.cms.gov/medicare/payment/fee-schedules/physician/pfs-relative-value-files (the last release
            of each year, D, as CMS names it: rvu16d1.zip, RVU21D-508.zip, rvu26d_0.zip; codes/hcpcs_sources.csv lists
            the ones the csv was written from, 2016-2026, downloaded on 2026-12-21). CMS has them downloaded by hand,
            once the American Medical Association's license for CPT is accepted, and the license does not allow
            passing them on: they stay outside the repo, and the csv carries no description, only the codes the
            library already names.

The csv columns: file, function, list (the variable holding the codes or the condition), match (exact, or range
99221-99223, or prefix G04: one row for each code of the files in the range or with the prefix, and for each end of a
range), code, years (the calendar years the code is in a file of, as ranges, a range left open when it reaches the
newest year read; none for a code in no file) and status (the fee schedule's status of the code, eg A active, I not
valid for Medicare, N not covered; "A 2016-2020;I 2021-" when it changed).

The lists are read off the source with ast, in the forms the library writes them, also inside the condition strings
run with eval:
    - F.col("HCPCS_CD").isin(["G0406", ...]) and F.col("level1HCPCS_CD").isin([70450, ...]), the list written there
      or held by a variable of the file: exact codes (a level 1 code written as a number is 5 digits)
    - (F.col("level1HCPCS_CD")>=99221)&(F.col("level1HCPCS_CD")<=99223) and .between(99221, 99223): a range
    - F.col("HCPCS_CD") == "G0406": an exact code; F.col("HCPCS_CD").startswith("G04"): a prefix
A comparison with an HCPCS column in another form is reported, not skipped (see the test).
'''
import argparse
import ast
import csv
import importlib.util
import io
import os
import re
import textwrap
import zipfile

pathToRepo = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
inventoryPath = os.path.join(pathToRepo, "codes", "library_hcpcs.csv")
sourcesPath = os.path.join(pathToRepo, "codes", "hcpcs_sources.csv")
columns = ["file", "function", "list", "match", "code", "years", "status"]
#a year's file with fewer codes than this is a file read wrongly (each holds over 10,000)
fewestCodes = 5000

def load_library_codes():
    '''scripts/07_library_codes.py, for the functions the two inventories share.'''
    path = os.path.join(pathToRepo, "scripts", "07_library_codes.py")
    spec = importlib.util.spec_from_file_location("library_codes", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module

libraryCodes = load_library_codes()

def get_code(value):
    '''The code as the claims carry it: a level 1 code written as a number is 5 digits.'''
    return str(value).zfill(5) if isinstance(value, int) else value

def get_constants(node):
    '''The codes of a list or tuple of constants, None for anything else.'''
    if isinstance(node, (ast.List, ast.Tuple)) and all(isinstance(e, ast.Constant) for e in node.elts):
        return [get_code(e.value) for e in node.elts]
    return None

def get_bound(node):
    '''(side, code number) of a comparison of an HCPCS column with a number, side "low" for >= and >, "high" for <= and
    <; None for anything else.'''
    if not (isinstance(node, ast.Compare) and len(node.ops) == 1 and libraryCodes.is_hcpcs_column(node.left)
            and isinstance(node.comparators[0], ast.Constant) and isinstance(node.comparators[0].value, int)):
        return None
    value = node.comparators[0].value
    return {ast.GtE: ("low", value), ast.Gt: ("low", value + 1), ast.LtE: ("high", value),
            ast.Lt: ("high", value - 1)}.get(type(node.ops[0]))

def get_matches(tree, lists):
    '''(matches, unread) of an expression: the (list name or "", match, code) it tests an HCPCS column against, match
    "exact", "range" (code "99221-99223") or "prefix", and the comparisons with an HCPCS column in a form not read, as
    text. lists: {name: codes} of the variables holding a list.'''
    (matches, unread, paired) = ([], [], set())
    for node in ast.walk(tree):
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.BitAnd):
            bounds = dict(filter(None, [get_bound(node.left), get_bound(node.right)]))
            if len(bounds) == 2:
                matches.append(("", "range", f"{bounds['low']:05d}-{bounds['high']:05d}"))
                paired |= {id(node.left), id(node.right)}
    for node in ast.walk(tree):
        if isinstance(node, ast.Compare) and id(node) not in paired and any(
                libraryCodes.is_hcpcs_column(n) for n in [node.left, *node.comparators]):
            other = [n for n in [node.left, *node.comparators] if not libraryCodes.is_hcpcs_column(n)]
            if len(node.ops) == 1 and isinstance(node.ops[0], ast.Eq) and isinstance(other[0], ast.Constant):
                matches.append(("", "exact", get_code(other[0].value)))
            else:
                #an end of a range without the other, or a comparison of another kind
                unread.append(ast.unparse(node))
        elif (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
              and libraryCodes.is_hcpcs_column(node.func.value)):
            (name, args) = (node.func.attr, node.args)
            if name == "isin":
                for arg in args:
                    codes = lists.get(arg.id) if isinstance(arg, ast.Name) else get_constants(arg)
                    if codes is None:
                        unread.append(ast.unparse(node))
                    else:
                        matches += [(arg.id if isinstance(arg, ast.Name) else "", "exact", code) for code in codes]
            elif name == "startswith" and args and isinstance(args[0], ast.Constant):
                matches.append(("", "prefix", args[0].value))
            elif name == "between" and len(args) == 2 and all(isinstance(a, ast.Constant) for a in args):
                matches.append(("", "range", f"{get_code(args[0].value)}-{get_code(args[1].value)}"))
            elif name in ("isin", "startswith", "between", "rlike", "like", "contains"):
                unread.append(ast.unparse(node))
    return (matches, unread)

class Collector(ast.NodeVisitor):
    '''The HCPCS codes one file matches on, as entries (file, function, list, match, code), and the comparisons with an
    HCPCS column it could not read, as (file, line, text).'''
    def __init__(self, path, tree):
        (self.path, self.functions, self.targets, self.entries, self.unread) = (path, [], [], [], [])
        #the lists a condition names, eg echoCodes in F.col("HCPCS_CD").isin(echoCodes)
        self.lists = {target.id: get_constants(node.value) for node in ast.walk(tree) if isinstance(node, ast.Assign)
                      for target in node.targets if isinstance(target, ast.Name) and get_constants(node.value)}
        self.docstrings = libraryCodes.get_docstrings(tree)
        self.seen = set()
        self.visit(tree)

    def add(self, tree, line):
        (matches, unread) = get_matches(tree, self.lists)
        function = self.functions[-1] if self.functions else "<module>"
        for (name, match, code) in matches:
            self.entries.append((self.path, function, name or (self.targets[-1] if self.targets else match), match,
                                 code))
        self.unread += [(self.path, line, text) for text in unread]

    def visit_FunctionDef(self, node):
        self.functions.append(node.name)
        self.generic_visit(node)
        self.functions.pop()

    def visit_Assign(self, node):
        self.targets.append(getattr(node.targets[0], "id", ""))
        self.generic_visit(node)
        self.targets.pop()

    def visit_Constant(self, node):
        #a condition written as a string and run with eval
        if isinstance(node.value, str) and "HCPCS" in node.value.upper() and id(node) not in self.docstrings:
            try:
                tree = ast.parse(textwrap.dedent(node.value).strip(), mode="eval")
            except (SyntaxError, ValueError):
                return
            self.add(tree, node.lineno)

    def visit_Compare(self, node):
        self.visit_expression(node)

    def visit_BinOp(self, node):
        self.visit_expression(node)

    def visit_Call(self, node):
        self.visit_expression(node)

    def visit_expression(self, node):
        #the outermost expression is read whole, so that the two ends of a range are met together
        if id(node) not in self.seen:
            self.seen |= {id(n) for n in ast.walk(node)}
            self.add(node, node.lineno)
            for constant in libraryCodes.get_strings(node):
                self.visit_Constant(constant)

def collect_source(path, source):
    '''(entries, unread) of the source of one file.'''
    collector = Collector(path, ast.parse(source))
    return (collector.entries, collector.unread)

def collect():
    '''(entries, unread) of the library: every HCPCS code it matches on, as sorted unique (file, function, list,
    match, code), and the comparisons with an HCPCS column in a form not read, as (file, line, text).'''
    (entries, unread) = (set(), [])
    for path in libraryCodes.libraryFiles:
        with open(os.path.join(pathToRepo, path), encoding="utf-8") as f:
            (found, missed) = collect_source(path, f.read())
        entries.update(found)
        unread += missed
    return (sorted(entries), sorted(set(unread)))

def read_table(rows, name):
    '''{(code, modifier): status} of the rows of a PPRRVU csv.'''
    #the table starts under the row naming its columns, after the lines of notes: HCPCS, MOD, DESCRIPTION, then the
    #status code
    start = next((i for i, row in enumerate(rows) if row and row[0].strip().upper() == "HCPCS"), None)
    if start is None:
        raise SystemExit(f"{name}: no row starting with HCPCS")
    statuses = {}
    for row in rows[start + 1:]:
        if len(row) > 3 and re.fullmatch(r"[0-9A-Z]{5}", row[0].strip()):
            statuses.setdefault((row[0].strip(), row[1].strip()), row[3].strip())
    odd = sorted({s for s in statuses.values() if not re.fullmatch(r"[A-Z]", s)})
    if len({code for code, _ in statuses}) < fewestCodes or odd:
        raise SystemExit(f"{name}: {len(statuses)} rows, statuses not one letter {odd[:5]}: not laid out as expected, "
                         f"its column names are {rows[max(start - 1, 0):start + 1]}")
    return statuses

def read_rvu(content, name):
    '''{code: status} of a relative value zip: the HCPCS and status columns of its PPRRVU csv, the row without a
    modifier when a code has several.'''
    archive = zipfile.ZipFile(io.BytesIO(content))
    members = sorted(m for m in archive.namelist() if re.search(r"(?i)pprrvu[^/]*\.csv$", m))
    if not members:
        raise SystemExit(f"{name}: no PPRRVU csv in {archive.namelist()}")
    #from 2026 a file holds two tables, one for each conversion factor (PPRRVU2026_Oct_QPP.csv for the qualifying
    #participants of an advanced alternative payment model, _nonQPP for the others); the QPP one leaves out the rows
    #the fee schedule does not pay, so the rows are those of both, and a row in both must have one status
    rows = {}
    for member in members:
        table = read_table(list(csv.reader(io.StringIO(archive.read(member).decode("latin-1")))), f"{name} {member}")
        differing = sorted(key for key in table.keys() & rows.keys() if table[key] != rows[key])
        if differing:
            raise SystemExit(f"{name}: {len(differing)} rows with a status in {member} other than in {members[0]}, "
                             f"eg {differing[:5]}")
        rows.update(table)
    withModifier = {code: status for (code, modifier), status in sorted(rows.items(), reverse=True) if modifier}
    return {**withModifier, **{code: status for (code, modifier), status in rows.items() if not modifier}}

def read_folder(folder):
    '''({code: {year: status}}, [(year, file name)]) of the relative value zips of a folder, the year read off the
    name (RVU22D.zip is 2022), a later release of a year over an earlier one.'''
    (table, files) = ({}, [])
    for name in sorted(os.listdir(folder), key=str.upper):
        match = re.match(r"(?i)rvu(\d\d)[a-z]", name)
        if not match or not name.lower().endswith(".zip"):
            continue
        year = 2000 + int(match.group(1))
        with open(os.path.join(folder, name), "rb") as f:
            statuses = read_rvu(f.read(), name)
        for code, status in statuses.items():
            table.setdefault(code, {})[year] = status
        files.append((year, name))
        print(f"{name}: {len(statuses)} codes of {year}")
    if not files:
        raise SystemExit(f"no RVUyyX.zip in {folder}")
    return (table, sorted(files))

def get_status(statuses, newest):
    '''The statuses of a code by year as text: "A" when it never changed, else "A 2016-2020;I 2021-".'''
    if len(set(statuses.values())) < 2:
        return "".join(set(statuses.values()))
    runs = []
    for year in sorted(statuses):
        if runs and runs[-1][0] == statuses[year] and runs[-1][1][-1] == year - 1:
            runs[-1][1].append(year)
        else:
            runs.append((statuses[year], [year]))
    return ";".join(f"{status} {libraryCodes.get_ranges(years, newest)}" for status, years in runs)

def get_codes(entry, table):
    '''The codes an entry covers: its own for an exact one, those of the table in a range (and its two ends) or with
    a prefix.'''
    (_, _, _, match, code) = entry
    if match == "exact":
        return [code]
    if match == "prefix":
        return sorted(c for c in table if c.startswith(code))
    (low, high) = code.split("-")
    return sorted({low, high} | {c for c in table if c.isdigit() and int(low) <= int(c) <= int(high)})

def get_rows(entries, table, newest):
    '''The rows of codes/library_hcpcs.csv.'''
    rows = []
    for entry in entries:
        label = entry[3] if entry[3] == "exact" else f"{entry[3]} {entry[4]}"
        for code in get_codes(entry, table):
            statuses = table.get(code, {})
            rows.append([*entry[:3], label, code, libraryCodes.get_ranges(statuses, newest),
                         get_status(statuses, newest)])
    return rows

def get_uncovered(entries, rows):
    '''(entries with no row, rows of no entry): what a change to a code list leaves out of date in the csv, told
    without the relative value files.'''
    labels = {(*e[:3], e[3] if e[3] == "exact" else f"{e[3]} {e[4]}"): e for e in entries}
    covered = {tuple(r[:4]) for r in rows} | {(*r[:4], r[4]) for r in rows}
    missing = [e for label, e in labels.items() if (label + (e[4],) if e[3] == "exact" else label) not in covered]
    exact = {(*e[:3], "exact", e[4]) for e in entries if e[3] == "exact"}
    stale = [r for r in rows if (tuple(r[:5]) not in exact if r[3] == "exact" else tuple(r[:4]) not in labels)]
    return (missing, stale)

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rvu", required=True)
    args = parser.parse_args()
    (entries, unread) = collect()
    (table, files) = read_folder(args.rvu)
    newest = max(year for year, _ in files)
    rows = get_rows(entries, table, newest)
    for path, header, lines in ((inventoryPath, columns, rows), (sourcesPath, ["year", "file"], files)):
        with open(path, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f, lineterminator="\n")
            writer.writerow(header)
            writer.writerows(lines)
    print(f"{len(rows)} codes of {len({tuple(r[:3]) for r in rows})} lists written to {inventoryPath}, years "
          f"{min(year for year, _ in files)}-{newest}")
    if unread:
        print(f"comparisons with an HCPCS column in a form not read (see tests/cms/test_hcpcs_codes.py): {unread}")

if __name__ == "__main__":
    main()
