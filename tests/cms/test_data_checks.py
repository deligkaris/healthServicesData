'''The helpers of tests/data that need no Spark and no real data: get_fts_row_counts, the reader of CMS's File Transfer
Summaries that test_files.test_rows_match_the_fts checks the parquet files against; get_part_shown, which keeps a small cell
out of the printed metrics; get_hcpcs_years and get_hcpcs_findings, the HCPCS codes of the library against the years
the relative value files list them in (test_cms_values.test_hcpcs_codes_by_year); and that the columns the quote
check of test_external skips are read by no code.'''
import re
from pathlib import Path

from tests.data.checks import get_fts_row_counts, get_part_shown, get_hcpcs_years, get_hcpcs_findings
from tests.data.thresholds import quoteWrappedIgnored

def write(folder, name, text):
    (folder / name).write_text(text, encoding="latin-1")

def test_fts_row_counts_are_read_by_file_and_year(tmp_path):
    write(tmp_path, "hha_claimsk_lds_2019.fts", "File Name: hha_claimsk_lds_2019\nExact File Quantity (Rows): 6,387,400\n")
    write(tmp_path, "car_linek_lds_100_2018.fts", "Exact File Quantity (Rows):   95,948,309\nother line\n")
    #the mbsf's second name part is lds, so its key is the type alone, as the parquet file is mbsf_2017
    write(tmp_path, "mbsf_lds_100_2017.fts", "Exact File Quantity (Rows): 61405844\n")
    write(tmp_path, "ip_claimsk_lds_2020.FTS", "Exact File Quantity (Rows): 7\n")
    assert get_fts_row_counts(tmp_path) == {("hha_claimsk", 2019): 6387400, ("car_linek", 2018): 95948309,
                                            ("mbsf", 2017): 61405844, ("ip_claimsk", 2020): 7}

def test_files_without_a_row_count_or_not_fts_are_left_out(tmp_path):
    write(tmp_path, "snf_claimsj_lds_2015.fts", "File Name: snf_claimsj_lds_2015\nno count here\n")
    write(tmp_path, "snf_claimsj_lds_2015.txt", "Exact File Quantity (Rows): 5\n")
    write(tmp_path, "readme.fts", "Exact File Quantity (Rows): 5\n")
    assert get_fts_row_counts(tmp_path) == {}

def test_a_part_of_a_total_is_masked_when_it_or_the_rest_is_a_small_cell():
    assert [get_part_shown(count, 500) for count in (0, 200, 500)] == [0, 200, 500]
    assert [get_part_shown(count, 500) for count in (1, 10, 490, 499)] == ["masked"] * 4
    #11 and 489 leave 489 and 11
    assert [get_part_shown(count, 500) for count in (11, 489)] == [11, 489]
    assert get_part_shown(0, 5) == "masked" and get_part_shown(0, 0) == 0

def test_hcpcs_years_are_read_by_file():
    rows = [{"file": "cms/line.py", "code": "99201", "years": "2016-2020"},
            {"file": "cms/line.py", "code": "96132", "years": "2019-"},
            {"file": "cms/line.py", "code": "G0406", "years": "2016;2018-"},
            {"file": "cms/revenue.py", "code": "93399", "years": "none"}]
    assert get_hcpcs_years(rows, 2022) == {
        "cms/line.py": {"99201": {2016, 2017, 2018, 2019, 2020}, "96132": {2019, 2020, 2021, 2022},
                        "G0406": {2016, 2018, 2019, 2020, 2021, 2022}},
        "cms/revenue.py": {"93399": set()}}

def test_hcpcs_findings_are_the_absent_and_the_outside():
    codeYears = {"96118": {2016, 2017, 2018}, "96132": {2019, 2020, 2021}, "93315": {2018, 2019, 2020, 2021}}
    counts = {("96118", 2018): 900, ("96118", 2019): 40, ("96132", 2019): 800, ("96132", 2020): 850,
              #a line of 2018 with a code of 2019, a code of no list, a year not loaded, a count of 0
              ("96132", 2018): 3, ("99999", 2019): 7, ("96118", 2021): 5, ("93315", 2019): 0}
    (absent, outside) = get_hcpcs_findings(counts, codeYears, [2018, 2019, 2020])
    #93315 has no line in any loaded year; 96118 of 2020 is not listed, so not absent; 2021 is not loaded
    assert absent == [("93315", 2018), ("93315", 2019), ("93315", 2020)]
    assert outside == {("96118", 2019): 40, ("96132", 2018): 3}

def test_columns_left_out_of_the_quote_check_are_never_read():
    #test_no_quote_wrapped_values skips the columns of quoteWrappedIgnored only because no code reads them: one named
    #anywhere in the library's source would hide a quoted key or value
    repoRoot = Path(__file__).parents[2]
    sources = [repoRoot / "utilities.py", repoRoot / "geocoding.py", *sorted((repoRoot / "cms").glob("*.py"))]
    text = "\n".join(path.read_text(encoding="utf-8") for path in sources if path.exists())
    read = {(source, c) for source, columns in quoteWrappedIgnored.items() for c in columns
            if re.search(rf"\b{re.escape(c)}\b", text)}
    assert not read, f"read by the library, take them out of thresholds.quoteWrappedIgnored: {sorted(read)}"
