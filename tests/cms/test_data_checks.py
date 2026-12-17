'''The helpers of tests/data that need no Spark and no real data: get_fts_row_counts, the reader of CMS's File Transfer
Summaries that test_files.test_rows_match_the_fts checks the parquet files against.'''
from tests.data.checks import get_fts_row_counts

def write(folder, name, text):
    (folder / name).write_text(text, encoding="latin-1")

def test_fts_row_counts_are_read_by_file_and_year(tmp_path):
    write(tmp_path, "hha_claimsk_lds_2019.fts", "File Name: hha_claimsk_lds_2019\nExact File Quantity (Rows): 6,387,400\n")
    write(tmp_path, "car_linek_lds_100_2018.fts", "Exact File Quantity (Rows):   95,948,309\nother line\n")
    #the mbsf's second name part is lds, so its key is the type alone, as the parquet file is mbsf_2017
    write(tmp_path, "mbsf_lds_100_2017.fts", "Exact File Quantity (Rows): 61405844\n")
    assert get_fts_row_counts(tmp_path) == {("hha_claimsk", 2019): 6387400, ("car_linek", 2018): 95948309,
                                            ("mbsf", 2017): 61405844}

def test_files_without_a_row_count_or_not_fts_are_left_out(tmp_path):
    write(tmp_path, "snf_claimsj_lds_2015.fts", "File Name: snf_claimsj_lds_2015\nno count here\n")
    write(tmp_path, "snf_claimsj_lds_2015.txt", "Exact File Quantity (Rows): 5\n")
    write(tmp_path, "readme.fts", "Exact File Quantity (Rows): 5\n")
    assert get_fts_row_counts(tmp_path) == {}
