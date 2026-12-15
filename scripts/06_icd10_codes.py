'''Writes codes/icd10cm.csv and codes/icd10pcs.csv: every valid ICD-10-CM (diagnosis) and ICD-10-PCS (procedure) code
of the fiscal years below, with the fiscal years it was valid in and its long title, from CMS's order files (public
domain, no beneficiary data). A fiscal year runs from October 1 of the year before, eg FY2019 is the discharges of
October 1 2018 to September 30 2019.

Usage: python scripts/06_icd10_codes.py [--out FOLDER]

    --out   where the two csv files are written (default codes/ in the repo)

The csv columns: code as the claims carry it (no dot, eg A150, 5A15223); years, the fiscal years it was a valid code,
as ranges (2016-2018, 2016-2018;2021-2023), a range left open (2016-, 2019-) when the code is valid in the newest
fiscal year of the table, the last year of sources below (printed when the script runs); title, its long title in the
last of those years. Headers of the order files (categories and PCS tables, which no claim carries) are left out.

One file per fiscal year, CMS's October release: a code added by an April 1 update shows from the next fiscal year.
Each October add the new fiscal year's urls below (from https://www.cms.gov/medicare/coding-billing/icd-10-codes) and
rerun: with the open ranges, the diff of the csv files is what CMS changed that year (the codes added, the ranges
closed on the codes it removed, the titles it reworded).
'''
import argparse
import csv
import io
import os
import re
import urllib.request
import zipfile

pathToRepo = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
downloads = "https://www.cms.gov/Medicare/Coding/ICD10/Downloads"
sources = {"cm": {2016: f"{downloads}/2016-Code-Descriptions-in-Tabular-Order.zip",
                  2017: f"{downloads}/2017-ICD10-Code-Descriptions.zip",
                  2018: f"{downloads}/2018-ICD-10-Code-Descriptions.zip",
                  2019: f"{downloads}/2019-ICD-10-CM-Code-Descriptions.zip",
                  2020: f"{downloads}/2020-ICD-10-CM-Codes.zip",
                  **{fy: f"https://www.cms.gov/files/zip/{fy}-code-descriptions-tabular-order.zip"
                     for fy in range(2021, 2028)}},
           "pcs": {2016: f"{downloads}/2016-PCS-Long-Abbrev-Titles.zip",
                   2017: f"{downloads}/2017-PCS-Long-Abbrev-Titles.zip",
                   2018: f"{downloads}/2018-ICD-10-PCS-Order-File.zip",
                   2019: f"{downloads}/2019-ICD-10-PCS-Order-File.zip",
                   2020: "https://www.cms.gov/medicare/coding/icd10/downloads/2020-icd-10-pcs-order.zip",
                   **{fy: f"https://www.cms.gov/files/zip/{fy}-icd-10-pcs-order-file-long-and-abbreviated-titles.zip"
                      for fy in range(2021, 2027)}}}
#a year with fewer valid codes than this is a file read wrongly (FY2016 has about 69,000 CM and 72,000 PCS codes)
fewestCodes = 60000

def get_order_file(system, fy, url):
    '''The lines of the year's order file, the one icd10cm_order_FY.txt or icd10pcs_order_FY.txt in the zip at url
    (in a subfolder in some years; the addenda files are left out).'''
    request = urllib.request.Request(url, headers={"User-Agent": "healthServicesData"})
    with urllib.request.urlopen(request, timeout=300) as response:
        archive = zipfile.ZipFile(io.BytesIO(response.read()))
    names = [n for n in archive.namelist() if re.fullmatch(rf"icd10{system}_order_{fy}\.txt", n.rsplit("/", 1)[-1])]
    if len(names) != 1:
        raise SystemExit(f"{url}: expected one icd10{system}_order_{fy}.txt, found {names} in {archive.namelist()}")
    return archive.read(names[0]).decode("latin-1").splitlines()

def get_codes(lines):
    '''{code: long title} of the valid codes of an order file: the code in columns 7-13, the flag in column 15 (1 a
    valid code, 0 a header), the long title from column 78 (CMS's order file documentation).'''
    codes = {}
    for line in lines:
        if len(line) > 14 and line[14] == "1":
            codes[line[6:13].strip()] = line[77:].strip()
    return codes

def get_ranges(years, newest):
    '''The sorted years as ranges, a range reaching newest left open, eg [2016, 2017, 2018, 2021] -> "2016-2018;2021"
    and, with newest 2027, [2016, ..., 2027] -> "2016-".'''
    ranges = []
    for year in sorted(years):
        if ranges and year == ranges[-1][1] + 1:
            ranges[-1][1] = year
        else:
            ranges.append([year, year])
    return ";".join(f"{a}-" if b == newest else f"{a}-{b}" if a != b else f"{a}" for a, b in ranges)

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", default=os.path.join(pathToRepo, "codes"))
    args = parser.parse_args()
    os.makedirs(args.out, exist_ok=True)
    for system, urls in sources.items():
        (years, titles, previous) = ({}, {}, None)
        for fy in sorted(urls):
            codes = get_codes(get_order_file(system, fy, urls[fy]))
            if len(codes) < fewestCodes:
                raise SystemExit(f"{system} FY{fy}: {len(codes)} valid codes, fewer than {fewestCodes}: {urls[fy]}")
            for code, title in codes.items():
                years.setdefault(code, set()).add(fy)
                titles[code] = title
            if previous is None:
                print(f"{system} FY{fy}: {len(codes)} valid codes")
            else:
                print(f"{system} FY{fy}: {len(codes)} valid codes, {len(set(codes) - previous)} added, "
                      f"{len(previous - set(codes))} removed")
            previous = set(codes)
        path = os.path.join(args.out, f"icd10{system}.csv")
        with open(path, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f, lineterminator="\n")
            writer.writerow(["code", "years", "title"])
            writer.writerows([code, get_ranges(years[code], max(urls)), titles[code]] for code in sorted(years))
        print(f"{len(years)} {system} codes of FY{min(urls)}-FY{max(urls)} written to {path}, an open range (2016-) "
              f"meaning valid through FY{max(urls)}")

#tests/cms/test_code_lists.py imports sources (the newest fiscal year of each table) without downloading anything
if __name__ == "__main__":
    main()
