'''references/, the public documents the library's definitions rest on, against its list references/sources.csv:
every url the code cites is listed, the index references/README.md is current, no document is in git (documents/ and
text/ stay on the machine scripts/08_references.py ran on), and the files that are on this machine are the ones
references/manifest.csv records, each with its text and its pages marked; on a clone with no document those checks
have nothing to check. Nothing here downloads. No Spark.'''
import hashlib
import importlib.util
import io
import subprocess
import zipfile
from pathlib import Path

import pytest

repoRoot = Path(__file__).parents[2]
references = repoRoot / "references"

def load_script():
    spec = importlib.util.spec_from_file_location("references", repoRoot / "scripts" / "08_references.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module

@pytest.fixture(scope="module")
def script():
    return load_script()

@pytest.fixture(scope="module")
def sources(script):
    return script.read_sources()

@pytest.fixture(scope="module")
def manifest(script):
    return script.read_manifest()

def test_every_cited_url_is_listed(script, sources):
    listed = {script.get_key(url) for source in sources for url in [source["url"]] + source["also"].split()}
    unlisted = {key: sorted(where) for key, where in script.get_citations().items() if key not in listed}
    assert not unlisted, f"add to references/sources.csv, then python scripts/08_references.py: {unlisted}"

def get_on_disk(manifest, column):
    '''The manifest rows whose file (or text) is on this machine.'''
    return [row for row in manifest.values() if row[column] and (references / row[column]).is_file()]

def test_the_files_on_disk_are_those_of_the_manifest(manifest):
    recorded = {row[column] for row in manifest.values() for column in ("file", "text") if row[column]}
    onDisk = {path.relative_to(references).as_posix() for folder in ("documents", "text")
              for path in (references / folder).rglob("*") if path.is_file() and path.name != ".DS_Store"}
    assert onDisk <= recorded, f"files no manifest row names: {sorted(onDisk - recorded)}"
    changed = [row["id"] for row in get_on_disk(manifest, "file")
               if hashlib.sha256((references / row["file"]).read_bytes()).hexdigest() != row["sha256"]]
    assert not changed, f"not the files that were downloaded: {changed}"

def test_every_downloaded_source_has_its_text(manifest):
    #the text is what gets searched; the old Office formats are the ones with none read
    assert all(row["text"] for row in manifest.values())
    partial = [row["id"] for row in get_on_disk(manifest, "file") if not (references / row["text"]).is_file()]
    empty = [row["id"] for row in get_on_disk(manifest, "text")
             if not (references / row["text"]).read_text(encoding="utf-8").strip()]
    assert not partial and not empty, f"a file without its text {partial}, an empty text {empty}"

def test_each_page_of_a_pdf_is_marked(manifest):
    #the docstrings cite pages
    for row in get_on_disk(manifest, "text"):
        if row["file"].endswith(".pdf"):
            text = (references / row["text"]).read_text(encoding="utf-8")
            assert text.count("\n===== page ") + text.startswith("===== page ") == int(row["pages"]), row["id"]

def test_a_cited_passage_is_on_its_page(manifest):
    #line.add_cardiology cites provider specialty C3 on pages 42-43 of chapter 26 as of Rev. 14466; a later
    #revision may move it, the page is then corrected here and in the docstring
    path = references / manifest["cms-clm104c26"]["text"]
    if not path.is_file():
        pytest.skip("the documents are not on this machine, python scripts/08_references.py downloads them")
    page = path.read_text(encoding="utf-8").split("===== page 43 =====")[1].split("===== page 44 =====")[0]
    assert "Interventional Cardiology" in page

def test_a_source_is_on_disk_with_both_its_file_and_its_text(script, tmp_path, monkeypatch):
    #a new clone has the manifest and no document: the script then downloads them again
    monkeypatch.setattr(script, "pathToReferences", str(tmp_path))
    row = {"file": "documents/cms/a.pdf", "text": "text/cms/a.txt"}
    assert not script.is_on_disk(row)
    for name in row.values():
        (tmp_path / name).parent.mkdir(parents=True)
        (tmp_path / name).write_text("x", encoding="utf-8")
    assert script.is_on_disk(row)
    (tmp_path / row["text"]).unlink()
    assert not script.is_on_disk(row)

def test_only_the_licenses_that_allow_it_are_downloaded(script, sources, manifest):
    license = {source["id"]: source["license"] for source in sources}
    assert all(license[i] in script.downloaded for i in manifest)

def test_no_document_is_in_git():
    #the repo carries the list, the manifest and the index; the documents and their text stay out
    ignored = (repoRoot / ".gitignore").read_text(encoding="utf-8").split()
    assert {"references/documents/", "references/text/"} <= set(ignored)
    #a copy of the repo without .git (tests/mutation.py) or a job without git (OSC) has nothing tracked to check
    try:
        tracked = subprocess.run(["git", "-C", str(repoRoot), "ls-files", "references"], capture_output=True, text=True,
                                 check=True, timeout=60).stdout.split("\n")
    except (OSError, subprocess.SubprocessError):
        tracked = []
    assert not [name for name in tracked if name.startswith(("references/documents/", "references/text/"))]

def test_no_file_is_over_the_size_kept(script):
    large = [path.name for path in references.rglob("*") if path.is_file() and path.stat().st_size > script.largestFile]
    assert not large

def test_the_index_is_current(script, sources, manifest):
    current = script.get_readme(sources, manifest, script.get_citations())
    assert (references / "README.md").read_text(encoding="utf-8") == current, (
        "references/README.md is out of date, rerun python scripts/08_references.py --index")

@pytest.mark.parametrize("a, b", [
    ("https://www.cms.gov/Regulations-and-Guidance/Guidance/Transmittals/downloads/R29SOMA.pdf",
     "https://www.cms.gov/regulations-and-guidance/guidance/transmittals/downloads/r29soma.pdf"),
    ("https://www.huduser.gov/portal/datasets/usps_crosswalk.html#data",
     "https://www.huduser.gov/portal/datasets/usps_crosswalk.html"),
    ("https://taxonomy.nucc.org/", "https://taxonomy.nucc.org"),
    ("https://www.cms.gov/mac-info.", "https://www.cms.gov/mac-info"),
])
def test_two_citations_of_a_page_share_a_key(script, a, b):
    assert script.get_key(a) == script.get_key(b)

def test_a_query_tells_two_pages_apart(script):
    assert script.get_key("https://taxonomy.nucc.org/?searchTerm=283X00000X") != script.get_key(
        "https://taxonomy.nucc.org/?searchTerm=282NC0060X")

def test_a_citation_is_placed_in_its_function(script, tmp_path):
    (tmp_path / "cms").mkdir()
    (tmp_path / "cms" / "line.py").write_text(
        "#notes: https://example.org/notes\n"
        "def add_x(df):\n"
        "    '''Source: https://example.org/Manual.pdf, page 3.'''\n"
        "    def inner():\n"
        "        return 'https://example.org/inner'\n"
        "    return df\n", encoding="utf-8")
    (tmp_path / "README.md").write_text("see https://example.org/manual.pdf.\n", encoding="utf-8")
    (tmp_path / "references").mkdir()
    (tmp_path / "references" / "README.md").write_text("https://example.org/not-code\n", encoding="utf-8")
    assert script.get_citations(tmp_path) == {
        "https://example.org/notes": {("cms/line.py", "")},
        "https://example.org/manual.pdf": {("cms/line.py", "add_x"), ("README.md", "")},
        "https://example.org/inner": {("cms/line.py", "inner")}}

def test_the_kind_of_file_is_read_from_its_content(script):
    assert script.get_extension("https://example.org/download?id=1", b"%PDF-1.7 ...") == "pdf"
    #a workbook is a zip, told by its members whatever the name of the link
    (book, plain) = (io.BytesIO(), io.BytesIO())
    with zipfile.ZipFile(book, "w") as archive:
        archive.writestr("xl/workbook.xml", "<workbook/>")
    with zipfile.ZipFile(plain, "w") as archive:
        archive.writestr("readme.txt", "a list")
    assert script.get_extension("https://example.org/files/1?filename=codes_v0.1", book.getvalue()) == "xlsx"
    assert script.get_extension("https://example.org/files.xlsx", plain.getvalue()) == "zip"
    assert script.get_extension("https://example.org/page", b"\n\n<!DOCTYPE html><html>") == "html"
    #a site's "not found" page under the name of a pdf
    with pytest.raises(script.Unavailable):
        script.get_extension("https://example.org/manual.pdf", b"<html><body>Page not found")

def test_the_text_of_a_page_leaves_out_its_scripts(script):
    text = script.clean(script.get_html_text(
        b"<html><head><style>p {color: red}</style><script>var hidden = 1</script></head>"
        b"<body><h1>HOSP_TEACH</h1><table><tr><td>0</td><td>Nonteaching</td></tr></table></body></html>"))
    assert "HOSP_TEACH" in text and "0\tNonteaching" in text and "hidden" not in text and "color" not in text

def test_the_cells_of_a_workbook(script):
    namespace = 'xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"'
    content = io.BytesIO()
    with zipfile.ZipFile(content, "w") as archive:
        archive.writestr("xl/sharedStrings.xml", f"<sst {namespace}><si><t>variable</t></si><si><t>label</t></si>"
                                                 f"<si><r><t>ACS_</t></r><r><t>TOT_POP</t></r></si></sst>")
        archive.writestr("xl/worksheets/sheet1.xml",
                         f'<worksheet {namespace}><sheetData><row><c t="s"><v>0</v></c><c t="s"><v>1</v></c></row>'
                         f'<row><c t="s"><v>2</v></c><c><v>2020</v></c></row></sheetData></worksheet>')
    assert script.get_xlsx_text(content.getvalue()) == "===== sheet 1 =====\nvariable\tlabel\nACS_TOT_POP\t2020"

def test_the_members_of_a_zip(script):
    content = io.BytesIO()
    with zipfile.ZipFile(content, "w") as archive:
        archive.writestr("b/readme.txt", "second")
        archive.writestr("a.csv", "first")
        archive.writestr("data.bin", b"\x00\x01")
        #the same list as a workbook, left out
        archive.writestr("A.xlsx", b"PK not read")
    assert script.get_zip_text(content.getvalue()) == (
        "===== member a.csv =====\nfirst\n===== member b/readme.txt =====\nsecond\n===== member data.bin =====\n", 0)

def test_the_padding_of_a_page_is_dropped(script):
    assert script.clean("  Chapter 26   \r\n\n\n\n\n  10.8.2      \n") == "  Chapter 26\n\n  10.8.2\n"

def test_the_revision_of_a_manual(script):
    assert script.get_revision("Chapter 26\nTable of Contents\n(Rev. 14466; Issued: 05-27-26)\n") == (
        "Rev. 14466; Issued: 05-27-26")
    assert script.get_revision("MLN Matters SE20011") == ""

def test_the_day_a_server_gives(script):
    assert script.get_date("Mon, 02 Nov 2026 16:16:00 GMT") == "2026-11-02"
    #no date, one that is not a date, and the first day of 1970 some servers answer for none
    assert [script.get_date(header) for header in (None, "0", "Thu, 01 Jan 1970 00:00:00 GMT")] == ["", "", ""]

def test_the_page_of_a_web_archive(script):
    archive = (b'From: <Saved by Blink>\r\nMIME-Version: 1.0\r\nContent-Type: multipart/related; type="text/html"; '
               b'boundary="----B"\r\n\r\n------B\r\nContent-Type: text/html\r\n'
               b'Content-Transfer-Encoding: quoted-printable\r\n\r\n<html><body>res=5Fratio =3D residential</body></html>'
               b'\r\n------B\r\nContent-Type: image/png\r\nContent-Transfer-Encoding: base64\r\n\r\niVBORw0KGgo=\r\n'
               b'------B--\r\n')
    assert script.get_page(archive).strip() == b"<html><body>res_ratio = residential</body></html>"
    assert script.get_page(b"%PDF-1.7 a pdf") == b"%PDF-1.7 a pdf"
