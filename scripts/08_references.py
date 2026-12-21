'''Builds references/: the public documents the library's definitions rest on (CMS manuals, codebooks, measure
specifications, reporting guidelines, dataset documentation), each as published and as plain text to search, from the
list references/sources.csv (no beneficiary data).

Usage: python scripts/08_references.py [--update [ID ...]] [--add ID FILE] [--index]

    (no option)  downloads the sources not yet in references/manifest.csv, and those in it whose file or text is not
                 on this machine (a new clone has none), saying which are no longer the file the manifest records
    --add        takes the source ID from FILE, saved by hand with a browser, for a site that refuses the script (of a
                 page saved as a web archive, .mhtml, the page alone is kept)
    --update     downloads again all the sources, or the ones named, and prints those that changed (the text before
                 is overwritten: copy it first to see what the publisher changed)
    --index      no download: rewrites references/README.md, after a citation was added to or removed from the code

references/sources.csv, written by hand, one row per source: id (the file name), group (the subfolder), title,
publisher, url, license, also (other urls of the same source the code cites, space separated), note. The license
decides what is downloaded: public-domain (a work of the US government) and cc-by are, link (copyrighted, or a
dataset page, an API, a video) is listed only. Every url in the code must be in sources.csv
(tests/cms/test_references.py).

Written by this script: references/documents/<group>/<id>.<pdf|html|...>, the file as published;
references/text/<group>/<id>.txt, its text, a "===== page N =====" line before each page of a pdf;
references/manifest.csv, what was downloaded (revision as printed on the document, the server's last modified date,
the date fetched, size, pages, sha256); references/README.md, the index, with the functions that cite each source.
No document is in git, as file or as text: documents/ and text/ are in .gitignore and stay on the machine that ran
the script, the repo carries the list, the manifest and the index.

Needs Ghostscript (gs) for the text of the pdf files.
'''
import argparse
import ast
import csv
import datetime
import email
import email.utils
import hashlib
import html.parser
import io
import json
import os
import re
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
import xml.etree.ElementTree as ElementTree
import zipfile

pathToRepo = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
pathToReferences = os.path.join(pathToRepo, "references")
sourceColumns = ["id", "group", "title", "publisher", "url", "license", "also", "note"]
manifestColumns = ["id", "revision", "last_modified", "fetched", "bytes", "pages", "sha256", "file", "text",
                   "extracted_with"]
downloaded = ("public-domain", "cc-by")
licenses = downloaded + ("link",)
#GitHub warns above 50 MB a file and refuses above 100 MB
largestFile = 50 * 1024 * 1024
#the most a zip may hold once inflated, the files are not ours
largestInflated = 400 * 1024 * 1024
#cms.gov refuses python's default agent; a site that refuses this one too is not pressed, its documents are saved
#by hand and taken with --add
userAgent = "reference-library/1.0"
#the sites that refuse it (403, or an empty page), not asked again
byHand = ("www.ahrq.gov", "www.hhs.gov", "www.huduser.gov", "doi.org", "academic.oup.com")

class Unavailable(Exception):
    '''A source that could not be downloaded or read.'''
#the folders of the repo that hold no code of ours
notScanned = {".git", "references", "htmlcov", "__pycache__", ".claude", ".pytest_cache"}
#the urls of the test are examples, those of this script the gateway it asks
notCitations = {"tests/cms/test_references.py", "scripts/08_references.py"}
urlPattern = re.compile(r"https?://[^\s)'\"<>,\]]+")

def get_key(url):
    '''The url as two citations of the same page compare equal: lower case, no fragment, no trailing punctuation.'''
    #cms.gov serves the same file whatever the case of the path, and the code cites it in several
    return url.split("#")[0].rstrip(".;:/?").lower()

def read_sources():
    '''The rows of references/sources.csv, checked.'''
    with open(os.path.join(pathToReferences, "sources.csv"), newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        if reader.fieldnames != sourceColumns:
            raise SystemExit(f"sources.csv: columns {reader.fieldnames}, expected {sourceColumns}")
        sources = list(reader)
    (ids, keys) = (set(), {})
    for source in sources:
        if not re.fullmatch(r"[a-z0-9]+(-[a-z0-9]+)*", source["id"]) or source["id"] in ids:
            raise SystemExit(f"sources.csv: id {source['id']!r} is repeated or not lower case words joined by -")
        if not re.fullmatch(r"[a-z]+", source["group"]) or source["license"] not in licenses:
            raise SystemExit(f"sources.csv: {source['id']}: group {source['group']!r}, license {source['license']!r}")
        ids.add(source["id"])
        for url in [source["url"]] + source["also"].split():
            if keys.setdefault(get_key(url), source["id"]) != source["id"]:
                raise SystemExit(f"sources.csv: {url} is in {keys[get_key(url)]} and {source['id']}")
    return sources

def read_manifest():
    '''{id: row} of references/manifest.csv, empty before the first download.'''
    path = os.path.join(pathToReferences, "manifest.csv")
    if not os.path.exists(path):
        return {}
    with open(path, newline="", encoding="utf-8") as f:
        return {row["id"]: row for row in csv.DictReader(f)}

def write_manifest(manifest, sources):
    with open(os.path.join(pathToReferences, "manifest.csv"), "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, manifestColumns, lineterminator="\n")
        writer.writeheader()
        writer.writerows(manifest[source["id"]] for source in sources if source["id"] in manifest)

def get_date(header):
    '''The day of a Last-Modified header, "" for none or one that is not a date.'''
    try:
        day = email.utils.parsedate_to_datetime(header).date().isoformat()
    except (TypeError, ValueError):
        return ""
    #some servers answer the first day of 1970 for a date they do not have
    return "" if day < "1990" else day

def get_response(url):
    '''(content, last modified date or "") of the url, tried 3 times.'''
    for attempt in range(3):
        try:
            #QualityNet's file links open a page that asks its gateway where the file is, for 5 minutes; the answer
            #is asked here the same way, and its date left out, it is the day of the request
            stored = re.fullmatch(r"https://qualitynet\.cms\.gov/files/([0-9a-f]{24})(\?.*)?", url)
            if stored:
                gateway = f"https://qualitynet.cms.gov/publicgateway/public/files/{stored.group(1)}"
                request = urllib.request.Request(gateway, headers={"User-Agent": userAgent, "Accept": "*/*"})
                with urllib.request.urlopen(request, timeout=300) as response:
                    location = json.load(response)["downloadUrl"]
            request = urllib.request.Request(location if stored else url,
                                             headers={"User-Agent": userAgent, "Accept": "*/*"})
            with urllib.request.urlopen(request, timeout=300) as response:
                modified = "" if stored else get_date(response.headers.get("Last-Modified"))
                content = response.read()
                if not content:
                    raise Unavailable(f"{url}: an empty answer")
                return (content, modified)
        except (urllib.error.URLError, TimeoutError, ConnectionError, ValueError, KeyError) as error:
            #a missing page will not appear on a second try
            if attempt == 2 or getattr(error, "code", None) in (401, 403, 404, 410):
                raise Unavailable(f"{url}: {error}")
            time.sleep(5)

def get_extension(url, content):
    '''The kind of file the content is: pdf, zip, xlsx, docx, csv, txt or html, from its first bytes and the url.'''
    name = url.split("?")[0].split("#")[0].lower()
    if content[:5] == b"%PDF-":
        return "pdf"
    if content[:2] == b"PK":
        #a workbook or a Word file is a zip too, told by what it holds (QualityNet's links carry no extension)
        try:
            members = set(zipfile.ZipFile(io.BytesIO(content)).namelist())
        except zipfile.BadZipFile:
            raise Unavailable(f"{url}: a zip that cannot be read")
        return "xlsx" if "xl/workbook.xml" in members else "docx" if "word/document.xml" in members else "zip"
    #the old Office formats, kept as published, no text read from them
    if content[:4] == b"\xd0\xcf\x11\xe0":
        return next((e for e in ("xls", "doc", "ppt") if name.endswith("." + e)), "ole")
    #a pdf or zip url answered with a page is the site's "not found" page
    if name.endswith((".pdf", ".zip", ".xlsx", ".docx")):
        raise Unavailable(f"{url}: not the file its name says, starts with {content[:40]!r}")
    if re.search(rb"<html|<!doctype html", content[:2000], re.I):
        return "html"
    return "csv" if name.endswith(".csv") else "txt"

class Text(html.parser.HTMLParser):
    '''The text of a page, without its scripts and styles.'''
    hidden = {"script", "style", "noscript", "svg", "template"}
    blocks = {"p", "div", "br", "li", "tr", "h1", "h2", "h3", "h4", "h5", "h6", "table", "section", "dt", "dd"}

    def __init__(self):
        super().__init__()
        (self.parts, self.depth) = ([], 0)

    def handle_starttag(self, tag, attrs):
        self.depth += tag in self.hidden
        self.parts.append("\n" if tag in self.blocks else "\t" if tag in ("td", "th") else "")

    def handle_endtag(self, tag):
        self.depth -= tag in self.hidden and self.depth > 0
        self.parts.append("\n" if tag in self.blocks else "")

    def handle_data(self, data):
        if not self.depth:
            self.parts.append(data)

def get_html_text(content):
    parser = Text()
    parser.feed(content.decode("utf-8", "replace"))
    return "".join(parser.parts)

def get_pdf_text(content):
    '''(text, pages) of a pdf, a "===== page N =====" line before each page.'''
    with tempfile.TemporaryDirectory() as folder:
        with open(os.path.join(folder, "in.pdf"), "wb") as f:
            f.write(content)
        #one file a page: txtwrite does not mark where a page ends, and the docstrings cite pages
        subprocess.run(["gs", "-q", "-dNOPAUSE", "-dBATCH", "-dSAFER", "-sDEVICE=txtwrite",
                        "-sOutputFile=" + os.path.join(folder, "p%06d.txt"), os.path.join(folder, "in.pdf")],
                       check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=3600)
        pages = sorted(name for name in os.listdir(folder) if name.startswith("p"))
        parts = []
        for number, name in enumerate(pages, 1):
            with open(os.path.join(folder, name), encoding="utf-8", errors="replace") as f:
                parts.append(f"===== page {number} =====\n{f.read()}")
    return ("\n".join(parts), len(pages))

def get_elements(archive, name):
    '''[(tag without its namespace, element)] of an xml member of the archive, in document order.'''
    return [(element.tag.rsplit("}", 1)[-1], element) for element in ElementTree.parse(archive.open(name)).iter()]

def get_cell_text(element):
    return "".join(e.text or "" for tag, e in ((e.tag.rsplit("}", 1)[-1], e) for e in element.iter())
                   if tag in ("v", "t"))

def get_xlsx_text(content):
    '''The cells of a workbook, a "===== sheet N =====" line before each sheet, the cells of a row tab separated.'''
    archive = zipfile.ZipFile(io.BytesIO(content))
    check_inflated(archive)
    strings = []
    if "xl/sharedStrings.xml" in archive.namelist():
        strings = [get_cell_text(item) for tag, item in get_elements(archive, "xl/sharedStrings.xml") if tag == "si"]
    sheets = sorted((n for n in archive.namelist() if re.fullmatch(r"xl/worksheets/sheet\d+\.xml", n)),
                    key=lambda n: int(re.search(r"\d+", n.rsplit("/", 1)[-1]).group()))
    parts = []
    for number, sheet in enumerate(sheets, 1):
        parts.append(f"===== sheet {number} =====")
        for tag, row in get_elements(archive, sheet):
            if tag != "row":
                continue
            cells = []
            for cell in row:
                value = get_cell_text(cell)
                #a shared string cell holds the position of its text
                cells.append(strings[int(value)] if cell.get("t") == "s" and value.isdigit() else value)
            parts.append("\t".join(cells))
    return "\n".join(parts)

def get_docx_text(content):
    archive = zipfile.ZipFile(io.BytesIO(content))
    check_inflated(archive)
    return "\n".join("".join(e.text or "" for e in paragraph.iter() if e.tag.rsplit("}", 1)[-1] == "t")
                     for tag, paragraph in get_elements(archive, "word/document.xml") if tag == "p")

def check_inflated(archive):
    size = sum(member.file_size for member in archive.infolist())
    if size > largestInflated:
        raise Unavailable(f"a zip of {size} bytes inflated, more than {largestInflated}")

def get_zip_text(content):
    '''The text of the members of a zip that have one, a "===== member NAME =====" line before each.'''
    archive = zipfile.ZipFile(io.BytesIO(content))
    check_inflated(archive)
    (parts, pages) = ([], 0)
    names = sorted(name for name in archive.namelist() if not name.endswith("/"))
    asText = {name.rsplit(".", 1)[0].lower() for name in names if name.lower().endswith((".txt", ".csv"))}
    for member in names:
        #CMS ships a list as .txt and as .xlsx side by side, one of them is enough
        if member.lower().endswith(".xlsx") and member.rsplit(".", 1)[0].lower() in asText:
            continue
        data = archive.read(member)
        extension = member.rsplit(".", 1)[-1].lower()
        (text, n) = get_text(extension, data)
        parts.append(f"===== member {member} =====\n{text}")
        pages += n
    return ("\n".join(parts), pages)

def get_text(extension, content):
    '''(text, pages) of the content, pages 0 for what has none.'''
    if content[:5] == b"%PDF-":
        return get_pdf_text(content)
    if extension == "zip":
        return get_zip_text(content)
    return (extractors[extension](content), 0) if extension in extractors else ("", 0)

extractors = {"pdf": get_pdf_text, "zip": get_zip_text, "xlsx": get_xlsx_text, "docx": get_docx_text,
              "html": get_html_text, "htm": get_html_text,
              "txt": lambda content: content.decode("utf-8", "replace"),
              "csv": lambda content: content.decode("utf-8", "replace")}

def clean(text):
    '''The text without the padding at the end of its lines and with runs of empty lines made one.'''
    #gs pads the lines to place the words as on the page; the padding is most of the file and only noise in a diff
    lines = [line.rstrip() for line in text.replace("\r\n", "\n").replace("\r", "\n").replace("\x00", "").split("\n")]
    return re.sub(r"\n{3,}", "\n\n", "\n".join(lines)).strip("\n") + "\n"

def get_revision(text):
    '''The revision a CMS manual prints under its title, eg "Rev. 14466; Issued: 05-27-26", or "".'''
    match = re.search(r"\((Rev\.[^)\n]{1,60})\)", text[:6000])
    return match.group(1).strip() if match else ""

def get_extractor_name(extension):
    if extension in ("pdf", "zip"):
        version = subprocess.run(["gs", "--version"], check=True, capture_output=True, text=True).stdout.strip()
        return f"gs {version}"
    return "08_references.py"

def get_page(content):
    '''The html of a page a browser saved as a web archive (.mhtml); any other content as it is.'''
    if not re.match(rb"From: <Saved by|MIME-Version:", content[:200]):
        return content
    #the archive also holds the images and style sheets of the page, which nobody reads here
    for part in email.message_from_bytes(content).walk():
        if part.get_content_type() == "text/html":
            return part.get_payload(decode=True)
    raise Unavailable("a web archive without a page")

def download(source, path=None):
    '''Downloads the source, or reads it from the file at path, and writes its file and text; returns its manifest
    row.'''
    if path is None:
        (content, modified) = get_response(source["url"])
    else:
        with open(path, "rb") as f:
            (content, modified) = (get_page(f.read()), "")
    extension = get_extension(source["url"], content)
    try:
        (text, pages) = get_text(extension, content)
    except (subprocess.SubprocessError, zipfile.BadZipFile, ElementTree.ParseError, KeyError) as error:
        raise Unavailable(f"{source['url']}: its text could not be read, {error}")
    text = clean(text).encode("utf-8")
    row = dict.fromkeys(manifestColumns, "")
    row.update({"id": source["id"], "revision": get_revision(text[:8000].decode("utf-8", "replace")),
                "last_modified": modified, "fetched": datetime.date.today().isoformat(), "bytes": len(content),
                "pages": pages or "", "sha256": hashlib.sha256(content).hexdigest(),
                "extracted_with": get_extractor_name(extension)})
    for folder, name, data in (("documents", f"{source['id']}.{extension}", content),
                               ("text", f"{source['id']}.txt", text)):
        #a file over the cap is not kept, its size and sha256 stay in the manifest
        if len(data) > largestFile:
            continue
        os.makedirs(os.path.join(pathToReferences, folder, source["group"]), exist_ok=True)
        with open(os.path.join(pathToReferences, folder, source["group"], name), "wb") as f:
            f.write(data)
        row["file" if folder == "documents" else "text"] = f"{folder}/{source['group']}/{name}"
    return row

def is_on_disk(row):
    '''Whether the file and the text a manifest row names are on this machine.'''
    return all(os.path.isfile(os.path.join(pathToReferences, row[column])) for column in ("file", "text") if row[column])

def remove_unlisted(manifest):
    '''Deletes the files under documents/ and text/ that no manifest row names.'''
    kept = {row[column] for row in manifest.values() for column in ("file", "text")}
    for folder in ("documents", "text"):
        for (path, _, names) in os.walk(os.path.join(pathToReferences, folder)):
            for name in names:
                relative = os.path.relpath(os.path.join(path, name), pathToReferences).replace(os.sep, "/")
                if relative not in kept:
                    os.remove(os.path.join(path, name))
                    print(f"removed {relative}")

def get_function(tree, line):
    '''The name of the innermost function or class of the module that holds the line, or "".'''
    (name, start) = ("", 0)
    for node in ast.walk(tree):
        if (isinstance(node, (ast.FunctionDef, ast.ClassDef)) and node.lineno <= line <= node.end_lineno
                and node.lineno > start):
            (name, start) = (node.name, node.lineno)
    return name

def get_citations(root=pathToRepo):
    '''{url key: {(file, function)}} of every url in the .py, .R and .md files of the repo, function "" outside one.'''
    citations = {}
    for (path, folders, names) in os.walk(root):
        folders[:] = sorted(folder for folder in folders if folder not in notScanned)
        for name in sorted(names):
            if not name.endswith((".py", ".R", ".md")):
                continue
            relative = os.path.relpath(os.path.join(path, name), root).replace(os.sep, "/")
            if relative in notCitations:
                continue
            with open(os.path.join(path, name), encoding="utf-8") as f:
                source = f.read()
            tree = ast.parse(source) if name.endswith(".py") else None
            for number, line in enumerate(source.split("\n"), 1):
                for url in urlPattern.findall(line):
                    function = get_function(tree, number) if tree else ""
                    citations.setdefault(get_key(url), set()).add((relative, function))
    return citations

def get_readme(sources, manifest, citations):
    '''The text of references/README.md: the sources by group, with what was downloaded and the code citing each.'''
    lines = ["# Reference documents", "",
             "The public documents the library's definitions rest on, listed in `sources.csv` and downloaded by "
             "`scripts/08_references.py`, which also writes this file. No document is in git: the script writes "
             "each to `documents/<group>/<id>.*` as published and to `text/<group>/<id>.txt` as plain text to "
             "search (a `===== page N =====` line before each page of a pdf), on the machine it runs on. A source "
             "marked link only is copyrighted, or a dataset page, an API or a video, and is not downloaded. "
             "Revision is the one printed on the document, modified the date its server gives, fetched the day "
             "it was downloaded (`manifest.csv` has the sha256 of that file).", ""]
    for group in sorted({source["group"] for source in sources}):
        lines += [f"## {group}", "", "| source | publisher | revision | modified | fetched | cited by |",
                  "|---|---|---|---|---|---|"]
        for source in sorted((s for s in sources if s["group"] == group), key=lambda s: s["id"]):
            row = manifest.get(source["id"], {})
            cited = {}
            for url in [source["url"]] + source["also"].split():
                for (file, function) in citations.get(get_key(url), ()):
                    cited.setdefault(file, set()).add(function)
            cited = "; ".join(file + (": " + ", ".join(sorted(f for f in cited[file] if f)) if any(cited[file]) else "")
                              for file in sorted(cited))
            title = source["title"].replace("|", "/")
            name = f"[{title}]({source['url'].replace(' ', '%20')})"
            if not row.get("text"):
                name += " (link only)" if source["license"] == "link" else " (not downloaded)"
            lines.append(f"| `{source['id']}` {name} | {source['publisher']} | {row.get('revision', '')} | "
                         f"{row.get('last_modified', '')} | {row.get('fetched', '')} | {cited} |")
        lines.append("")
    return "\n".join(lines)

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--update", nargs="*", metavar="ID")
    parser.add_argument("--add", nargs=2, metavar=("ID", "FILE"))
    parser.add_argument("--index", action="store_true")
    args = parser.parse_args()
    sources = read_sources()
    manifest = read_manifest()
    listed = {source["id"]: source for source in sources}
    for unknown in (set(args.update or ()) | set((args.add or ())[:1])) - set(listed):
        raise SystemExit(f"{unknown}: not an id of sources.csv")
    (failures, saved) = ([], [])
    #a source taken off the list, or turned into a link, leaves the manifest
    manifest = {i: row for i, row in manifest.items() if i in listed and listed[i]["license"] in downloaded}
    if args.add:
        if listed[args.add[0]]["license"] not in downloaded:
            raise SystemExit(f"{args.add[0]}: its license is link, not downloaded")
        manifest[args.add[0]] = download(listed[args.add[0]], args.add[1])
    elif not args.index:
        for source in sources:
            if source["license"] not in downloaded:
                continue
            before = manifest.get(source["id"])
            #in the manifest and not on this machine (a new clone): downloaded again, as a new source is
            missing = before is None or not is_on_disk(before)
            if not missing and (args.update is None or (args.update and source["id"] not in args.update)):
                continue
            if source["url"].split("/")[2] in byHand:
                saved += [source["id"]] if missing else []
                continue
            try:
                row = download(source)
            except Unavailable as error:
                failures.append(str(error))
                print(f"{source['id']}: NOT DOWNLOADED, {error}")
                continue
            if before is None:
                print(f"{source['id']}: {row['bytes']} bytes, {row['pages'] or 'no'} pages {row['revision']}")
            elif row["sha256"] == before["sha256"]:
                #unchanged: the row keeps the day it was first fetched, so that an update with no change has no diff
                row = before
            else:
                print(f"{source['id']}: changed, {before['revision'] or before['last_modified']} -> "
                      f"{row['revision'] or row['last_modified']}")
            manifest[source["id"]] = row
            #written after each document, a failure midway loses nothing
            write_manifest(manifest, sources)
            time.sleep(1)
    write_manifest(manifest, sources)
    remove_unlisted(manifest)
    with open(os.path.join(pathToReferences, "README.md"), "w", encoding="utf-8") as f:
        f.write(get_readme(sources, manifest, get_citations()))
    size = sum(int(row["bytes"]) for row in manifest.values() if row["file"])
    links = sum(source["license"] == "link" for source in sources)
    print(f"{len(manifest)} of {len(sources)} sources downloaded ({size / 1e6:.0f} MB of files), {links} link only, "
          f"{len(failures)} not downloaded")
    if saved:
        print(f"their sites refuse the script, save with a browser and take with --add ID FILE: {' '.join(saved)}")
    if failures:
        raise SystemExit(1)

#tests/cms/test_references.py imports the functions above without downloading anything
if __name__ == "__main__":
    main()
