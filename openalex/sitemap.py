"""Write the sitemap of the site: the addresses search engines are invited to read.

usage: python sitemap.py [graph folder [topics folder [output folder]]]      (defaults: graph topics ../web)

Listed are the start page, the list of every topic and subfield (/topic/<Name>), and the network of the TOP authors
publishing most on each topic or subfield (/<Name>_<ORCID>, the address the page itself uses), those of them with at
least MIN_PUBS publications and MIN_COAUTHORS co-authors. With ALL_AUTHORS=1 in the environment every other author with at least MIN_PUBS
publications follows, those with most publications first (5.6 million addresses: listed from 12 to 14 December 2026
and taken back, the other authors are reached through the links of the pages). Only pages that the server lets search
engines keep are listed: it marks the list of a keyword and the page of an author with fewer than MIN_COAUTHORS
co-authors noindex (page() of pubscan/index.py, MIN_INDEX_COAUTHORS; the keyword lists were listed from 9 to 16 December
2026, the authors with 1 to 9 co-authors until 1 January 2027). An author without any co-author in the data has no
network, only a single node: the lists are read as the server reads them (pubscan/topics.py and
graph.py, with the exclusions), without these authors and the hidden ones (hidden_authors.tab); the next authors of a
list take their places. An address that is listed already keeps its date (lastmod) as long as the data is older.
Everything is written into one file, sitemap.xml, which is what robots.txt names: the start page, the About page, the
topic lists, then the authors. A sitemap file holds at most 50,000 addresses: only a longer list (ALL_AUTHORS) is spread
over several files (sitemap_1.xml, ...), and sitemap.xml is then the index of them.
"""
import os
import re
import sys
import time
import urllib.parse
from xml.sax.saxutils import escape, unescape

import numpy as np

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from pubscan import graph as graph_module      # the graph and the topic lists as the server reads them
from pubscan import topics as topics_module

graph_dir = sys.argv[1] if len(sys.argv) > 1 else "graph"
topics_dir = sys.argv[2] if len(sys.argv) > 2 else "topics"
out_dir = sys.argv[3] if len(sys.argv) > 3 else os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "web")
SITE = "https://pubscan.org"
TOP = 10                   # authors per topic
ALL_AUTHORS = os.environ.get("ALL_AUTHORS") == "1"   # the long list, see above
MIN_PUBS = int(os.environ.get("MIN_PUBS", 10))   # an author with fewer publications is not listed (a page with little on it);
                           # the server sends an author's page with its publications, topics and co-authors as text
MIN_COAUTHORS = int(os.environ.get("MIN_COAUTHORS", 10))   # an author with fewer co-authors is not listed: the server marks the page noindex
                           # (MIN_INDEX_COAUTHORS of pubscan/index.py; keep the two numbers the same)
PER_FILE = 45_000
HIDDEN = os.environ.get("HIDDEN") or os.path.join(os.path.dirname(os.path.abspath(__file__)), "hidden_authors.tab")

t0 = time.time()
today = time.strftime("%Y-%m-%d")
orcids = np.load(os.path.join(graph_dir, "orcids.npy"), mmap_mode="r")
names_blob = np.load(os.path.join(graph_dir, "names_blob.npy"), mmap_mode="r")
names_off = np.load(os.path.join(graph_dir, "names_off.npy"), mmap_mode="r")
n_pubs = np.diff(np.asarray(np.load(os.path.join(graph_dir, "author_pubs_off.npy"), mmap_mode="r")).astype(np.int64))
G = graph_module.load(graph_dir)
T = topics_module.load(topics_dir)

hidden = set()
if os.path.exists(HIDDEN):
    for line in open(HIDDEN, encoding="utf-8"):
        cells = line.split("#")[0].split()
        if cells:
            hidden.add(cells[0].rsplit("/", 1)[-1].upper())


def n_coauthors(a):
    """Number of co-authors of author a as the page of the author counts them (top_coauthors of pubscan/index.py): the
    other authors of the newest NETWORK_PUBS publications."""
    pubs = G.pubs(a)[:graph_module.NETWORK_PUBS].tolist()
    if not pubs:
        return 0
    others = np.unique(np.concatenate([G.authors(p) for p in pubs]))
    return int((others != a).sum())


def address(*parts):
    """Address of a page: the parts joined by "/", each written as the page itself writes it (a "/" inside a name is %2F)."""
    return SITE + "/" + "/".join(urllib.parse.quote(part.replace(" ", "_"), safe="!*'()") for part in parts)


topic_urls, authors, seen = [], [], set()
for t, rec in enumerate(T.terms):
    if rec["kind"] not in ("topic", "subfield") or rec["n_authors"] <= 0:
        continue
    topic_urls.append(address("topic", rec["name"]))
    for a in T.top_authors(t, TOP, hidden=G.hidden, leave_out=G.alone)[1]:    # strongest authors first
        if a not in seen:
            seen.add(a)
            authors.append(a)
authors = [a for a in authors if n_pubs[a] >= MIN_PUBS and n_coauthors(a) >= MIN_COAUTHORS]
if ALL_AUTHORS:
    others = np.flatnonzero(n_pubs >= MIN_PUBS)
    others = others[np.argsort(-n_pubs[others], kind="stable")]                # most publications first
    authors += [a for a in others.tolist() if a not in seen and n_coauthors(a) >= MIN_COAUTHORS]
author_urls = []
for a in authors:
    orcid = orcids[a].decode("utf-8")
    if orcid.upper() in hidden:
        continue
    name = names_blob[int(names_off[a]):int(names_off[a + 1])].tobytes().decode("utf-8", "replace")
    author_urls.append(address(f"{name} {orcid}"))


# the dates of the addresses listed already; not those from before the data was built, whose pages have changed
data_day = time.strftime("%Y-%m-%d", time.localtime(max(os.path.getmtime(os.path.join(d, "meta.json")) for d in (graph_dir, topics_dir))))
listed = {}
for old in os.listdir(out_dir):
    if old.startswith("sitemap") and old.endswith(".xml"):      # sitemap.xml, and the files of a list in several files
        for url, day in re.findall(r"<loc>([^<]*)</loc><lastmod>([^<]*)</lastmod>", open(os.path.join(out_dir, old), encoding="utf-8").read()):
            if day >= data_day:
                listed[unescape(url)] = day


newest = {}          # file -> the newest date in it, its date in the index


def write(name, urls):
    newest[name] = max((listed.get(url, today) for url in urls), default=today)
    with open(os.path.join(out_dir, name + ".tmp"), "w", encoding="utf-8") as f:
        f.write('<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n')
        for url in urls:
            f.write(f"<url><loc>{escape(url)}</loc><lastmod>{listed.get(url, today)}</lastmod></url>\n")
        f.write("</urlset>\n")
    os.replace(os.path.join(out_dir, name + ".tmp"), os.path.join(out_dir, name))


for old in os.listdir(out_dir):                      # files of an earlier, longer list (more authors, the keyword lists)
    if old.startswith("sitemap_") and old.endswith(".xml"):
        os.remove(os.path.join(out_dir, old))
urls = [SITE + "/", SITE + "/about"] + topic_urls + author_urls
if len(urls) <= 50_000:                              # one file
    files = ["sitemap.xml"]
    write(files[0], urls)
else:                                                # too many addresses for one file: several, and their index
    files = []
    for k in range(0, len(urls), PER_FILE):
        files.append(f"sitemap_{k // PER_FILE + 1}.xml")
        write(files[-1], urls[k:k + PER_FILE])
    with open(os.path.join(out_dir, "sitemap.xml.tmp"), "w", encoding="utf-8") as f:
        f.write('<?xml version="1.0" encoding="UTF-8"?>\n<sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n')
        for name in files:
            f.write(f"<sitemap><loc>{SITE}/{name}</loc><lastmod>{newest[name]}</lastmod></sitemap>\n")
        f.write("</sitemapindex>\n")
    os.replace(os.path.join(out_dir, "sitemap.xml.tmp"), os.path.join(out_dir, "sitemap.xml"))
print(f"Sitemap written to {out_dir}: {len(topic_urls):,} topic lists and {len(author_urls):,} author networks in {len(files)} file{"s" if len(files) != 1 else ""}, {time.time() - t0:.0f}s")
