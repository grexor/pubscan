"""The citation files as the server reads them (pubscan/citations.py), from the output of db_citations.py.

usage: python db_citations_pack.py <folder of db_citations.py> <topics dir> <output folder>

term_cites.npy and term_cites_weighted.npy are taken over as they are (hard links where possible). The citations of the publications are packed into
a byte each (pub_cites.npy; 255 = 255 or more: the number is in pub_cites_over.npy, at the place of the publication in
the sorted pub_cites_over_pos.npy).

The lists of the most cited authors of a term are made here, from term_cites_weighted.npy and term_cites.npy: the
authors with at least MIN_PUBS (5) publications on the term (one much cited publication alone does not put an author on
them): for the weighted citations (cited_*), which count the publications of the last years only (the window of
db_citations.py), 5 publications of these years (term_pubs_window.npy); for the citations (cited_plain_*) 5 of any year.
Each list from the largest number down, of equal
ones the author with more publications first, at most TOP (1000) of a term. The two numbers of every listed author are
stored next to the list, so that a list is three short pieces of three files:
  cited_off.npy int64[T+1], cited_place.npy int32, cited_total.npy uint32, cited_weighted.npy float32
  cited_plain_off.npy, cited_plain_place.npy, cited_plain_total.npy, cited_plain_weighted.npy
(the two lists db_citations.py writes itself, without a minimum, are not used).
"""
import json
import os
import shutil
import sys

import numpy as np

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "pubscan"))
import topics as topics_module  # noqa: E402

MIN_PUBS = 5          # publications on a term an author needs to be on its list of the most cited
TOP = 1000

src, topics_dir, out = sys.argv[1:4]
os.makedirs(out, exist_ok=True)
for name in ("term_cites.npy", "term_cites_weighted.npy"):
    target = os.path.join(out, name)
    if os.path.exists(target):
        os.remove(target)
    try:
        os.link(os.path.join(src, name), target)
    except OSError:
        shutil.copyfile(os.path.join(src, name), target)
cites = np.load(os.path.join(src, "pub_cites.npy"))
over = np.flatnonzero(cites >= 255)
np.save(os.path.join(out, "pub_cites.npy"), np.minimum(cites, 255).astype(np.uint8))
np.save(os.path.join(out, "pub_cites_over_pos.npy"), over.astype(np.int32))
np.save(os.path.join(out, "pub_cites_over.npy"), cites[over])
print(f"{cites.shape[0]:,} publications, {over.shape[0]:,} with 255 citations or more", flush=True)
del cites, over
topics = topics_module.load(topics_dir)
term_off = np.asarray(topics.term_off).astype(np.int64)
total = np.load(os.path.join(src, "term_cites.npy"), mmap_mode="r")
weighted = np.load(os.path.join(src, "term_cites_weighted.npy"), mmap_mode="r")
in_window = np.load(os.path.join(src, "term_pubs_window.npy"), mmap_mode="r")      # publications of a pair in the years the weighted citations count
T = term_off.shape[0] - 1
if total.shape[0] != term_off[T] or weighted.shape[0] != term_off[T] or in_window.shape[0] != term_off[T]:
    sys.exit(f"{src} was not built for the topic table in {topics_dir}")
STEP = 2000


def lists(by_weighted):
    """The top authors of every term by their weighted citations, or by their citations: (off, place, citations,
    weighted citations)."""
    places, totals, weights, length = [], [], [], np.zeros(T, dtype=np.int64)
    for a in range(0, T, STEP):
        b = min(a + STEP, T)
        lo, hi = int(term_off[a]), int(term_off[b])
        # MIN_PUBS publications or more: those of the window for the weighted citations, which count only these, else all
        values = np.asarray(weighted[lo:hi] if by_weighted else total[lo:hi]).astype(np.float64)
        counts = np.asarray(in_window[lo:hi]) if by_weighted else topics._term_counts(lo, hi)
        enough = np.flatnonzero((counts >= MIN_PUBS) & (values > 0))
        term = np.searchsorted(term_off[a:b + 1], enough + lo, "right") - 1          # 0 = term a
        order = np.lexsort((enough, -values[enough], term))    # of equal ones: the one with more publications first
        t = term[order]
        start = np.flatnonzero(np.concatenate(([True], t[1:] != t[:-1]))) if t.size else np.zeros(0, dtype=np.int64)
        order = order[np.arange(t.shape[0]) - np.repeat(start, np.diff(np.append(start, t.shape[0]))) < TOP]
        at = enough[order]
        places.append((at + lo - term_off[a + term[order]]).astype(np.int32))
        totals.append(np.asarray(total[lo:hi])[at])
        weights.append(np.asarray(weighted[lo:hi])[at])
        length[a:b] = np.bincount(term[order], minlength=b - a)
    off = np.concatenate(([0], np.cumsum(length)))
    return off, np.concatenate(places), np.concatenate(totals), np.concatenate(weights)


listed = 0
for name, by_weighted in (("cited", True), ("cited_plain", False)):
    off, place, out_total, out_weighted = lists(by_weighted)
    for t in np.random.default_rng(1).choice(T, 2000, replace=False).tolist():      # every list from the largest number down
        v = (out_weighted if by_weighted else out_total)[off[t]:off[t + 1]].astype(np.float64)
        assert (np.diff(v) <= 0).all() and (v > 0).all() and v.shape[0] <= TOP, (name, t)
    np.save(os.path.join(out, name + "_off.npy"), off)
    np.save(os.path.join(out, name + "_place.npy"), place)
    np.save(os.path.join(out, name + "_total.npy"), out_total)
    np.save(os.path.join(out, name + "_weighted.npy"), out_weighted)
    listed += place.shape[0]
meta = json.load(open(os.path.join(src, "meta.json")))
meta["packed"] = True
meta["min_publications"], meta["top"] = MIN_PUBS, TOP
json.dump(meta, open(os.path.join(out, "meta.json"), "w"), indent=1)
print(f"{out}: {listed:,} listed authors of {T:,} terms, {sum(os.path.getsize(os.path.join(out, f)) for f in os.listdir(out)) / 2**30:.2f} GB")
