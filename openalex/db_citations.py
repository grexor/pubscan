"""Citations for the graph and the topic table, next to the files the server uses (none of them is changed).

usage: python db_citations.py <citations.npy> <works_topics.tab.gz> <works.tab.gz> <graph dir> <topics dir> <output folder> [<corrections.tab>]

citations.npy comes from 4_citations.py, corrections.tab (work_id, release, now) from citations_check.py. The graph has to be of format 3 and the topic table of format 4, both built
from the given extracts: the number of publications of every author on every term is counted again here and has to be
the number the topic table holds, or the script stops.

Files in the output folder:
  pub_cites.npy        uint32[M]   citations of every publication
  term_cites.npy       uint32[R]   citations of the publications of a (term, author) pair, in the order of term_authors
                                   of the topic table (the publications the ranking counts: no preprints)
  term_cites_weighted.npy float32[R]   the "adjusted citations" of the site: the citations of the pair's publications
                                   of the last WINDOW (15) years, that is of the newest year of the data and the 14
                                   before it (the newest year is found again at every build: the last one that holds
                                   a thousandth of the publications, a few carry a later one; a publication without
                                   a year is not counted), weighted by the number of authors: a publication of up to
                                   FULL (10) authors counts with all its citations, one of n > FULL authors with
                                   citations * FULL / n (n: all authors in OpenAlex, with and without an ORCID iD)
  term_pubs_window.npy uint16[R]   publications of the pair in these years (at most 65535)
  cited_off.npy        int64[T+1]  the most cited authors of term t = slice off[t]:off[t+1] of cited_place
  cited_place.npy      int32       their places on the list of the term (0 = first in term_authors), most cited first,
                                   at most TOP (1000) of a term
  cited_weighted_off.npy, cited_weighted_place.npy   the same by term_cites_weighted
  meta.json            with "newest_year", "window" (years) and "window_from" (first year of the window)
WORKERS processes (default 4) read the rows; LIMIT=<blocks> stops early (a test, without the comparison).
"""
import json
import multiprocessing as mp
import os
import subprocess
import sys
import time

import numpy as np

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "pubscan"))
cites_path, topics_path, works_path, graph_dir, topics_dir, out_dir = sys.argv[1:7]
corrections_path = sys.argv[7] if len(sys.argv) > 7 else None
WORKERS = int(os.environ.get("WORKERS", "4"))
LIMIT = int(os.environ.get("LIMIT", "0"))
FULL, TOP = 10, 1000
WINDOW = 15             # years the adjusted citations count: the newest year of the data and the 14 before it
K = 2                   # numbers per publication next to its citations (`base`): citations in the window, 1 when in the window
ADJUSTED = np.array([1, 0], dtype=bool)   # which of them are multiplied by the factor for the number of authors
BLOCK = 1 << 25
PARTITIONS = 64
AUTHOR_BITS = 24
tmp_dir = os.path.join(out_dir, "tmp")
t0 = time.time()


def say(*x):
    print(f"[{time.time() - t0:6.0f}s]", *x, flush=True)


def direct_zcat(path):
    dd = subprocess.Popen(["dd", "if=" + path, "iflag=direct", "bs=4M", "status=none"], stdout=subprocess.PIPE)
    unzip = subprocess.Popen(["gzip", "-dc"], stdin=dd.stdout, stdout=subprocess.PIPE, bufsize=1 << 22)
    dd.stdout.close()
    return unzip


def load(folder, name):
    return np.load(os.path.join(folder, name + ".npy"), mmap_mode="r")


def wide(stored):
    """Plain ids of a {lo, hi} array."""
    if stored.dtype.names is None:
        return np.asarray(stored)
    ids = stored["lo"].astype(np.int32)
    ids |= stored["hi"].astype(np.int32) << 16
    return ids


def parse(lines):
    """Worker: the (term, author) pairs of a block of rows, written to the files of their term ranges."""
    rows = [line.split("\t") for line in lines.decode("utf-8").split("\n") if line]
    works = np.array([int(r[0]) if len(r) == 5 and r[0].isdigit() else -1 for r in rows], dtype=np.int64)
    at = np.minimum(np.searchsorted(publications, works), M - 1)
    good = (publications[at] == works) & ~unranked[at]
    a_n, t_n, a_all, t_all, value, weighted = [], [], [], [], [], []
    for i in np.flatnonzero(good).tolist():
        row, k = rows[i], int(at[i])
        tids = set()
        for item in row[3].split(";"):
            t = topic_term.get(item.split(":")[0])
            if t is not None:
                tids.add(t)
                if topic_subfield[t] is not None:
                    tids.add(topic_subfield[t])
        for item in row[4].split(";"):
            name, _, score = item.rpartition(":")
            try:
                if not name or float(score) < min_score:
                    continue
            except ValueError:
                continue
            t = keyword_term.get(name.lower())
            if t is not None:
                tids.add(t)
        if not tids:
            continue
        p = int(by_work[k])
        aids = np.unique(wide(pub_authors[int(pub_off[p]):int(pub_off[p + 1])]))
        a_n.append(len(aids)); t_n.append(len(tids)); a_all.append(aids); t_all.extend(tids)
        value.append(int(cites[p])); weighted.append(base[p] * np.where(ADJUSTED, FULL / max(FULL, int(n_authors[k])), 1.0))
    if not a_n:
        return len(rows), 0
    a_n, t_n = np.array(a_n, dtype=np.int64), np.array(t_n, dtype=np.int64)
    a_all, t_all = np.concatenate(a_all).astype(np.int64), np.array(t_all, dtype=np.int64)
    reps = np.repeat(t_n, a_n)
    first_term = np.repeat(np.cumsum(t_n) - t_n, a_n)
    first_pair = np.cumsum(reps) - reps
    terms = t_all[np.repeat(first_term - first_pair, reps) + np.arange(int(reps.sum()))]
    keys = (terms << AUTHOR_BITS) | np.repeat(a_all, reps)
    value = np.repeat(np.repeat(np.array(value, dtype=np.int32), a_n), reps)
    weighted = np.repeat(np.repeat(np.array(weighted, dtype=np.float32).reshape(-1, K), a_n, axis=0), reps, axis=0)
    part = np.searchsorted(term_cut, terms, side="right") - 1
    order = np.argsort(part, kind="stable")
    keys, value, weighted = keys[order], value[order], weighted[order]
    bounds = np.searchsorted(part[order], np.arange(PARTITIONS + 1))
    for q in range(PARTITIONS):
        lo, hi = int(bounds[q]), int(bounds[q + 1])
        if hi > lo:
            for kind, a in (("k", keys), ("v", value), ("w", weighted)):
                with open(os.path.join(tmp_dir, f"{kind}_{q}_{os.getpid()}.bin"), "ab") as f:
                    f.write(a[lo:hi].tobytes())
    return len(rows), keys.shape[0]


def blocks(stream, gate):
    rest, n = b"", 0
    stream.readline()                                        # header
    while not LIMIT or n < LIMIT:
        data = stream.read(BLOCK)
        if not data:
            break
        cut = data.rfind(b"\n") + 1
        gate.acquire()                                       # not more than a few blocks wait for the workers
        yield rest + data[:cut]
        rest = data[cut:]; n += 1
    if rest and not LIMIT:
        gate.acquire()
        yield rest


def read_all(q, kind, dtype):
    names = sorted(x for x in os.listdir(tmp_dir) if x.startswith(f"{kind}_{q}_"))
    parts = [np.fromfile(os.path.join(tmp_dir, x), dtype=dtype) for x in names]
    for x in names:
        os.remove(os.path.join(tmp_dir, x))
    return np.concatenate(parts) if parts else np.zeros(0, dtype=dtype)


def first_of_each(term, order, n):
    """Of the pairs in `order` (sorted by term) the first n of every term."""
    t = term[order]
    start = np.flatnonzero(np.concatenate(([True], t[1:] != t[:-1]))) if t.size else np.zeros(0, dtype=np.int64)
    place = np.arange(t.shape[0]) - np.repeat(start, np.diff(np.append(start, t.shape[0])))
    return order[place < n]


if __name__ == "__main__":
    os.makedirs(tmp_dir)
    # ---- the publications in the order of their work ids, and their citations
    work = load(graph_dir, "pub_work_lo").astype(np.int64) | (load(graph_dir, "pub_work_hi").astype(np.int64) << 32)
    M = work.shape[0]
    by_work = np.argsort(work).astype(np.int32)
    publications = work[by_work]
    del work
    c = np.load(cites_path, mmap_mode="r")
    c_work = np.asarray(c["work"])
    at = np.minimum(np.searchsorted(c_work, publications), c_work.shape[0] - 1)
    found = c_work[at] == publications
    cites = np.zeros(M, dtype=np.uint32)
    cites[by_work] = np.where(found, np.asarray(c["cited"])[at], 0)
    n_missing = int((~found).sum())
    if corrections_path:
        fixed = np.loadtxt(corrections_path, dtype=np.int64, skiprows=1, ndmin=2)
        place = np.minimum(np.searchsorted(publications, fixed[:, 0]), M - 1)
        here = publications[place] == fixed[:, 0]
        cites[by_work[place[here]]] = fixed[here, 2]
        say(f"{int(here.sum()):,} counts corrected, {int((fixed[here, 1] - fixed[here, 2]).sum()):,} citations less")
    del c, c_work, at, found
    np.save(os.path.join(out_dir, "pub_cites.npy"), cites)
    say(f"{M:,} publications, {int(cites.sum(dtype=np.int64)):,} citations, {int((cites > 0).sum()):,} cited at least once, largest {int(cites.max()):,}; "
        f"{n_missing:,} not in {cites_path}")
    if n_missing > M // 1000 and not LIMIT:
        raise SystemExit("too many publications without a record")
    # ---- the window of years (the publications of the graph are numbered by year)
    year_starts = json.load(open(os.path.join(graph_dir, "meta.json")))["year_starts"]
    pub_year = np.repeat(np.array([y for y, _ in year_starts], dtype=np.int64), np.diff([first for _, first in year_starts] + [M]))
    newest = int(np.flatnonzero(np.bincount(pub_year) >= M // 1000)[-1])   # the newest year: a few publications carry a later one
    in_window = ((pub_year > newest - WINDOW) & (pub_year <= newest)).astype(np.float32)   # unknown year (0): not in the window
    base = np.zeros((M, K), dtype=np.float32)                # per publication, before the factor for the number of authors
    base[:, 0] = cites * in_window
    base[:, 1] = in_window
    say(f"window {newest - WINDOW + 1}-{newest}: {int(in_window.sum()):,} publications with {float(base[:, 0].sum(dtype=np.float64)):,.0f} citations; "
        f"{int((pub_year == 0).sum()):,} publications without a year, {int((pub_year > newest).sum()):,} after {newest}")
    del pub_year, in_window
    # ---- what the ranking leaves out (preprints), and the number of authors where it is more than FULL
    unzip = direct_zcat(works_path)
    pick = subprocess.Popen(["awk", "-F", "\t", f'NR > 1 && ($4 == "preprint" || $8 > {FULL}) {{ print $1, ($4 == "preprint") + 0, $8 + 0 }}'],
                            stdin=unzip.stdout, stdout=subprocess.PIPE, env=dict(os.environ, LC_ALL="C"))
    unzip.stdout.close()
    listed = np.array(pick.stdout.read().split(), dtype=np.int64).reshape(-1, 3)
    if pick.wait() != 0 or unzip.wait() != 0:
        raise SystemExit("reading works failed")
    unranked = np.isin(publications, listed[listed[:, 1] == 1, 0])
    many = listed[listed[:, 2] > FULL]
    at = np.minimum(np.searchsorted(publications, many[:, 0]), M - 1)
    here = publications[at] == many[:, 0]
    n_authors = np.ones(M, dtype=np.int32)                   # in the order of the work ids; 1 stands for "up to FULL"
    n_authors[at[here]] = many[here, 2]
    del listed, many, at, here
    say(f"{int(unranked.sum()):,} preprints, {int((n_authors > FULL).sum()):,} publications of more than {FULL} authors, "
        f"{int((n_authors > 100).sum()):,} of more than 100, largest {int(n_authors.max()):,}")
    # ---- terms as the topic table numbers them
    meta = json.load(open(os.path.join(topics_dir, "meta.json")))
    terms = json.load(open(os.path.join(topics_dir, "terms.json"), encoding="utf-8"))
    if meta["format"] != 4 or meta["ranking_without_types"] != ["preprint"]:
        raise SystemExit("topic table of an unexpected kind")
    min_score, T = meta["keyword_min_score"], len(terms)
    subfield = {r["name"]: t for t, r in enumerate(terms) if r["kind"] == "subfield"}
    topic_term = {r["id"]: t for t, r in enumerate(terms) if r["kind"] == "topic"}
    topic_subfield = {t: subfield.get(r["subfield"]) for t, r in enumerate(terms) if r["kind"] == "topic"}
    keyword_term = {r["name"].lower(): t for t, r in enumerate(terms) if r["kind"] == "keyword"}
    term_off = np.asarray(load(topics_dir, "term_off")).astype(np.int64)
    R = int(term_off[-1])
    term_cut = np.minimum(np.searchsorted(term_off, np.linspace(0, R, PARTITIONS + 1), side="left"), T)   # term ranges of about equal size
    term_cut[0], term_cut[-1] = 0, T
    pub_authors, pub_off = load(graph_dir, "pub_authors"), load(graph_dir, "pub_authors_off")
    # ---- pass 1
    unzip = direct_zcat(topics_path)
    n_rows = n_pairs = 0
    ctx = mp.get_context("fork")
    gate = ctx.Semaphore(WORKERS + 2)
    with ctx.Pool(WORKERS) as pool:
        for i, (r, n) in enumerate(pool.imap(parse, blocks(unzip.stdout, gate)), 1):
            gate.release()
            n_rows += r; n_pairs += n
            if i % 50 == 0:
                say(f"{n_rows:,} rows, {n_pairs:,} pairs")
    if LIMIT:
        unzip.kill()
    elif unzip.wait() != 0:
        raise SystemExit("reading topics failed")
    say(f"pass 1: {n_rows:,} rows, {n_pairs:,} pairs")
    del publications, by_work, unranked, n_authors, cites, base
    # ---- pass 2, by term range
    term_authors = load(topics_dir, "term_authors")
    run_pos, run_val = np.asarray(load(topics_dir, "term_run_pos")).astype(np.int64), np.asarray(load(topics_dir, "term_run_val"))
    over_pos, over = np.load(os.path.join(topics_dir, "term_counts_over_pos.npy")), np.load(os.path.join(topics_dir, "term_counts_over.npy"))
    out = [np.lib.format.open_memmap(os.path.join(out_dir, n + ".npy"), mode="w+", dtype=d, shape=(R,))
           for n, d in (("term_cites", np.uint32), ("term_cites_weighted", np.float32), ("term_pubs_window", np.uint16))]
    lists, list_n = ([], []), (np.zeros(T, dtype=np.int64), np.zeros(T, dtype=np.int64))
    for q in range(PARTITIONS):
        lo, hi = int(term_off[term_cut[q]]), int(term_off[term_cut[q + 1]])
        keys, value, weighted = read_all(q, "k", np.int64), read_all(q, "v", np.int32), read_all(q, "w", np.float32).reshape(-1, K)
        order = np.argsort(keys, kind="stable")
        keys, value, weighted = keys[order], value[order].astype(np.int64), weighted[order].astype(np.float64)
        del order
        if hi == lo or not keys.size:
            continue
        start = np.flatnonzero(np.concatenate(([True], keys[1:] != keys[:-1])))
        count = np.diff(np.append(start, keys.shape[0]))
        total, weighted = np.add.reduceat(value, start), np.add.reduceat(weighted, start, axis=0)
        keys = keys[start]
        del value, start
        # the pairs of the topic table in this range
        term = np.repeat(np.arange(term_cut[q], term_cut[q + 1]), np.diff(term_off[term_cut[q]:term_cut[q + 1] + 1]))
        table = (term << AUTHOR_BITS) | wide(term_authors[lo:hi]).astype(np.int64)
        r0, r1 = int(np.searchsorted(run_pos, lo, "right")) - 1, int(np.searchsorted(run_pos, hi, "left"))
        table_count = np.repeat(run_val[r0:r1], np.diff(np.clip(run_pos[r0:r1 + 1], lo, hi))).astype(np.int64)
        a, b = np.searchsorted(over_pos, (lo, hi))
        table_count[over_pos[a:b] - lo] = over[a:b]
        at = np.minimum(np.searchsorted(keys, table), keys.shape[0] - 1)
        same = keys[at] == table
        if not LIMIT and not (same.all() and keys.shape[0] == table.shape[0] and (np.minimum(count[at], 65535) == table_count).all()):
            raise SystemExit(f"range {q}: the pairs or their counts are not those of the topic table "
                             f"({keys.shape[0]:,} and {table.shape[0]:,} pairs, {int((~same).sum()):,} missing, {int((count[at] != table_count).sum()):,} counts)")
        total, weighted = np.where(same, total[at], 0), np.where(same[:, None], weighted[at], 0)
        out[0][lo:hi], out[1][lo:hi] = np.minimum(total, 2 ** 32 - 1), weighted[:, 0]
        out[2][lo:hi] = np.minimum(np.rint(weighted[:, 1]), 65535)
        weighted = weighted[:, 0]
        place = np.arange(lo, hi) - term_off[term]
        for k, values in enumerate((total, weighted)):
            order = np.lexsort((place, -values, term))       # equals: the one with more publications first
            order = first_of_each(term, order[values[order] > 0], TOP)
            lists[k].append(place[order].astype(np.int32))
            list_n[k][:] += np.bincount(term[order], minlength=T)
        say(f"range {q + 1}/{PARTITIONS}: {hi - lo:,} pairs")
    for a in out:
        a.flush()
    for k, name in enumerate(("cited", "cited_weighted")):
        np.save(os.path.join(out_dir, name + "_off.npy"), np.concatenate(([0], np.cumsum(list_n[k]))))
        np.save(os.path.join(out_dir, name + "_place.npy"), np.concatenate(lists[k]))
    os.rmdir(tmp_dir)
    json.dump({"publications": M, "without_record": n_missing, "pairs": R, "terms": T, "full": FULL, "top": TOP,
               "newest_year": newest, "window": WINDOW, "window_from": newest - WINDOW + 1,
               "topics_built": meta["built"], "built": time.strftime("%Y-%m-%d %H:%M:%S")}, open(os.path.join(out_dir, "meta.json"), "w"), indent=1)
    say("Done.")
