"""Build the author-topic table from works_topics.tab.gz (written by 3_publications.py).

usage: python db_topics.py <works_topics.tab.gz> <works_topics_vocab.tab.gz> <graph dir> <output folder> <works.tab.gz>
       (defaults: works_topics.tab.gz works_topics_vocab.tab.gz graph topics works.tab.gz)

OpenAlex gives every work up to three topics from a fixed taxonomy (each with a subfield, field and domain)
and about ten scored keywords. This script counts, for every author and every term, the number of the
author's publications tagged with that term, and stores the result term by term so that "who publishes
on X" is one slice of an array, and once more author by author for "what does this author publish on".
Terms are the topics, their subfields and the keywords with a score of at least KEYWORD_MIN_SCORE.
KEYWORD_MIN_AUTHORS=<n> (default 2000; 0: all) keeps only the keywords with at least n authors in the ranking (the
n_authors of terms.json); the pairs of the other keywords are left out of both layouts. Since the OpenAlex release
of October 2026 the keywords are free phrases per work (1.9 million different ones instead of 65,000 from a list).
Only works that are publications of the graph are counted, and the authors of a publication are taken from
the graph as well (author id = position in graph/orcids.npy): db_graph.py alone decides what is a publication
and who is an author of it (exclusions.tab), so this table cannot disagree with the graph.

The ranking of a term's authors leaves preprints out. The layout by term ("who publishes on X") counts only
publications whose OpenAlex type is not one of RANK_WITHOUT (default: preprint; the types are read from
works.tab.gz), because preprints can be posted in any number and would otherwise decide the first places. An
author whose publications on a term are all preprints is not in the term's list. The layout by author ("what
does this author publish on") counts every publication, preprints included, so the same pair can carry a
smaller count in the layout by term. RANK_WITHOUT= (empty) counts everything in both layouts.

Files (numpy .npy, little endian) in the output folder:
  term_off.npy      int64[T+1]   authors of term t = slice off[t]:off[t+1] of the three arrays below
  term_authors.npy  int32[R]     graph author ids, ordered by publication count (descending) within a term
  term_counts.npy   uint16[R]    the author's number of publications carrying the term, without those of RANK_WITHOUT
  term_years.npy    int16[R]     year of the newest of these publications (0 = unknown)
  author_off.npy    int64[N+1]   terms of author a = slice off[a]:off[a+1] of the three arrays below (all pairs, by author)
  author_terms.npy  int32[P]     term ids, ordered by publication count (descending, newest first among equals) within an author
  author_counts.npy uint16[P]    the author's number of publications carrying the term, of every type
  author_years.npy  int16[P]     year of the newest of them
  terms.json        list of T terms: {"name", "kind": "topic"|"subfield"|"keyword", "id", "subfield", "field",
                                      "domain", "n_authors", "n_pubs"}; the list index is the term id; n_authors
                                      and n_pubs count what the layout by term counts (without RANK_WITHOUT)
  meta.json         counts, source files and build time
This is format 2 of the table. As its last step the script packs it in place into format 3 (db_topics_pack.py:
5 bytes a pair instead of 8, the arrays above with smaller types), which is what the server holds in memory;
PACK=0 keeps format 2. pubscan/topics.py reads both.

Memory: the (author, term) pairs never sit in memory all at once. They are spilled to disk by author range,
aggregated range by range, written out by author, spilled again by term range and written out by term.
"""
import sys
import os
import io
import gzip
import json
import stat
import time
import array
import subprocess
import numpy as np

topics_path = sys.argv[1] if len(sys.argv) > 1 else "works_topics.tab.gz"
vocab_path = sys.argv[2] if len(sys.argv) > 2 else "works_topics_vocab.tab.gz"
graph_dir = sys.argv[3] if len(sys.argv) > 3 else "graph"
out_dir = sys.argv[4] if len(sys.argv) > 4 else "topics"
works_path = sys.argv[5] if len(sys.argv) > 5 else "works.tab.gz"
PACK = os.environ.get("PACK", "1") != "0"       # pack the finished table into format 3 (db_topics_pack.py)
RANK_WITHOUT = sorted({t.strip() for t in os.environ.get("RANK_WITHOUT", "preprint").split(",") if t.strip()})   # work types the ranking leaves out
KEYWORD_MIN_SCORE = float(os.environ.get("KEYWORD_MIN_SCORE", "0.5"))
KEYWORD_MIN_AUTHORS = int(os.environ.get("KEYWORD_MIN_AUTHORS", "2000"))      # keywords with fewer authors in the ranking are left out
N_PARTITIONS = 32                 # author ranges (pass 1 and 2) and term ranges (pass 3)
TERM_BITS = 24                    # pair key = author id << TERM_BITS | term id
FLUSH = 20_000_000                # pairs collected before they are written to the files of their author ranges

os.makedirs(out_dir, exist_ok=True)
tmp_dir = os.path.join(out_dir, "tmp_pairs")
os.makedirs(tmp_dir, exist_ok=True)
t0 = time.time()

# ------------------------------------------------------------------ graph: the publications and their authors
N = int(np.load(os.path.join(graph_dir, "orcids.npy"), mmap_mode="r").shape[0])
pub_work = np.load(os.path.join(graph_dir, "pub_work.npy"))
by_work = np.argsort(pub_work)                    # publication numbers in the order of their OpenAlex work ids
publications = pub_work[by_work]                  # the work ids, sorted: a work is looked up here ...
del pub_work
pub_authors = np.load(os.path.join(graph_dir, "pub_authors.npy"))            # ... and its authors are taken from the graph:
pub_authors_off = np.load(os.path.join(graph_dir, "pub_authors_off.npy"))    # the authors that db_graph.py counts, no others
M = int(publications.shape[0])
print(f"{N:,} authors, {M:,} publications from {graph_dir}", flush=True)


def direct_zcat(path):
    """(stdout of zcat for the file, the processes to wait for). zcat runs in a process of its own; a regular file is
    read with direct I/O (dd), so that reading tens of GB does not push the data of a running server out of the
    page cache."""
    if stat.S_ISREG(os.stat(path).st_mode):
        dd = subprocess.Popen(["dd", "if=" + path, "iflag=direct", "bs=4M", "status=none"], stdout=subprocess.PIPE)
        unzip = subprocess.Popen(["zcat"], stdin=dd.stdout, stdout=subprocess.PIPE, bufsize=1 << 22)
        dd.stdout.close()
        return unzip, [unzip, dd]
    unzip = subprocess.Popen(["zcat", path], stdout=subprocess.PIPE, bufsize=1 << 22)
    return unzip, [unzip]


# ------------------------------------------------------------------ the publications the ranking leaves out (by work type)
unranked = np.zeros(M, dtype=bool)                # per position in `publications`
if RANK_WITHOUT:
    if not all(t.replace("-", "").isalpha() for t in RANK_WITHOUT):
        raise SystemExit(f"RANK_WITHOUT must be work types: {RANK_WITHOUT}")
    unzip, readers = direct_zcat(works_path)      # columns of works.tab.gz: work_id, pmid, doi, type, ...
    pick = subprocess.Popen(["awk", "-F", "\t", " || ".join(f'$4 == "{t}"' for t in RANK_WITHOUT) + " { print $1 }"],
                            stdin=unzip.stdout, stdout=subprocess.PIPE, env=dict(os.environ, LC_ALL="C"))
    unzip.stdout.close()
    listed = pick.stdout.read()
    if pick.wait() != 0 or any(process.wait() != 0 for process in readers):
        raise SystemExit(f"reading {works_path} failed")
    typed = np.fromiter((int(w) for w in listed.split() if w.isdigit()), dtype=np.int64)
    del listed
    if not typed.shape[0]:
        raise SystemExit(f"no work of type {RANK_WITHOUT} in {works_path}: is this the file the graph was built from?")
    unranked = np.isin(publications, typed)
    print(f"{typed.shape[0]:,} works of type {', '.join(RANK_WITHOUT)} in {works_path}; {int(unranked.sum()):,} of them are publications "
          f"of the graph and are left out of the ranking ({time.time() - t0:.0f}s)", flush=True)
    del typed


# ------------------------------------------------------------------ terms: topics and subfields from the vocabulary, keywords as they appear
terms = []                 # term id -> dict
topic_term = {}            # "T11464" -> term id
subfield_term = {}         # subfield name -> term id
keyword_term = {}          # lowercase keyword -> term id
topic_subfield = {}        # "T11464" -> subfield term id


def new_term(**rec):
    rec.setdefault("id", ""); rec.setdefault("subfield", ""); rec.setdefault("field", ""); rec.setdefault("domain", "")
    terms.append(rec)
    return len(terms) - 1


with gzip.open(vocab_path, "rt", encoding="utf-8", newline="\n") as f:
    next(f)                # header: topic_id, name, subfield, field, domain
    for line in f:
        tid, name, sf, field, domain = (line.rstrip("\n").split("\t") + ["", "", "", ""])[:5]
        topic_term[tid] = new_term(name=name, kind="topic", id=tid, subfield=sf, field=field, domain=domain)
        if sf and sf not in subfield_term:
            subfield_term[sf] = new_term(name=sf, kind="subfield", field=field, domain=domain)
        topic_subfield[tid] = subfield_term.get(sf)
print(f"{len(topic_term):,} topics, {len(subfield_term):,} subfields from {vocab_path}", flush=True)

# ------------------------------------------------------------------ pass 1: stream the works, spill (author, term) keys by author range
# The rows are read in batches: which of them are publications of the graph is one array lookup per batch, and the
# kept rows are only collected (their authors, their terms); the pairs are formed with array operations in flush().
part_files = [(open(os.path.join(tmp_dir, f"keys_{p}.bin"), "wb"), open(os.path.join(tmp_dir, f"years_{p}.bin"), "wb"),
               open(os.path.join(tmp_dir, f"ranked_{p}.bin"), "wb")) for p in range(N_PARTITIONS)]
term_pubs = np.zeros(1 << TERM_BITS, dtype=np.int64)     # publications per term (those the ranking counts)
buf_authors, buf_authors_n = array.array("i"), array.array("i")     # collected rows: their authors, authors per row
buf_terms, buf_terms_n = array.array("i"), array.array("i")         # their terms, terms per row
buf_years = array.array("h")
buf_ranked = array.array("b")                                       # per row: 1 = the publication counts in the ranking
buffered = 0                                                        # pairs the collected rows expand to
n_rows = n_pubs = n_pubs_ranked = n_pairs = n_other_works = 0
NO_WORK = -(1 << 62)


def work_number(row):
    if len(row) != 5:
        return NO_WORK
    try:
        return int(row[0])
    except ValueError:
        return NO_WORK


def flush():
    """Pair every author of a collected row with every term of that row and append the pairs (key = author and
    term, the year of the publication, and whether it counts in the ranking) to the files of their author ranges."""
    global buffered
    if not len(buf_years):
        return
    authors_n = np.frombuffer(buf_authors_n, dtype=np.int32).astype(np.int64)
    terms_n = np.frombuffer(buf_terms_n, dtype=np.int32).astype(np.int64)
    row_authors = np.frombuffer(buf_authors, dtype=np.int32).astype(np.int64)
    row_terms = np.frombuffer(buf_terms, dtype=np.int32).copy()
    row_years = np.frombuffer(buf_years, dtype=np.int16).copy()
    row_ranked = np.frombuffer(buf_ranked, dtype=np.int8).astype(np.uint8)
    for buf in (buf_authors, buf_authors_n, buf_terms, buf_terms_n, buf_years, buf_ranked):   # copied: the buffers can be emptied
        del buf[:]
    counts = np.bincount(row_terms[np.repeat(row_ranked, terms_n) > 0])
    term_pubs[:counts.shape[0]] += counts
    reps = np.repeat(terms_n, authors_n)                               # per author entry: the number of terms of its row
    authors = np.repeat(row_authors, reps)                             # per pair
    first_term = np.repeat(np.cumsum(terms_n) - terms_n, authors_n)    # per author entry: where the terms of its row start
    first_pair = np.cumsum(reps) - reps                                # per author entry: its first pair
    terms = row_terms[np.repeat(first_term - first_pair, reps) + np.arange(authors.shape[0], dtype=np.int64)]
    years = np.repeat(np.repeat(row_years, authors_n), reps)
    ranked = np.repeat(np.repeat(row_ranked, authors_n), reps)
    assert authors.shape[0] == buffered
    keys = (authors << TERM_BITS) | terms
    ranges = authors * N_PARTITIONS // N
    del authors, terms, reps, first_term, first_pair
    order = np.argsort(ranges, kind="stable")
    bounds = np.searchsorted(ranges[order], np.arange(N_PARTITIONS + 1))
    keys, years, ranked = keys[order], years[order], ranked[order]
    for p in range(N_PARTITIONS):
        lo, hi = int(bounds[p]), int(bounds[p + 1])
        if hi > lo:
            part_files[p][0].write(keys[lo:hi].tobytes()); part_files[p][1].write(years[lo:hi].tobytes())
            part_files[p][2].write(ranked[lo:hi].tobytes())
    buffered = 0


unzip, readers = direct_zcat(topics_path)
with io.TextIOWrapper(unzip.stdout, encoding="utf-8", newline="\n") as f:
    next(f)                # header: work_id, year, orcids, topics, keywords
    while True:
        lines = f.readlines(1 << 25)              # about 32 MB of text
        if not lines:
            break
        rows = [line.rstrip("\n").split("\t") for line in lines]
        works = np.fromiter(map(work_number, rows), dtype=np.int64, count=len(rows))
        at = np.minimum(np.searchsorted(publications, works), max(M - 1, 0))
        member = publications[at] == works if M else np.zeros(len(rows), dtype=bool)   # a publication of the graph? (not: type, second record of a paper, ...)
        n_other_works += int((works != NO_WORK).sum()) - int(member.sum())
        kept = np.flatnonzero(member)
        for row, p, left_out in zip([rows[i] for i in kept.tolist()], by_work[at[kept]].tolist(), unranked[at[kept]].tolist()):     # p: the publication number
            try:
                year = int(row[1]); year = year if 0 < year < 32767 else 0
            except (TypeError, ValueError):
                year = 0

            tids = set()
            for item in row[3].split(";"):
                tid = item.split(":")[0]
                t = topic_term.get(tid)
                if t is not None:
                    tids.add(t)
                    sf = topic_subfield.get(tid)
                    if sf is not None:
                        tids.add(sf)
            for item in row[4].split(";"):
                name, _, score = item.rpartition(":")
                try:
                    if not name or float(score) < KEYWORD_MIN_SCORE:
                        continue
                except ValueError:
                    continue
                key = name.lower()
                t = keyword_term.get(key)
                if t is None:
                    t = keyword_term[key] = new_term(name=name, kind="keyword")
                    if len(terms) >= (1 << TERM_BITS):
                        raise SystemExit("more terms than TERM_BITS allows")
                tids.add(t)
            if not tids:
                continue
            aids = set(pub_authors[pub_authors_off[p]:pub_authors_off[p + 1]].tolist())   # an author listed twice counts once
            n_pubs += 1
            n_pubs_ranked += not left_out
            buf_ranked.append(0 if left_out else 1)
            buf_authors.extend(aids); buf_authors_n.append(len(aids))
            buf_terms.extend(tids); buf_terms_n.append(len(tids))
            buf_years.append(year)
            buffered += len(aids) * len(tids)
        before = n_rows
        n_rows += len(rows)
        if buffered >= FLUSH:
            n_pairs += buffered
            flush()
        if n_rows // 5_000_000 != before // 5_000_000:
            print(f"  {n_rows:,} rows, {n_pubs:,} publications, {n_pairs + buffered:,} author-term pairs, {len(terms):,} terms ({time.time() - t0:.0f}s)", flush=True)
if any(process.wait() != 0 for process in readers):
    raise SystemExit(f"reading {topics_path} failed")
n_pairs += buffered
flush()
for p in range(N_PARTITIONS):
    for f in part_files[p]:
        f.close()
T = len(terms)
print(f"pass 1: {n_rows:,} rows, {n_pubs:,} publications ({n_pubs_ranked:,} counted in the ranking), {n_pairs:,} raw pairs, {T:,} terms "
      f"({len(keyword_term):,} keywords with score >= {KEYWORD_MIN_SCORE}); {n_other_works:,} works that are not publications of the graph; "
      f"{time.time() - t0:.0f}s", flush=True)
del publications, by_work, pub_authors, pub_authors_off, unranked

# ------------------------------------------------------------------ pass 2: aggregate every author range; count the pairs per author and per term
TERM_MASK = (1 << TERM_BITS) - 1
terms_of_author = np.zeros(N, dtype=np.int64)     # filled in pass 3, when the kept terms are known
authors_of_term = np.zeros(T, dtype=np.int64)     # pairs of the layout by term (the ranking)
pairs_of_term = np.zeros(T, dtype=np.int64)       # pairs of the layout by author (every publication)
part_pairs = []
for p in range(N_PARTITIONS):
    keys = np.fromfile(os.path.join(tmp_dir, f"keys_{p}.bin"), dtype=np.int64)
    years = np.fromfile(os.path.join(tmp_dir, f"years_{p}.bin"), dtype=np.int16)
    ranked = np.fromfile(os.path.join(tmp_dir, f"ranked_{p}.bin"), dtype=np.uint8)
    for kind in ("keys", "years", "ranked"):
        os.remove(os.path.join(tmp_dir, f"{kind}_{p}.bin"))
    part_pairs.append(0)
    if keys.shape[0] == 0:
        continue
    order = np.argsort(keys, kind="stable")
    keys = keys[order]; years = years[order]; ranked = ranked[order]; del order
    starts = np.flatnonzero(np.concatenate(([True], keys[1:] != keys[:-1])))
    counts = np.minimum(np.diff(np.append(starts, keys.shape[0])), 65535).astype(np.uint16)
    rcounts = np.minimum(np.add.reduceat(ranked.astype(np.int64), starts), 65535).astype(np.uint16)   # the same without the left out publications
    ryears = np.maximum.reduceat(np.where(ranked > 0, years, 0).astype(np.int16), starts)
    years = np.maximum.reduceat(years, starts)
    keys = keys[starts]; del starts, ranked
    pairs_of_term += np.bincount(keys & TERM_MASK, minlength=T)
    authors_of_term += np.bincount((keys & TERM_MASK)[rcounts > 0], minlength=T)
    for kind, values in (("keys", keys), ("counts", counts), ("years", years), ("rcounts", rcounts), ("ryears", ryears)):
        np.save(os.path.join(tmp_dir, f"agg_{kind}_{p}.npy"), values)
    part_pairs[p] = int(keys.shape[0])
    del keys, counts, years, rcounts, ryears
    print(f"  author range {p + 1}/{N_PARTITIONS} aggregated: {part_pairs[p]:,} pairs ({time.time() - t0:.0f}s)", flush=True)
# the keywords with fewer than KEYWORD_MIN_AUTHORS authors in the ranking are dropped here: the kept terms are numbered anew
n_keywords_all = len(keyword_term)
term_pubs = term_pubs[:T]
remap = None                         # old term id -> new term id, -1 = dropped
if KEYWORD_MIN_AUTHORS > 0:
    keep = np.array([rec["kind"] != "keyword" for rec in terms], dtype=bool) | (authors_of_term >= KEYWORD_MIN_AUTHORS)
    remap = np.full(T, -1, dtype=np.int32)
    remap[keep] = np.arange(int(keep.sum()), dtype=np.int32)
    terms = [rec for rec, kept in zip(terms, keep.tolist()) if kept]
    authors_of_term, pairs_of_term, term_pubs = authors_of_term[keep], pairs_of_term[keep], term_pubs[keep]
    print(f"  keywords with at least {KEYWORD_MIN_AUTHORS:,} authors: {sum(rec['kind'] == 'keyword' for rec in terms):,} of {n_keywords_all:,} kept; "
          f"{len(terms):,} of {T:,} terms", flush=True)
    T = len(terms)
    del keep
n_keywords = sum(rec["kind"] == "keyword" for rec in terms)
P = int(pairs_of_term.sum())         # pairs of the layout by author: every publication counts
R = int(authors_of_term.sum())       # pairs of the layout by term: those with a publication the ranking counts
del pairs_of_term


def new_array(name, dtype, size):
    return np.lib.format.open_memmap(os.path.join(out_dir, name + ".npy"), mode="w+", dtype=dtype, shape=(size,))


# ------------------------------------------------------------------ pass 3: layout by author (strongest term first), spill by term range
out_terms, out_counts, out_years = new_array("author_terms", np.int32, P), new_array("author_counts", np.uint16, P), new_array("author_years", np.int16, P)
spill = [[open(os.path.join(tmp_dir, f"term_{kind}_{q}.bin"), "wb") for kind in ("terms", "authors", "counts", "years")] for q in range(N_PARTITIONS)]
pos = 0
for p in range(N_PARTITIONS):
    if part_pairs[p] == 0:
        continue
    keys = np.load(os.path.join(tmp_dir, f"agg_keys_{p}.npy")); counts = np.load(os.path.join(tmp_dir, f"agg_counts_{p}.npy")); years = np.load(os.path.join(tmp_dir, f"agg_years_{p}.npy"))
    rcounts = np.load(os.path.join(tmp_dir, f"agg_rcounts_{p}.npy")); ryears = np.load(os.path.join(tmp_dir, f"agg_ryears_{p}.npy"))
    for kind in ("keys", "counts", "years", "rcounts", "ryears"):
        os.remove(os.path.join(tmp_dir, f"agg_{kind}_{p}.npy"))
    term_ids = (keys & TERM_MASK).astype(np.int32)
    author_ids = (keys >> TERM_BITS).astype(np.int32)
    del keys
    if remap is not None:
        term_ids = remap[term_ids]
        kept = term_ids >= 0
        term_ids, author_ids, counts, years, rcounts, ryears = (a[kept] for a in (term_ids, author_ids, counts, years, rcounts, ryears))
        del kept
    terms_of_author += np.bincount(author_ids, minlength=N)
    # for the layout by term: the pairs the ranking counts, in author order, split by term range (stable, so a term's
    # authors stay in author order), with the count and the newest year of the counted publications
    ranges = term_ids.astype(np.int64) * N_PARTITIONS // T
    in_ranking = rcounts > 0
    for q in np.unique(ranges[in_ranking]).tolist():
        pick = in_ranking & (ranges == q)
        spill[q][0].write(term_ids[pick].tobytes()); spill[q][1].write(author_ids[pick].tobytes())
        spill[q][2].write(rcounts[pick].tobytes()); spill[q][3].write(ryears[pick].tobytes())
    del ranges, in_ranking, rcounts, ryears
    order = np.lexsort((-years.astype(np.int32), -counts.astype(np.int32), author_ids))
    n = order.shape[0]
    out_terms[pos:pos + n] = term_ids[order]; out_counts[pos:pos + n] = counts[order]; out_years[pos:pos + n] = years[order]
    pos += n
    del order, term_ids, author_ids, counts, years
assert pos == P
for a in (out_terms, out_counts, out_years):
    a.flush()
del out_terms, out_counts, out_years
author_off = np.zeros(N + 1, dtype=np.int64)
author_off[1:] = np.cumsum(terms_of_author)
assert author_off[N] == P
np.save(os.path.join(out_dir, "author_off.npy"), author_off)
del author_off, terms_of_author
for files in spill:
    for f in files:
        f.close()
print(f"  layout by author written: {P:,} pairs ({time.time() - t0:.0f}s)", flush=True)

# ------------------------------------------------------------------ pass 4: layout by term, strongest authors first
term_off = np.zeros(T + 1, dtype=np.int64)
term_off[1:] = np.cumsum(authors_of_term)
np.save(os.path.join(out_dir, "term_off.npy"), term_off)
out_authors, out_counts, out_years = new_array("term_authors", np.int32, R), new_array("term_counts", np.uint16, R), new_array("term_years", np.int16, R)
pos = 0
for q in range(N_PARTITIONS):
    names = [os.path.join(tmp_dir, f"term_{kind}_{q}.bin") for kind in ("terms", "authors", "counts", "years")]
    term_ids = np.fromfile(names[0], dtype=np.int32); author_ids = np.fromfile(names[1], dtype=np.int32)
    counts = np.fromfile(names[2], dtype=np.uint16); years = np.fromfile(names[3], dtype=np.int16)
    for name in names:
        os.remove(name)
    order = np.lexsort((-counts.astype(np.int32), term_ids))
    n = order.shape[0]
    if n:
        assert pos == term_off[int(term_ids[order[0]])]
    out_authors[pos:pos + n] = author_ids[order]; out_counts[pos:pos + n] = counts[order]; out_years[pos:pos + n] = years[order]
    pos += n
    del order, term_ids, author_ids, counts, years
assert pos == R
for a in (out_authors, out_counts, out_years):
    a.flush()
del out_authors, out_counts, out_years
os.rmdir(tmp_dir)

for t, rec in enumerate(terms):
    rec["n_authors"] = int(authors_of_term[t]); rec["n_pubs"] = int(term_pubs[t])
json.dump(terms, open(os.path.join(out_dir, "terms.json"), "w"), ensure_ascii=False)
meta = {"terms": T, "topics": len(topic_term), "subfields": len(subfield_term), "keywords": n_keywords, "keyword_min_score": KEYWORD_MIN_SCORE,
        "keyword_min_authors": KEYWORD_MIN_AUTHORS, "keywords_before_minimum": n_keywords_all,
        "publications": n_pubs, "publications_ranked": n_pubs_ranked, "ranking_without_types": RANK_WITHOUT,
        "author_term_pairs": P, "term_author_pairs": R, "authors": N, "graph": os.path.abspath(graph_dir),
        "source": os.path.abspath(topics_path), "source_mtime": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(os.path.getmtime(topics_path))),
        "works": os.path.abspath(works_path) if RANK_WITHOUT else None,
        "built": time.strftime("%Y-%m-%d %H:%M:%S"), "format": 2, "author_layout": True}
json.dump(meta, open(os.path.join(out_dir, "meta.json"), "w"), indent=1)
if PACK:
    import db_topics_pack                        # next to this script
    db_topics_pack.pack(out_dir, out_dir)
total = sum(os.path.getsize(os.path.join(out_dir, f)) for f in os.listdir(out_dir))
print(f"Author-topic table built in {out_dir}: {T:,} terms, {P:,} author-term pairs ({R:,} in the ranking by term), {total / 2**30:.2f} GB, {time.time() - t0:.0f}s")
