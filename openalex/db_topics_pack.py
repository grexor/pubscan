"""Pack the author-topic table of db_topics.py: the same pairs in 5 bytes instead of 8 (format 3).
db_topics.py does this itself as its last step; run by hand it packs a table that was built with PACK=0.

usage: python db_topics_pack.py <topics folder> [<output folder>]
       (without an output folder the files of the folder are replaced one by one)
       python db_topics_pack.py runs <topics folder (format 3)> <output folder>
       (format 4: counts and years as runs, see the end of this text)

The table is held in memory by the server (memory-mapped), so its size is memory. The values need less room than
db_topics.py gives them:

  term_authors.npy, author_terms.npy   3 bytes instead of int32: {"lo": uint16, "hi": uint8}, value = lo + (hi << 16)
                                       (author ids and term ids are below 2**24)
  term_counts.npy, author_counts.npy   uint8 instead of uint16; 255 stands for a count of 255 or more, whose value is
                                       in <name>_over.npy (int32), at the position named in <name>_over_pos.npy
                                       (int64, ascending positions in the array; a few of 10,000 pairs)
  term_years.npy, author_years.npy     uint8 instead of int16: 0 = unknown, else year - YEAR_BASE, kept within
                                       1..255 (a year before YEAR_BASE + 1 reads as YEAR_BASE + 1, one after
                                       YEAR_BASE + 255 as YEAR_BASE + 255)

Order, offsets (term_off.npy, author_off.npy) and terms.json are unchanged; meta.json says "format": 3 and names
the year base. pubscan/topics.py reads both formats. Every chunk is decoded again and compared before it is kept.
The pass reads the whole table once, in chunks, and drops what it wrote from the page cache, so it can run next to
a serving pubScan.

Format 4 ("runs"). The authors of a term are sorted by their count, the terms of an author by count and year, so
equal values stand in a row. Instead of a value per pair the table then holds:

  term_run_pos.npy, term_run_val.npy     in place of term_counts.npy: where each run of equal counts begins (int64,
                                         with the number of pairs as a last entry; a run ends with its term) and
                                         its stored count (uint8)
  author_run_off.npy, author_runs.npy    in place of author_counts.npy and author_years.npy: the runs of an author
                                         (uint32 offsets) as {"count": uint8, "year": uint8, "len": uint8}; a run
                                         longer than 255 terms is stored as several

The counts of 255 or more stay in the *_over files, by position. Every other file is the same and is linked into
the output folder (a hard link: no second copy on disk or in memory). The result is decoded and compared with the
source, value by value, before the script ends. It holds two of the arrays in memory at a time (about 4 GB).
"""
import sys
import os
import json
import shutil
import time
import numpy as np

YEAR_BASE = 1789                  # stored year 1 = 1790 ... 255 = 2044
CHUNK = 16_000_000                # pairs per step
ID3 = np.dtype([("lo", "<u2"), ("hi", "u1")])
LAYOUTS = (("term_authors", "term_counts", "term_years"), ("author_terms", "author_counts", "author_years"))


def pack_ids(ids):
    out = np.empty(ids.shape[0], dtype=ID3)
    out["lo"] = ids & 0xFFFF
    out["hi"] = ids >> 16
    return out


def unpack_ids(packed):
    ids = packed["lo"].astype(np.int32)
    ids |= packed["hi"].astype(np.int32) << 16
    return ids


def pack_years(years):
    return np.where(years > 0, np.clip(years.astype(np.int32) - YEAR_BASE, 1, 255), 0).astype(np.uint8)


def drop_from_cache(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
        os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
    finally:
        os.close(fd)


def pack(src, dst):
    t0 = time.time()
    meta = json.load(open(os.path.join(src, "meta.json")))
    if meta.get("format") != 2:
        sys.exit(f"{src}: format {meta.get('format')}, expected the format 2 of db_topics.py")
    in_place = os.path.abspath(src) == os.path.abspath(dst)
    os.makedirs(dst, exist_ok=True)
    suffix = ".packed" if in_place else ""
    stats = {}
    for ids_name, counts_name, years_name in LAYOUTS:
        if not os.path.isfile(os.path.join(src, ids_name + ".npy")):
            continue                                                    # a table without the layout by author
        ids = np.load(os.path.join(src, ids_name + ".npy"), mmap_mode="r")
        counts = np.load(os.path.join(src, counts_name + ".npy"), mmap_mode="r")
        years = np.load(os.path.join(src, years_name + ".npy"), mmap_mode="r")
        n = int(ids.shape[0])
        paths = [os.path.join(dst, name + ".npy" + suffix) for name in (ids_name, counts_name, years_name)]
        out_ids = np.lib.format.open_memmap(paths[0], mode="w+", dtype=ID3, shape=(n,))
        out_counts = np.lib.format.open_memmap(paths[1], mode="w+", dtype=np.uint8, shape=(n,))
        out_years = np.lib.format.open_memmap(paths[2], mode="w+", dtype=np.uint8, shape=(n,))
        over_pos, over = [], []
        early = late = 0
        for lo in range(0, n, CHUNK):
            hi = min(lo + CHUNK, n)
            i, c, y = np.array(ids[lo:hi]), np.array(counts[lo:hi]), np.array(years[lo:hi])
            if i.size and (int(i.min()) < 0 or int(i.max()) >= 1 << 24):
                sys.exit(f"{ids_name}: an id outside 0..2**24-1, the table cannot be packed")
            packed = pack_ids(i)
            assert np.array_equal(unpack_ids(packed), i)
            big = np.flatnonzero(c >= 255)
            over_pos.append(big.astype(np.int64) + lo)
            over.append(c[big].astype(np.int32))
            stored_years = pack_years(y)
            known = y > 0
            early += int(np.count_nonzero(known & (y < YEAR_BASE + 1)))
            late += int(np.count_nonzero(y > YEAR_BASE + 255))
            exact = known & (y >= YEAR_BASE + 1) & (y <= YEAR_BASE + 255)
            assert np.array_equal(stored_years[exact].astype(np.int32) + YEAR_BASE, y[exact]) and not stored_years[~known].any()
            out_ids[lo:hi] = packed
            out_counts[lo:hi] = np.minimum(c, 255)
            out_years[lo:hi] = stored_years
            if (lo // CHUNK) % 8 == 7:
                for a in (out_ids, out_counts, out_years):
                    a.flush()
                for path in paths:
                    drop_from_cache(path)
        for a in (out_ids, out_counts, out_years):
            a.flush()
        del out_ids, out_counts, out_years, ids, counts, years
        for path in paths:
            drop_from_cache(path)
        over_pos = np.concatenate(over_pos) if over_pos else np.zeros(0, dtype=np.int64)
        over = np.concatenate(over) if over else np.zeros(0, dtype=np.int32)
        np.save(os.path.join(dst, counts_name + "_over_pos.npy"), over_pos)
        np.save(os.path.join(dst, counts_name + "_over.npy"), over)
        stats[ids_name] = {"pairs": n, "counts_255_or_more": int(over.shape[0]), "years_before_base": early, "years_after_range": late}
        print(f"  {ids_name}: {n:,} pairs packed, {over.shape[0]:,} counts of 255 or more, "
              f"{early:,} years before {YEAR_BASE + 1}, {late:,} after {YEAR_BASE + 255} ({time.time() - t0:.0f}s)", flush=True)
    if in_place:
        for names in LAYOUTS:
            for name in names:
                path = os.path.join(dst, name + ".npy")
                if os.path.isfile(path + suffix):
                    os.replace(path + suffix, path)
    else:
        for name in ("term_off.npy", "author_off.npy", "terms.json"):
            if os.path.isfile(os.path.join(src, name)):
                shutil.copy2(os.path.join(src, name), os.path.join(dst, name))
    meta.update({"format": 3, "year_base": YEAR_BASE, "packed": time.strftime("%Y-%m-%d %H:%M:%S"), "packing": stats})
    json.dump(meta, open(os.path.join(dst, "meta.json"), "w"), indent=1)
    total = sum(os.path.getsize(os.path.join(dst, f)) for f in os.listdir(dst))
    print(f"Author-topic table packed in {dst}: {total / 2**30:.2f} GB, {time.time() - t0:.0f}s")


RUN = np.dtype([("count", "u1"), ("year", "u1"), ("len", "u1")])
REPLACED_BY_RUNS = ("term_counts.npy", "author_counts.npy", "author_years.npy")


def run_starts(change, offsets, n):
    """Ascending positions where a run begins: where a value differs from the one before, and where a list begins."""
    starts = np.union1d(np.flatnonzero(change) + 1, np.asarray(offsets, dtype=np.int64))
    if n:
        starts = np.union1d(starts, [0])
    return starts[starts < n]


def pack_runs(src, dst):
    t0 = time.time()
    meta = json.load(open(os.path.join(src, "meta.json")))
    if meta.get("format") != 3:
        sys.exit(f"{src}: format {meta.get('format')}, expected the packed format 3")
    if os.path.abspath(src) == os.path.abspath(dst):
        sys.exit("the output folder must be another folder")
    os.makedirs(dst, exist_ok=True)
    load = lambda name: np.load(os.path.join(src, name + ".npy"), mmap_mode="r")
    stats = {}

    counts = np.asarray(load("term_counts"))
    n = int(counts.shape[0])
    starts = run_starts(counts[1:] != counts[:-1], load("term_off"), n)
    values = counts[starts]
    np.save(os.path.join(dst, "term_run_pos.npy"), np.concatenate([starts, [n]]).astype(np.int64))
    np.save(os.path.join(dst, "term_run_val.npy"), values)
    pos = np.load(os.path.join(dst, "term_run_pos.npy"))
    assert np.array_equal(np.repeat(np.load(os.path.join(dst, "term_run_val.npy")), np.diff(pos)), counts)
    stats["term_runs"] = int(starts.shape[0])
    print(f"  term_counts: {n:,} counts as {starts.shape[0]:,} runs ({time.time() - t0:.0f}s)", flush=True)
    del counts, starts, values, pos

    if os.path.isfile(os.path.join(src, "author_counts.npy")):
        counts, years, off = np.asarray(load("author_counts")), np.asarray(load("author_years")), np.asarray(load("author_off"))
        n = int(counts.shape[0])
        starts = run_starts((counts[1:] != counts[:-1]) | (years[1:] != years[:-1]), off, n)
        lengths = np.diff(np.concatenate([starts, [n]]))
        pieces = (lengths + 254) // 255                        # a run of more than 255 terms is stored as several
        ends = np.cumsum(pieces)
        runs = np.empty(int(ends[-1]) if ends.size else 0, dtype=RUN)
        runs["count"] = np.repeat(counts[starts], pieces)
        runs["year"] = np.repeat(years[starts], pieces)
        runs["len"] = 255
        runs["len"][ends - 1] = lengths - 255 * (pieces - 1)
        if runs.shape[0] >= 1 << 32:
            sys.exit("more than 2**32 runs, author_run_off needs a wider type")
        first = np.searchsorted(starts, off)                   # the run that begins an author's list (lists begin runs)
        before = np.concatenate([[0], ends])                   # stored runs before each run
        run_off = before[first].astype(np.uint32)
        np.save(os.path.join(dst, "author_runs.npy"), runs)
        np.save(os.path.join(dst, "author_run_off.npy"), run_off)
        back = np.load(os.path.join(dst, "author_runs.npy"), mmap_mode="r")
        back_off = np.load(os.path.join(dst, "author_run_off.npy"))
        assert np.array_equal(np.repeat(back["count"], back["len"]), counts) and np.array_equal(np.repeat(back["year"], back["len"]), years)
        covered = np.concatenate([[0], np.cumsum(back["len"], dtype=np.int64)])
        assert np.array_equal(covered[back_off], off)          # the runs of an author cover exactly the author's terms
        stats["author_runs"] = int(runs.shape[0])
        print(f"  author_counts, author_years: {n:,} pairs as {runs.shape[0]:,} runs ({time.time() - t0:.0f}s)", flush=True)
        del counts, years, runs, back, covered

    for name in sorted(os.listdir(src)):
        if name in REPLACED_BY_RUNS or name == "meta.json" or os.path.isdir(os.path.join(src, name)):
            continue
        target = os.path.join(dst, name)
        if os.path.exists(target):
            os.remove(target)
        try:
            os.link(os.path.join(src, name), target)
        except OSError:
            shutil.copy2(os.path.join(src, name), target)
    meta.update({"format": 4, "runs": stats, "runs_packed": time.strftime("%Y-%m-%d %H:%M:%S")})
    json.dump(meta, open(os.path.join(dst, "meta.json"), "w"), indent=1)
    size = lambda folder: sum(os.path.getsize(os.path.join(folder, f)) for f in os.listdir(folder) if os.path.isfile(os.path.join(folder, f)))
    print(f"Author-topic table with runs in {dst}: {size(dst) / 2**30:.2f} GB instead of {size(src) / 2**30:.2f} GB, decoded and compared ({time.time() - t0:.0f}s)")


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    if sys.argv[1] == "runs":
        if len(sys.argv) != 4:
            sys.exit(__doc__)
        pack_runs(sys.argv[2], sys.argv[3])
        sys.exit(0)
    pack(sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else sys.argv[1])
