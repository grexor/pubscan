"""Pack the author-topic table of db_topics.py: the same pairs in 5 bytes instead of 8 (format 3).
db_topics.py does this itself as its last step; run by hand it packs a table that was built with PACK=0.

usage: python db_topics_pack.py <topics folder> [<output folder>]
       (without an output folder the files of the folder are replaced one by one)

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


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    pack(sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else sys.argv[1])
