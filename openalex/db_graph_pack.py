"""Pack the graph files of db_graph.py into format 3: the same data in less memory, read as fast.

usage: python db_graph_pack.py <graph folder (format 2)> <output folder>

The server holds the graph in memory (memory-mapped), so its size is memory. Four of the files per publication
take more room than their values need:

  pub_authors_off.npy  uint32 instead of int64 (the number of publication-author pairs is below 2**32)
  pub_work.npy         -> pub_work_lo.npy (uint32) and pub_work_hi.npy (uint8): work id = lo + (hi << 32)
  pub_pmid.npy         -> pub_pmid_bits.npy (uint8: bit p & 7 of byte p >> 3 says that publication p has a PubMed
                          id), pub_pmid_values.npy (int32: the ids, in the order of the publications) and
                          pub_pmid_rank.npy (uint32: per 512 publications, how many ids stand before them)
  pub_year.npy         -> "year_starts" in meta.json: [[year, first publication], ...]. The publications are in the
                          order of their dates, so the year of a publication follows from its number.

Every other file of the folder is the same and is linked into the output folder (a hard link: no second copy on
disk or in memory; copied when linking is not possible). meta.json says "format": 3. pubscan/graph.py reads both
formats; the scripts that build on a graph (db_topics.py, db_names.py, db_affiliations.py, sitemap.py) read the
files they use from either folder, except db_topics.py, which needs pub_work.npy of format 2: pack as the last step.
Everything written is read back and compared with the source before the script ends.
"""
import sys
import os
import json
import shutil
import time
import numpy as np

REPLACED = ("pub_authors_off.npy", "pub_work.npy", "pub_pmid.npy", "pub_year.npy")


def pack(src, dst):
    t0 = time.time()
    meta = json.load(open(os.path.join(src, "meta.json")))
    if meta.get("format") != 2:
        sys.exit(f"{src}: format {meta.get('format')}, expected the format 2 of db_graph.py")
    if os.path.abspath(src) == os.path.abspath(dst):
        sys.exit("the output folder must be another folder")
    os.makedirs(dst, exist_ok=True)
    load = lambda name: np.load(os.path.join(src, name + ".npy"), mmap_mode="r")
    save = lambda name, a: np.save(os.path.join(dst, name + ".npy"), a)

    off = np.asarray(load("pub_authors_off"))
    if int(off[-1]) >= 1 << 32 or int(off.min()) < 0:
        sys.exit("pub_authors_off: an offset outside 0..2**32-1, the graph cannot be packed")
    save("pub_authors_off", off.astype(np.uint32))
    M = int(off.shape[0]) - 1

    work = np.asarray(load("pub_work"))
    if int(work.min()) < 0 or int(work.max()) >= 1 << 40:
        sys.exit("pub_work: a work id outside 0..2**40-1, the graph cannot be packed")
    save("pub_work_lo", (work & 0xFFFFFFFF).astype(np.uint32))
    save("pub_work_hi", (work >> 32).astype(np.uint8))

    pmid = np.asarray(load("pub_pmid"))
    has = pmid != 0
    bits = np.packbits(has, bitorder="little")
    bits = np.concatenate([bits, np.zeros(-bits.shape[0] % 64 + 64, dtype=np.uint8)])     # whole blocks, one spare
    per_block = np.add.reduceat(has.astype(np.int64), np.arange(0, M, 512)) if M else np.zeros(0, dtype=np.int64)
    rank = np.zeros(bits.shape[0] // 64 + 1, dtype=np.uint32)
    rank[1:per_block.shape[0] + 1] = np.cumsum(per_block)
    rank[per_block.shape[0] + 1:] = rank[per_block.shape[0]]
    save("pub_pmid_bits", bits)
    save("pub_pmid_rank", rank)
    save("pub_pmid_values", pmid[has])

    year = np.asarray(load("pub_year"))
    if M and bool((np.diff(year.astype(np.int32)) < 0).any()):
        sys.exit("pub_year: the publications are not in the order of their years, the graph cannot be packed")
    firsts = np.concatenate([[0], np.flatnonzero(np.diff(year)) + 1]) if M else np.zeros(0, dtype=np.int64)
    year_starts = [[int(year[i]), int(i)] for i in firsts.tolist()]

    for name in sorted(os.listdir(src)):
        if name in REPLACED or name == "meta.json" or os.path.isdir(os.path.join(src, name)):
            continue
        target = os.path.join(dst, name)
        if os.path.exists(target):
            os.remove(target)
        try:
            os.link(os.path.join(src, name), target)
        except OSError:
            shutil.copy2(os.path.join(src, name), target)
    meta.update({"format": 3, "year_starts": year_starts, "packed": time.strftime("%Y-%m-%d %H:%M:%S"),
                 "packing": {"publications": M, "with_pmid": int(has.sum()), "years": len(year_starts)}})
    json.dump(meta, open(os.path.join(dst, "meta.json"), "w"), indent=1)

    # read back and compare
    back = lambda name: np.load(os.path.join(dst, name + ".npy"), mmap_mode="r")
    assert np.array_equal(back("pub_authors_off"), off)
    assert np.array_equal(back("pub_work_lo").astype(np.int64) | (back("pub_work_hi").astype(np.int64) << 32), work)
    b = np.unpackbits(np.asarray(back("pub_pmid_bits")), bitorder="little")[:M].astype(bool)
    again = np.zeros(M, dtype=np.int32)
    again[b] = back("pub_pmid_values")
    assert np.array_equal(again, pmid)
    r = back("pub_pmid_rank")
    assert np.array_equal(r[:per_block.shape[0]], (np.cumsum(per_block) - per_block).astype(np.uint32))
    starts = np.array([s for _, s in year_starts] + [M], dtype=np.int64)
    assert np.array_equal(np.repeat(np.array([y for y, _ in year_starts], dtype=year.dtype), np.diff(starts)), year)
    size = lambda folder: sum(os.path.getsize(os.path.join(folder, f)) for f in os.listdir(folder) if os.path.isfile(os.path.join(folder, f)))
    print(f"Graph packed in {dst}: {size(dst) / 2**30:.2f} GB instead of {size(src) / 2**30:.2f} GB, "
          f"{M:,} publications, {int(has.sum()):,} with a PubMed id, {len(year_starts)} years, read back and compared ({time.time() - t0:.0f}s)")


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    pack(sys.argv[1], sys.argv[2])
