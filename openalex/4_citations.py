"""Extract how often every publication is cited from the OpenAlex snapshot.

usage: python 4_citations.py [<output folder>]        (default: citations)

Reads all works of the snapshot and keeps, for every work with an ORCID iD on it (a superset of the
publications of the graph): the number of citations (cited_by_count), the citation impact adjusted for field,
type and year (fwci) and the percentile among the works of the same field, type and year. Writes
  citations.npy   records {work: int64, cited: int32, fwci: float32, percentile: float32}, sorted by work id;
                  a missing fwci or percentile is NaN

The lines are not JSON-parsed (the fields are cut out by a pattern); a line that does not fit the pattern is
parsed. WORKERS processes (default 4). Every snapshot file gives one part in <output folder>/parts; an interrupted
run continues with the files that are not done. The snapshot is read with direct I/O, so that hours of reading do
not push the data of a running server out of the page cache.
"""
import glob
import json
import multiprocessing as mp
import os
import re
import subprocess
import sys
import time

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = sys.argv[1] if len(sys.argv) > 1 else "citations"
PARTS = os.path.join(OUT, "parts")
WORKERS = int(os.environ.get("WORKERS", "4"))
FILES = sorted(glob.glob(os.path.join(HERE, "openalex-snapshot/data/works/updated_date=*/*.gz")))
FILES = FILES[:int(os.environ["LIMIT"])] if os.environ.get("LIMIT") else FILES
RECORD = np.dtype([("work", "<i8"), ("cited", "<i4"), ("fwci", "<f4"), ("percentile", "<f4")])
ORCID_MARK = b"https://orcid.org/"
WORK = re.compile(rb'\{"id":"https://openalex\.org/W(\d+)"')
FIELDS = re.compile(rb'"cited_by_count":(\d+),"counts_by_year":\[[^\]]*\],"apc_list":(?:null|\{[^{}]*\}),"apc_paid":(?:null|\{[^{}]*\}),'
                    rb'"fwci":(null|[-+.\deE]+),"citation_normalized_percentile":(?:null|\{"value":(null|[-+.\deE]+))')
NAN = float("nan")


def number(x):
    return NAN if x is None or x == b"null" else float(x)


def process(item):
    index, path = item
    part = os.path.join(PARTS, f"{index:05d}.npy")
    if os.path.exists(part):
        return index, 0, 0, True
    rows, parsed = [], 0
    dd = subprocess.Popen(["dd", "if=" + path, "iflag=direct", "bs=4M", "status=none"], stdout=subprocess.PIPE)
    unzip = subprocess.Popen(["gzip", "-dc"], stdin=dd.stdout, stdout=subprocess.PIPE, bufsize=1 << 20)
    dd.stdout.close()
    for line in unzip.stdout:
        if ORCID_MARK not in line:
            continue
        w, f = WORK.match(line), FIELDS.search(line)
        if w and f:
            rows.append((int(w[1]), int(f[1]), number(f[2]), number(f[3])))
        else:
            d = json.loads(line)
            p = d.get("citation_normalized_percentile") or {}
            fwci, value = d.get("fwci"), p.get("value")
            rows.append((int(d["id"].rsplit("W", 1)[1]), d.get("cited_by_count") or 0,
                         NAN if fwci is None else fwci, NAN if value is None else value))
            parsed += 1
    if unzip.wait() != 0 or dd.wait() != 0:
        raise RuntimeError("cannot read " + path)
    with open(part + ".tmp", "wb") as out:
        np.save(out, np.array(rows, dtype=RECORD))
    os.replace(part + ".tmp", part)
    return index, len(rows), parsed, False


if __name__ == "__main__":
    t0 = time.time()
    os.makedirs(PARTS, exist_ok=True)
    print(f"{len(FILES)} files, {WORKERS} workers", flush=True)
    size = [os.path.getsize(f) for f in FILES]
    read = total = slow = 0
    with mp.get_context("fork").Pool(WORKERS) as pool:
        for done, (index, n, parsed, skipped) in enumerate(pool.imap_unordered(process, list(enumerate(FILES))), 1):
            if skipped:
                continue
            read += size[index]; total += n; slow += parsed
            print(f"[{done}/{len(FILES)}] {n:,} works ({total:,} total, {slow:,} parsed), "
                  f"{read / 1e9:.1f} of {sum(size) / 1e9:.0f} GB, {time.time() - t0:.0f}s", flush=True)
    print("joining the parts ...", flush=True)
    names = [os.path.join(PARTS, f"{i:05d}.npy") for i in range(len(FILES))]
    first = np.load(names[0])
    a = np.empty(sum(len(np.load(n, mmap_mode="r")) for n in names), dtype=first.dtype)
    at = 0
    for n in names:
        part = np.load(n)
        a[at:at + len(part)] = part
        at += len(part)
    work = a["work"].copy()
    order = np.argsort(work, kind="stable")
    work = work[order]
    last = np.ones(len(a), dtype=bool)
    last[:-1] = work[1:] != work[:-1]                        # a work that is in two files: the newer record (the files are in order of date)
    del work
    order = order[last]
    out = np.lib.format.open_memmap(os.path.join(OUT, "citations.tmp.npy"), mode="w+", dtype=a.dtype, shape=(len(order),))
    cited = 0
    for lo in range(0, len(order), 10_000_000):              # in steps, to need less memory
        part = a[order[lo:lo + 10_000_000]]
        out[lo:lo + len(part)] = part
        cited += int(part["cited"].sum())
    out.flush()
    os.replace(os.path.join(OUT, "citations.tmp.npy"), os.path.join(OUT, "citations.npy"))
    print(f"Done. {len(order):,} works, {int((~last).sum()):,} repeats dropped, {cited:,} citations; {time.time() - t0:.0f}s", flush=True)
