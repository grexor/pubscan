"""
Citation counts that are wrong in the OpenAlex release (for example 801,217 instead of 9): the publications where an error is
likely are asked for again at api.openalex.org, and the count of today is kept where the release has far more.

Usage: python citations_check.py <citations.npy> <graph dir> <output .tab>

Asked for: publications of pubScan with at least LOW citations and a low field-weighted impact (FWCI below 3) or none, and all with at
least HIGH citations, at most MAX_REQUESTS * 100 (the free limit of OpenAlex is 1,000 requests a day), the most cited first.
Written: all answers to <output>.all, and to <output> the corrections (work_id, release, now): release >= FACTOR * now.
Publications that OpenAlex does not return any more keep their count. An interrupted run goes on from <output>.all.
"""
import concurrent.futures, json, os, sys, time, urllib.error, urllib.request
import numpy as np

LOW, HIGH, FWCI, FACTOR, MAX_REQUESTS = 300, 2000, 3, 2, 950
URL = "https://api.openalex.org/works?per-page=100&select=id,cited_by_count&filter=ids.openalex:"


def ask(works):
    for attempt in range(5):
        try:
            with urllib.request.urlopen(URL + "|".join(f"W{w}" for w in works), timeout=60) as r:
                return {int(x["id"].rsplit("W", 1)[1]): x["cited_by_count"] for x in json.load(r)["results"]}
        except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
            if attempt == 4:
                raise
            time.sleep(2 * 2 ** attempt)


if __name__ == "__main__":
    path, graph_dir, out = sys.argv[1:4]
    a = np.load(path, mmap_mode="r")
    found = []
    for lo in range(0, len(a), 20_000_000):
        b = np.array(a[lo:lo + 20_000_000])
        found.append(b[(b["cited"] >= HIGH) | ((b["cited"] >= LOW) & ~(b["fwci"] >= FWCI))])
    b = np.concatenate(found)
    ours = np.load(os.path.join(graph_dir, "pub_work_lo.npy")).astype(np.int64) | (np.load(os.path.join(graph_dir, "pub_work_hi.npy")).astype(np.int64) << 32)
    b = b[np.isin(b["work"], ours[np.isin(ours, b["work"])])]
    del ours
    b = b[np.argsort(-b["cited"], kind="stable")]
    release = dict(zip(b["work"].tolist(), b["cited"].tolist()))
    now = {}
    if os.path.exists(out + ".all"):
        for line in open(out + ".all"):
            w, _, n = line.rstrip("\n").split("\t")
            if w != "work_id":
                now[int(w)] = int(n) if n else None
    todo = [w for w in release if w not in now]
    print(f"{len(release):,} publications to check, {len(todo):,} to ask for", flush=True)
    todo = [todo[i:i + 100] for i in range(0, len(todo), 100)]
    print(f"{len(todo)} requests, {max(0, len(todo) - MAX_REQUESTS)} of them left out", flush=True)
    with concurrent.futures.ThreadPoolExecutor(4) as pool, open(out + ".all", "a") as log:
        for works, answer in zip(todo, pool.map(ask, todo[:MAX_REQUESTS])):
            for w in works:
                now[w] = answer.get(w)
                log.write(f"{w}\t{release[w]}\t{'' if now[w] is None else now[w]}\n")
            log.flush()
    wrong = [w for w in release if now.get(w) is not None and release[w] >= FACTOR * now[w]]
    with open(out + ".tmp", "w") as f:
        f.write("work_id\trelease\tnow\n" + "".join(f"{w}\t{release[w]}\t{now[w]}\n" for w in wrong))
    os.replace(out + ".tmp", out)
    print(f"{sum(v is not None for v in now.values()):,} answers, {sum(v is None for v in now.values()):,} not at OpenAlex any more, {len(wrong):,} corrections")
