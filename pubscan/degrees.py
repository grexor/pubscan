"""How many steps of co-authorship lie between two researchers (action path of index.py).

pubScan <https://pubscan.org> - Copyright (C) 2025-2026 Gregor Rot
Free software under the GNU Affero General Public License, version 3 (LICENCE.md), with the additional
attribution terms of NOTICE.md: the pubScan notice with its link stays visible in the user interface.

A step is a publication both have written. The search goes out from both researchers at once, always on the side with
less to read, one step at a time, until the two sides meet: the path found is a shortest one. Publications with more
than MAX_PAPER_AUTHORS authors (with an ORCID iD) do not count, because the hundreds of authors of a consortium paper
need not know each other; only when there is no path without them they are used, and the answer says so.

Several paths are found by searching again without the people in the middle of the paths found before, as long as the
distance stays the same: the paths have nobody in common but the two ends. OpenAlex sometimes mixes namesakes, and a
shortest path likes to go through such an error; paths that agree without sharing anybody are the better evidence.
"""
import time
import numpy as np

MAX_PAPER_AUTHORS = 25
MAX_PATHS = 5
TIME_FOR_MORE = 1.5        # seconds after which no further path is looked for
LINK_PAPERS = 3            # publications named for a step


def _pieces(offsets, values, ids):
    """The lists of all ids one after the other, and for every entry the position of its id."""
    start = offsets[ids].astype(np.int64)
    length = offsets[ids + 1].astype(np.int64) - start
    total = int(length.sum())
    owner = np.repeat(np.arange(ids.shape[0]), length)
    at = np.arange(total) - np.repeat(np.cumsum(length) - length, length) + np.repeat(start, length)
    return values[at], owner


def _excluded(graph):
    """Sorted keys (author * publications + publication) of the pairs that do not count: openalex/exclusions.tab and
    every publication of a hidden author."""
    keys = [int(a) * graph.n_pubs + pubs.astype(np.int64) for a, pubs in list(graph.excluded_pubs.items())]
    return np.sort(np.concatenate(keys)) if keys else np.zeros(0, np.int64)


def shortest(graph, a, b, limit, avoid=(), excluded=None):
    """Author ids of a shortest path from a to b, or None. limit: most authors of a publication, None for no limit;
    avoid: authors the path must not use."""
    if a == b:
        return [a]
    excluded = _excluded(graph) if excluded is None else excluded
    ends = (a, b)
    # per side, for every author: the author one step closer to the end, plus 1 (0: not reached yet). Zeroed memory is
    # only taken up where it is written to
    before = [np.zeros(graph.n_authors, np.int32) for _ in ends]
    paper_size = [np.zeros(graph.n_authors, np.int32) for _ in ends]
    read = [np.zeros(graph.n_pubs, bool) for _ in ends]
    front = [np.array([end], dtype=np.int64) for end in ends]
    for side in (0, 1):
        before[side][ends[side]] = ends[side] + 1
        if len(avoid):
            before[side][np.asarray(avoid, dtype=np.int64)] = -1      # taken: never reached, never met
    while front[0].shape[0] and front[1].shape[0]:
        work = [int((graph.author_pubs_off[f + 1].astype(np.int64) - graph.author_pubs_off[f]).sum()) for f in front]
        side = 0 if work[0] <= work[1] else 1
        pubs, owner = _pieces(graph.author_pubs_off, graph.author_pubs, front[side])
        pubs, source = pubs.astype(np.int64), front[side][owner]
        size = graph.pub_authors_off[pubs + 1].astype(np.int64) - graph.pub_authors_off[pubs]
        keep = (size > 1) & ~read[side][pubs]
        if limit is not None:
            keep &= size <= limit
        if excluded.shape[0]:
            keep &= ~np.isin(source * graph.n_pubs + pubs, excluded)
        pubs, source, size = pubs[keep], source[keep], size[keep]
        pubs, first = np.unique(pubs, return_index=True)
        source, size = source[first], size[first]
        read[side][pubs] = True
        order = np.argsort(size, kind="stable")          # small papers first: an author is reached through the smallest
        pubs, source, size = pubs[order], source[order], size[order]
        authors, owner = _pieces(graph.pub_authors_off, graph.pub_authors, pubs)
        authors = authors.astype(np.int64)
        keep = before[side][authors] == 0
        if excluded.shape[0]:
            keep &= ~np.isin(authors * graph.n_pubs + pubs[owner], excluded)
        authors, owner = authors[keep], owner[keep]
        authors, first = np.unique(authors, return_index=True)
        owner = owner[first]
        before[side][authors] = source[owner] + 1
        paper_size[side][authors] = size[owner]
        front[side] = authors
        met = authors[before[1 - side][authors] > 0]
        if met.shape[0]:
            middle = int(met[np.argmin(paper_size[0][met].astype(np.int64) + paper_size[1][met])])
            path = [middle]
            while path[0] != a:
                path.insert(0, int(before[0][path[0]]) - 1)
            while path[-1] != b:
                path.append(int(before[1][path[-1]]) - 1)
            return path
    return None


def paths(graph, a, b):
    """(paths, whether publications of any size were needed): shortest paths with nobody in common but a and b."""
    started = time.monotonic()
    excluded = _excluded(graph)
    limit = MAX_PAPER_AUTHORS
    path = shortest(graph, a, b, limit, excluded=excluded)
    if path is None:
        limit = None
        path = shortest(graph, a, b, limit, excluded=excluded)
    if path is None:
        return [], False
    found = [path]
    while len(path) > 2 and len(found) < MAX_PATHS and time.monotonic() - started < TIME_FOR_MORE:
        avoid = [person for one in found for person in one[1:-1]]
        path = shortest(graph, a, b, limit, avoid, excluded)
        if path is None or len(path) > len(found[0]):
            break
        found.append(path)
    return found, limit is None


def person(graph, a):
    record = {"orcid": graph.orcid(a), "name": graph.name(a), "n": int(graph.pubs(a).shape[0])}
    affiliation = graph.affiliation(a)
    if affiliation:
        record["aff"], record["cc"], record["aff_year"] = affiliation
    return record


def link(graph, a, b, any_size):
    """The publications two people share: how many count, and the ones with the fewest authors."""
    shared = np.intersect1d(graph.pubs(a), graph.pubs(b)).tolist()
    counted = sorted((graph.authors_count(p), -p) for p in shared)
    if not any_size:
        counted = [c for c in counted if c[0] <= MAX_PAPER_AUTHORS]
    chosen = counted[:LINK_PAPERS]
    records = graph.records([-p for _, p in chosen])
    return {"n": len(counted), "papers": [dict(record, authors=size) for record, (size, _) in zip(records, chosen)]}


def answer(graph, a, b):
    found, any_size = paths(graph, a, b)
    return {"a": person(graph, a), "b": person(graph, b), "steps": len(found[0]) - 1 if found else None,
            "limit": MAX_PAPER_AUTHORS, "any_size": any_size,
            "paths": [{"people": [person(graph, p) for p in path],
                       "links": [link(graph, p, q, any_size) for p, q in zip(path, path[1:])]} for path in found]}
