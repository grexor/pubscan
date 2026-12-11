"""The share picture of an author: the co-authorship network as a 1200 x 630 PNG.

pubScan <https://pubscan.org> - Copyright (C) 2025-2026 Gregor Rot
Free software under the GNU Affero General Public License, version 3 (LICENCE.md), with the additional
attribution terms of NOTICE.md.

Sites and apps that show a preview of a link (LinkedIn, Bluesky, Slack, WhatsApp ...) run no scripts: they read
the address of a picture from the head of the page (og:image) and fetch it. The page of an author names
/card/<ORCID>.png, which the server answers with render(): the name, the affiliation and two numbers on the left,
the network on the right. The picture is only made when such an address is asked for, never for a visit of the page.

The network is the one the page shows (the records of the get_author_network response), drawn like the page draws
it (web/pubscan_layout.js): the area of a disc is proportional to the publications shared with the central author,
the clusters come from the same Louvain method and carry the same colors, the central author is red. The positions
come from a smaller force simulation written here (the page uses d3-force, which needs a browser or Node): they
are close to those of the page, not the same. Co-authors are drawn without their names.

Needs Pillow; the server answers without a picture of its own when it is missing (see index.py, action card).
"""
import io
import math
import os

import numpy as np
from PIL import Image, ImageDraw, ImageFont

WIDTH, HEIGHT = 1200, 630
SUPER = 2                       # drawn at twice the size and reduced: Pillow draws shapes without smoothing
COLORS = 256                    # colors of the PNG (a palette)
TEXT_WIDTH = 470                # the column of the text; the network takes the rest
MARGIN = 56

# as in web/pubscan_layout.js
CLUSTER_COLORS = [("#95bceb", "#2a78d6"), ("#f6d080", "#eda100"), ("#f4bdd2", "#e87ba4"), ("#91c499", "#228833"),
                  ("#9991c4", "#332288"), ("#b3e6f7", "#66ccee"), ("#d599bb", "#aa3377")]
CLUSTER_GRAY = ("#e3e4e7", "#a9adb3")
CENTER_COLOR = ("#ff0000", "#b30000")
RADIUS_MAX, RADIUS_ONE, RADIUS_MIN, RADIUS_CENTER = 32, 9, 4, 22
SPOKE_DISTANCE, SPOKE_STRENGTH = (250, 140), (0.02, 0.08)
LINK_DISTANCE, LINK_STRENGTH = (120, 40), (0.15, 0.40)
CHARGE_CENTER, CHARGE, CHARGE_PER_LINK, CHARGE_PER_RADIUS, CHARGE_REACH = -3000, -200, -110, -15, 600
GROUP_STRENGTH, GRAVITY, GRAVITY_SHAPE = 0.2, 0.15, 2
TICKS = 200
DISC_GAP = 5                    # free space kept between two discs

FONT_DIRS = ("/usr/share/fonts/truetype/dejavu", "/usr/share/fonts/dejavu", "/usr/share/fonts/TTF")
_fonts = {}


def font(size, bold=False):
    """DejaVu Sans of the system at the given size; the font Pillow carries when it is not installed."""
    key = (int(size), bold)
    if key not in _fonts:
        found = None
        for folder in FONT_DIRS:
            path = os.path.join(folder, "DejaVuSans-Bold.ttf" if bold else "DejaVuSans.ttf")
            if os.path.exists(path):
                found = ImageFont.truetype(path, key[0])
                break
        _fonts[key] = found or ImageFont.load_default(key[0])
    return _fonts[key]


def louvain_communities(n, links):
    """Louvain community detection on a weighted undirected graph: nodes 0..n-1, links [(a, b, weight)]. Returns
    the community of every node. The same steps in the same order as louvain_communities() of
    web/pubscan_layout.js, so that the picture shows the clusters of the page."""
    adjacency = [dict() for _ in range(n)]
    total = 0.0
    for a, b, w in links:
        if a == b or not w > 0:
            continue
        adjacency[a][b] = adjacency[a].get(b, 0) + w
        adjacency[b][a] = adjacency[b].get(a, 0) + w
        total += w
    membership = list(range(n))
    if total == 0:
        return membership
    inner = [0.0] * n
    for _level in range(20):
        size = len(adjacency)
        degree = [2 * inner[i] + sum(adjacency[i].values()) for i in range(size)]
        community = list(range(size))
        community_degree = degree[:]
        improved = False
        moved, passes = True, 0
        while moved and passes < 50:
            moved = False
            passes += 1
            for i in range(size):
                own = community[i]
                weight_to = {}
                for j, w in adjacency[i].items():
                    weight_to[community[j]] = weight_to.get(community[j], 0) + w
                community_degree[own] -= degree[i]
                best = own
                best_gain = weight_to.get(own, 0) - community_degree[own] * degree[i] / (2 * total)
                for c, w in weight_to.items():
                    gain = w - community_degree[c] * degree[i] / (2 * total)
                    if gain > best_gain + 1e-12:
                        best_gain, best = gain, c
                community_degree[best] += degree[i]
                if best != own:
                    community[i] = best
                    moved = improved = True
        if not improved:
            break
        renumber = {}
        for c in community:
            if c not in renumber:
                renumber[c] = len(renumber)
        nxt = [dict() for _ in range(len(renumber))]
        next_inner = [0.0] * len(renumber)
        for i in range(size):
            ci = renumber[community[i]]
            next_inner[ci] += inner[i]
            for j, w in adjacency[i].items():
                cj = renumber[community[j]]
                if ci != cj:
                    nxt[ci][cj] = nxt[ci].get(cj, 0) + w
                elif i < j:
                    next_inner[ci] += w
        membership = [renumber[community[node]] for node in membership]
        adjacency, inner = nxt, next_inner
    return membership


def layout(nodes, edges, center_id, aspect):
    """Radius, colors and position of every node: {"x", "y", "radius", "fill", "outline"} per node, in the order
    of nodes, and the index of the central author. aspect is width / height of the area of the network."""
    n = len(nodes)
    index = {node["id"]: i for i, node in enumerate(nodes)}
    center = index.get(center_id, 0)
    aspect = max(0.5, min(2.0, aspect))
    spokes, links = [], []          # (a, b, weight)
    shared = [0] * n
    for edge in edges:
        a, b = index.get(edge["from"]), index.get(edge["to"])
        if a is None or b is None or a == b:
            continue
        weight = max(edge.get("weight") or 0, 0.0005)
        if center in (a, b):
            other = b if a == center else a
            shared[other] = edge.get("common") or 0
            spokes.append((center, other, weight))
        else:
            links.append((a, b, weight))
    radius_one = min(RADIUS_MAX / math.sqrt(max(1, max(shared, default=1))), RADIUS_ONE)
    radius = np.array([RADIUS_CENTER if i == center else max(RADIUS_MIN, radius_one * math.sqrt(max(shared[i], 1))) for i in range(n)], dtype=float)

    # clusters of co-authors, largest first; a cluster has at least two members
    coauthors = [i for i in range(n) if i != center]
    position = {i: k for k, i in enumerate(coauthors)}
    membership = louvain_communities(len(coauthors), [(position[a], position[b], w) for a, b, w in links])
    members = {}
    for k, community in enumerate(membership):
        members.setdefault(community, []).append(coauthors[k])
    groups = sorted(members.values(), key=lambda g: (-len(g), g[0]))
    group = np.full(n, -1)
    cluster = [-1] * n
    for g, members_of in enumerate(groups):
        for i in members_of:
            group[i] = g
            if len(members_of) >= 2:
                cluster[i] = g

    # start positions: central author in the middle, every group in its own sector of a ring around it
    pos = np.zeros((n, 2))
    angle_start = -math.pi / 2
    for members_of in groups:
        width = 2 * math.pi * len(members_of) / len(coauthors)
        for k, i in enumerate(members_of):
            angle = angle_start + width * (0.125 + 0.75 * k / (len(members_of) - 1) if len(members_of) > 1 else 0.5)
            distance = 300 * (0.7 + 0.5 * ((k * 7) % 5) / 4)
            pos[i] = (math.cos(angle) * distance * math.sqrt(aspect), math.sin(angle) * distance / math.sqrt(aspect))
        angle_start += width

    if coauthors:
        simulate(pos, radius, group, len(groups), sum(1 for g in groups if len(g) > 1), center, spokes, links, aspect)

    out = []
    for i in range(n):
        fill, outline = CENTER_COLOR if i == center else CLUSTER_COLORS[cluster[i]] if 0 <= cluster[i] < len(CLUSTER_COLORS) else CLUSTER_GRAY
        out.append({"x": float(pos[i, 0]), "y": float(pos[i, 1]), "radius": float(radius[i]), "fill": fill, "outline": outline})
    return out, center


def simulate(pos, radius, group, n_groups, n_clusters, center, spokes, links, aspect):
    """Force simulation with the forces and numbers of the page (links as springs, repulsion, a pull towards the
    middle of the own cluster and towards the central author), run to its end; pos is changed in place. The pull
    of the links on a node is limited to what the node can follow in one step, which keeps the whole computation
    in arrays; discs are kept apart, without room for labels."""
    n = pos.shape[0]
    both = spokes + links
    src = np.array([l[0] for l in both], dtype=int)
    dst = np.array([l[1] for l in both], dtype=int)
    is_spoke = np.array([True] * len(spokes) + [False] * len(links))
    weight = np.array([l[2] for l in both], dtype=float)
    max_spoke = max([l[2] for l in spokes] + [0.0005])
    max_link = max([l[2] for l in links] + [0.0005])
    relative = np.sqrt(np.minimum(1, weight / np.where(is_spoke, max_spoke, max_link)))
    distance = np.where(is_spoke, SPOKE_DISTANCE[0] + (SPOKE_DISTANCE[1] - SPOKE_DISTANCE[0]) * relative, LINK_DISTANCE[0] + (LINK_DISTANCE[1] - LINK_DISTANCE[0]) * relative)
    strength = np.where(is_spoke, SPOKE_STRENGTH[0] + (SPOKE_STRENGTH[1] - SPOKE_STRENGTH[0]) * relative, LINK_STRENGTH[0] + (LINK_STRENGTH[1] - LINK_STRENGTH[0]) * relative)
    degree = np.bincount(np.concatenate([src, dst]), minlength=n).astype(float)
    bias = degree[src] / np.maximum(degree[src] + degree[dst], 1)          # share of the move taken by the target
    pull = np.zeros(n)                                                      # summed link strength acting on a node
    np.add.at(pull, dst, strength * bias)
    np.add.at(pull, src, strength * (1 - bias))
    damp = 1 / np.maximum(1, pull)
    charge = CHARGE + CHARGE_PER_LINK * degree + CHARGE_PER_RADIUS * radius
    charge[center] = CHARGE_CENTER
    group_sizes = np.bincount(group[group >= 0], minlength=max(n_groups, 1)).astype(float)
    in_group = group >= 0
    group_strength = min(GROUP_STRENGTH, GROUP_STRENGTH / 3 * math.sqrt(max(1, n_clusters)))
    gravity = np.array([GRAVITY / aspect ** GRAVITY_SHAPE, GRAVITY * aspect ** GRAVITY_SHAPE])
    velocity = np.zeros((n, 2))
    alpha = 1.0
    decay = 1 - 0.001 ** (1 / (TICKS * 0.85))
    reach = radius[:, None] + radius[None, :] + DISC_GAP
    for _tick in range(TICKS):
        alpha += (0 - alpha) * decay
        # links
        if len(both):
            delta = pos[dst] + velocity[dst] - pos[src] - velocity[src]
            length = np.maximum(np.hypot(delta[:, 0], delta[:, 1]), 1e-6)
            delta *= ((length - distance) / length * alpha * strength)[:, None]
            change = np.zeros((n, 2))
            np.add.at(change, dst, -delta * bias[:, None])
            np.add.at(change, src, delta * (1 - bias)[:, None])
            velocity += change * damp[:, None]
        # repulsion
        d = pos[None, :, :] - pos[:, None, :]                              # d[i, j] = pos[j] - pos[i]
        dist2 = np.maximum((d ** 2).sum(axis=2), 1.0)
        factor = np.where(dist2 < CHARGE_REACH ** 2, charge[None, :] * alpha / dist2, 0.0)
        np.fill_diagonal(factor, 0.0)
        velocity += (d * factor[:, :, None]).sum(axis=1)
        # towards the middle of the own cluster
        if in_group.any():
            sums = np.zeros((len(group_sizes), 2))
            np.add.at(sums, group[in_group], pos[in_group])
            middles = sums / np.maximum(group_sizes, 1)[:, None]
            velocity[in_group] += (middles[group[in_group]] - pos[in_group]) * group_strength * alpha
        # towards the central author
        velocity -= pos * gravity[None, :] * alpha
        velocity *= 0.4
        velocity[center] = 0
        pos += velocity
        pos[center] = 0
        separate(pos, reach, center, 0.5)
    for _pass in range(200):
        if separate(pos, reach, center, 1.0) == 0:
            break


def separate(pos, reach, center, strength):
    """Moves overlapping discs apart (the central author stays); returns the number of overlapping pairs."""
    d = pos[None, :, :] - pos[:, None, :]
    dist = np.hypot(d[:, :, 0], d[:, :, 1])
    np.fill_diagonal(dist, np.inf)
    overlap = reach - dist
    close = overlap > 0.01
    if not close.any():
        return 0
    i, j = np.nonzero(np.triu(close))
    direction = d[i, j] / np.maximum(dist[i, j], 1e-6)[:, None]
    same = dist[i, j] < 1e-6                                                # two discs on one spot: apart along a fixed direction
    direction[same] = (1.0, 0.0)
    move = direction * (overlap[i, j] * strength)[:, None]
    share_i = np.where(i == center, 0.0, np.where(j == center, 1.0, 0.5))
    change = np.zeros_like(pos)
    np.add.at(change, i, -move * share_i[:, None])
    np.add.at(change, j, move * (1 - share_i)[:, None])
    pos += change
    return len(i)


def fit_text(draw, text, max_width, sizes, bold, max_lines):
    """(font, lines) for a text in the largest of the sizes at which it fits into max_lines lines of max_width;
    at the smallest size a text that is still too long ends in "..."."""
    for size in sizes:
        f = font(size, bold)
        lines = wrap(draw, text, f, max_width)
        if len(lines) <= max_lines and all(draw.textlength(line, font=f) <= max_width for line in lines):
            return f, lines
    lines = lines[:max_lines]
    last = lines[-1]
    while last and draw.textlength(last + "...", font=f) > max_width:
        last = last[:-1]
    lines[-1] = last.rstrip() + "..."
    lines = [line if draw.textlength(line, font=f) <= max_width else shorten(draw, line, f, max_width) for line in lines]
    return f, lines


def shorten(draw, line, f, max_width):
    while line and draw.textlength(line + "...", font=f) > max_width:
        line = line[:-1]
    return line.rstrip() + "..."


def wrap(draw, text, f, max_width):
    lines, line = [], ""
    for word in text.split():
        candidate = (line + " " + word).strip()
        if line and draw.textlength(candidate, font=f) > max_width:
            lines.append(line)
            line = word
        else:
            line = candidate
    if line:
        lines.append(line)
    return lines or [""]


def count(n, one, many):
    return f"{n:,} {one if n == 1 else many}"


def render(nodes, edges, center_id, name, affiliation=None, n_publications=0, n_coauthors=0):
    """PNG (bytes) of the share picture: nodes and edges are the records of the get_author_network response."""
    S = SUPER
    image = Image.new("RGB", (WIDTH * S, HEIGHT * S), "#ffffff")
    draw = ImageDraw.Draw(image)

    # the network, fitted into the area right of the text
    area = (TEXT_WIDTH, 30, WIDTH - 30, HEIGHT - 30)
    area_width, area_height = area[2] - area[0], area[3] - area[1]
    placed, center = layout(nodes, edges, center_id, area_width / area_height) if nodes else ([], 0)
    if placed:
        left = min(p["x"] - p["radius"] for p in placed)
        right = max(p["x"] + p["radius"] for p in placed)
        top = min(p["y"] - p["radius"] for p in placed)
        bottom = max(p["y"] + p["radius"] for p in placed)
        scale = min(area_width / max(right - left, 1), area_height / max(bottom - top, 1), 2.4)     # a small network is not blown up
        shift_x = area[0] + area_width / 2 - (left + right) / 2 * scale
        shift_y = area[1] + area_height / 2 - (top + bottom) / 2 * scale
        at = lambda p: ((p["x"] * scale + shift_x) * S, (p["y"] * scale + shift_y) * S)
        index = {node["id"]: i for i, node in enumerate(nodes)}
        lines = []
        for edge in edges:
            a, b = index.get(edge["from"]), index.get(edge["to"])
            if a is None or b is None or a == b:
                continue
            spoke = center in (a, b)
            lines.append((spoke, edge.get("width") or 1, a, b))
        lines.sort(key=lambda l: (l[0], l[1]))                             # links between co-authors below the lines of the central author
        for spoke, width, a, b in lines:
            draw.line([at(placed[a]), at(placed[b])], fill="#d9dce1" if spoke else "#eceef1", width=max(S, round(width * scale * 0.55 * S)))
        order = sorted(range(len(placed)), key=lambda i: (i == center, -placed[i]["radius"]))      # large discs first, the central author on top
        for i in order:
            p = placed[i]
            x, y = at(p)
            r = max(p["radius"] * scale, 3.2) * S
            draw.ellipse([x - r, y - r, x + r, y + r], fill=p["fill"], outline=p["outline"], width=max(S, round(1.5 * scale * S)))

    # the text
    x = MARGIN * S
    width = (TEXT_WIDTH - MARGIN - 24) * S
    draw.text((x, 50 * S), "pubScan", font=font(30 * S, True), fill="#1f2937")
    draw.text((x + draw.textlength("pubScan", font=font(30 * S, True)) + 14 * S, 61 * S), "co-authorship network", font=font(19 * S), fill="#8a9099")
    name_font, name_lines = fit_text(draw, name, width, [s * S for s in (58, 52, 46, 40, 36)], True, 3)
    line_height = name_font.size * 1.16
    blocks = [(name_font, name_lines, "#111827", line_height)]
    if affiliation:
        aff_font, aff_lines = fit_text(draw, affiliation, width, [s * S for s in (25, 22)], False, 3)
        blocks.append((aff_font, aff_lines, "#5b6370", aff_font.size * 1.3))
    numbers = [count(n_publications, "publication", "publications")] if n_publications else []
    if n_coauthors:
        numbers.append(count(n_coauthors, "co-author", "co-authors"))
    if numbers:
        blocks.append((font(25 * S, True), numbers, "#2a78d6", 25 * S * 1.4))
    gap = 22 * S
    total = sum(len(lines) * height for _, lines, _, height in blocks) + gap * (len(blocks) - 1)
    y = max(120 * S, (HEIGHT * S - total) / 2 - 6 * S)
    for f, lines, color, height in blocks:
        for line in lines:
            draw.text((x, y), line, font=f, fill=color)
            y += height
        y += gap
    draw.text((x, (HEIGHT - 50 - 22) * S), "pubscan.org  ·  scientific discovery", font=font(22 * S), fill="#8a9099")

    return encode(image.resize((WIDTH, HEIGHT), Image.LANCZOS))


def encode(image):
    """PNG bytes of the picture, with a palette of COLORS colors: a quarter of the size of the full-color file.
    (Of the methods of Pillow this one keeps the colors of small clusters and the light lines.)"""
    image = image.quantize(colors=COLORS, method=Image.Quantize.MAXCOVERAGE, dither=Image.Dither.NONE)
    out = io.BytesIO()
    image.save(out, format="PNG", optimize=True)
    return out.getvalue()
