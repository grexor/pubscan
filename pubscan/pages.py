"""The page (web/index.html) as the server sends it for the address of an author or a topic: with the content of
that address already in it.

The page is an application: its scripts fetch a network, a publication list or a topic list and draw them. A
search engine, a link preview or an assistant that does not run scripts would see the same empty page under every
address. So for the address of an author (/<Name>_<ORCID>) or a topic (/topic/<Name>) the server fills in what the
scripts are going to show anyway:

  head     title, description, canonical address, Open Graph fields
  heading  the <h1> of the page names the author or the topic
  topic    the list of its authors, shown at once (the scripts take it over without asking the server again)
  author   the panels of the page: publications, topics and co-authors, each with links to the pages of the
           co-authors and topics, so that the pages are connected by links that can be followed

The text of the start page (what a co-authorship network is, how to read one, questions and answers) is part of the
file, hidden while a network or a list is shown. It is sent with the start page only (slot start_text, empty for an
author or a topic): the same text under every address would make all of them look like the start page to a search
engine. The scripts fetch it when the start page is shown from such a page (load_start_text()).
The same holds for the parts of the start page marked data-start-part in the file (introduction, donation banner,
news, footer, change log: the slots sp_..., emptied in index.py for every address but the start page).

web/index.html marks the places with comments: <!-- ssr:NAME -->default<!-- /ssr:NAME -->. Whatever is put there is
what the scripts of the page produce for the same data (the functions here mirror them, see the names given); the
values are data (names from OpenAlex and ORCID) and are escaped.
"""
import html
import json
import re
import urllib.parse

SITE_URL = "https://pubscan.org"

# English short names of the countries (ISO 3166-1 alpha-2), as the page shows them (Intl.DisplayNames there)
COUNTRIES = {
    "AD": "Andorra", "AE": "United Arab Emirates", "AF": "Afghanistan", "AG": "Antigua & Barbuda", "AL": "Albania", "AM": "Armenia", "AO": "Angola",
    "AR": "Argentina", "AT": "Austria", "AU": "Australia", "AZ": "Azerbaijan", "BA": "Bosnia & Herzegovina", "BB": "Barbados", "BD": "Bangladesh",
    "BE": "Belgium", "BF": "Burkina Faso", "BG": "Bulgaria", "BH": "Bahrain", "BI": "Burundi", "BJ": "Benin", "BN": "Brunei", "BO": "Bolivia",
    "BR": "Brazil", "BS": "Bahamas", "BT": "Bhutan", "BW": "Botswana", "BY": "Belarus", "BZ": "Belize", "CA": "Canada", "CD": "Congo - Kinshasa",
    "CF": "Central African Republic", "CG": "Congo - Brazzaville", "CH": "Switzerland", "CI": "Côte d’Ivoire", "CL": "Chile", "CM": "Cameroon",
    "CN": "China", "CO": "Colombia", "CR": "Costa Rica", "CU": "Cuba", "CV": "Cape Verde", "CY": "Cyprus", "CZ": "Czechia", "DE": "Germany",
    "DJ": "Djibouti", "DK": "Denmark", "DO": "Dominican Republic", "DZ": "Algeria", "EC": "Ecuador", "EE": "Estonia", "EG": "Egypt", "ER": "Eritrea",
    "ES": "Spain", "ET": "Ethiopia", "FI": "Finland", "FJ": "Fiji", "FO": "Faroe Islands", "FR": "France", "GA": "Gabon", "GB": "United Kingdom",
    "GD": "Grenada", "GE": "Georgia", "GF": "French Guiana", "GH": "Ghana", "GL": "Greenland", "GM": "Gambia", "GN": "Guinea", "GP": "Guadeloupe",
    "GQ": "Equatorial Guinea", "GR": "Greece", "GT": "Guatemala", "GW": "Guinea-Bissau", "GY": "Guyana", "HK": "Hong Kong SAR China", "HN": "Honduras",
    "HR": "Croatia", "HT": "Haiti", "HU": "Hungary", "ID": "Indonesia", "IE": "Ireland", "IL": "Israel", "IN": "India", "IQ": "Iraq", "IR": "Iran",
    "IS": "Iceland", "IT": "Italy", "JM": "Jamaica", "JO": "Jordan", "JP": "Japan", "KE": "Kenya", "KG": "Kyrgyzstan", "KH": "Cambodia",
    "KP": "North Korea", "KR": "South Korea", "KW": "Kuwait", "KZ": "Kazakhstan", "LA": "Laos", "LB": "Lebanon", "LI": "Liechtenstein",
    "LK": "Sri Lanka", "LR": "Liberia", "LS": "Lesotho", "LT": "Lithuania", "LU": "Luxembourg", "LV": "Latvia", "LY": "Libya", "MA": "Morocco",
    "MC": "Monaco", "MD": "Moldova", "ME": "Montenegro", "MG": "Madagascar", "MK": "North Macedonia", "ML": "Mali", "MM": "Myanmar (Burma)",
    "MN": "Mongolia", "MO": "Macao SAR China", "MQ": "Martinique", "MR": "Mauritania", "MT": "Malta", "MU": "Mauritius", "MV": "Maldives",
    "MW": "Malawi", "MX": "Mexico", "MY": "Malaysia", "MZ": "Mozambique", "NA": "Namibia", "NC": "New Caledonia", "NE": "Niger", "NG": "Nigeria",
    "NI": "Nicaragua", "NL": "Netherlands", "NO": "Norway", "NP": "Nepal", "NZ": "New Zealand", "OM": "Oman", "PA": "Panama", "PE": "Peru",
    "PF": "French Polynesia", "PG": "Papua New Guinea", "PH": "Philippines", "PK": "Pakistan", "PL": "Poland", "PR": "Puerto Rico",
    "PS": "Palestinian Territories", "PT": "Portugal", "PY": "Paraguay", "QA": "Qatar", "RE": "Réunion", "RO": "Romania", "RS": "Serbia",
    "RU": "Russia", "RW": "Rwanda", "SA": "Saudi Arabia", "SC": "Seychelles", "SD": "Sudan", "SE": "Sweden", "SG": "Singapore", "SI": "Slovenia",
    "SK": "Slovakia", "SL": "Sierra Leone", "SN": "Senegal", "SO": "Somalia", "SR": "Suriname", "SS": "South Sudan", "SV": "El Salvador",
    "SY": "Syria", "SZ": "Eswatini", "TD": "Chad", "TG": "Togo", "TH": "Thailand", "TJ": "Tajikistan", "TL": "Timor-Leste", "TM": "Turkmenistan",
    "TN": "Tunisia", "TR": "Türkiye", "TT": "Trinidad & Tobago", "TW": "Taiwan", "TZ": "Tanzania", "UA": "Ukraine", "UG": "Uganda",
    "US": "United States", "UY": "Uruguay", "UZ": "Uzbekistan", "VA": "Vatican City", "VE": "Venezuela", "VN": "Vietnam", "XK": "Kosovo",
    "YE": "Yemen", "ZA": "South Africa", "ZM": "Zambia", "ZW": "Zimbabwe",
}

SLOT = re.compile(r"<!-- ssr:(\w+) -->(.*?)<!-- /ssr:\1 -->", re.S)


def esc(value):
    """Text as HTML text or attribute value (the page's esc())."""
    return html.escape("" if value is None else str(value), quote=True)


def count(n):
    """1234567 -> "1,234,567" (the page's format_count())."""
    return f"{int(n):,}"


def url_part(text):
    """A name as part of an address: blanks become underscores, the rest as encodeURIComponent writes it."""
    return urllib.parse.quote(text.replace(" ", "_"), safe="!*'()")


def author_path(name, orcid):
    return "/" + url_part(f"{name} {orcid}")


def topic_path(name):
    return "/topic/" + url_part(name)


class Template:
    """web/index.html cut at its slots. render() puts a value into every slot it is given one for and the text of
    the file into the others; the comments that mark the slots are left out."""

    def __init__(self, text):
        self.parts = []
        self.slots = set()
        position = 0
        for match in SLOT.finditer(text):
            self.parts.append(text[position:match.start()])
            self.parts.append((match.group(1), match.group(2)))
            self.slots.add(match.group(1))
            position = match.end()
        self.parts.append(text[position:])

    def render(self, values=None):
        values = values or {}
        out = []
        for part in self.parts:
            if isinstance(part, str):
                out.append(part)
            else:
                value = values.get(part[0])
                out.append(part[1] if value is None else value)
        return "".join(out)


def with_head(text, head, index=True):
    """The page with title, description, canonical address and Open Graph fields from head ({"title",
    "description", "url", optionally "image" and "image_alt": the picture of a link preview; without a title only the canonical address is set). index False marks the page noindex
    (an address that names nobody, the list of a keyword, an author without a co-author: see page() of index.py).
    Only whole tags that the file is known to contain are replaced."""
    if not index:
        text = text.replace('<meta name="robots" content="index, follow">', '<meta name="robots" content="noindex, follow">', 1)
    if not head:
        return text
    e = {key: esc(value) for key, value in head.items()}
    text = text.replace("<!-- canonical -->", f'<link rel="canonical" href="{e["url"]}">', 1)
    if "title" not in e:
        return text
    for pattern, tag in ((r"<title>[^<]*</title>", f"<title>{e['title']}</title>"),
                         (r'<meta name="description" content="[^"]*">', f'<meta name="description" content="{e["description"]}">'),
                         (r'<meta property="og:title" content="[^"]*">', f'<meta property="og:title" content="{e["title"]}">'),
                         (r'<meta property="og:description" content="[^"]*">', f'<meta property="og:description" content="{e["description"]}">'),
                         (r'<meta property="og:url" content="[^"]*">', f'<meta property="og:url" content="{e["url"]}">')):
        text = re.sub(pattern, lambda m: tag, text, count=1)
    if "image" in e:      # the picture of a link preview: of this page instead of the one of the site (1200 x 630, see card.py)
        tags = (f'<meta property="og:image" content="{e["image"]}">\n    <meta property="og:image:width" content="1200">\n    <meta property="og:image:height" content="630">'
                + (f'\n    <meta property="og:image:alt" content="{e["image_alt"]}">' if "image_alt" in e else ""))
        text = re.sub(r'<meta property="og:image" content="[^"]*">', lambda m: tags, text, count=1)
    return text


def json_script(data, element_id):
    """Data for the scripts of the page, inside the page ("<" is written as an escape, so the text cannot end the element)."""
    return f'<script type="application/json" id="{element_id}">' + json.dumps(data, ensure_ascii=False).replace("<", "\\u003c") + "</script>"


def linked_data(data):
    return '<script type="application/ld+json">' + json.dumps(data, ensure_ascii=False).replace("<", "\\u003c") + "</script>"


def orcid_link(orcid):
    """orcid_link() of the page."""
    return f"<a href='https://orcid.org/{esc(orcid)}' target=_new rel='noopener'>{esc(orcid)}</a>"


def country_name(code):
    return COUNTRIES.get(code or "", code or "")


def affiliation_text(affiliation):
    """"Institution, Country" of an affiliation (name, country code, year), as affiliation_html() of the page writes it."""
    name, code, _ = affiliation
    country = country_name(code)
    return name + (", " + country if country and f"({country})" not in name else "")


def affiliation_html(affiliation):
    """affiliation_html() of the page: the line under the header of an author's publication list."""
    if not affiliation:
        return ""
    year = affiliation[2]
    return ('<div class="pub_affiliation" title="Main affiliation: the institution named on the most recent publications of the author in OpenAlex'
            + (f" ({year})" if year else "") + '"><i class="fas fa-university"></i>' + esc(affiliation_text(affiliation)) + "</div>")


TOPIC_CHIPS = 3       # topics of an author shown as labels in the header of the publication list (the same number is in web/index.html)


def topic_chips_html(topics):
    """topic_chips_html() of the page: the topics of an author on which they rank best as labels, each a link to the
    author list of the topic, with the author's rank on it when among its top authors, else the number of the
    author's publications on it. topics: records of the action author_topics (kind=topic, order=rank)."""
    chips = [t for t in topics if t["kind"] == "topic"][:TOPIC_CHIPS]
    out = []
    for t in chips:
        note = (f'#{t["rank"]}<span class="chip_long"> of {count(t["n_authors"])} authors</span>' if t.get("rank")
                else f'{count(t["n"])}<span class="chip_long"> publication{"" if t["n"] == 1 else "s"}</span>')
        title = (f'#{t["rank"]} of {count(t["n_authors"])} authors by {"adjusted citations" if t.get("rank_by") == "adjusted" else "publications"} on this topic' if t.get("rank") else f'{count(t["n"])} publications on this topic') + ": show its top authors"
        out.append(f'<a href="{esc(topic_path(t["name"]))}" class="topic_chip{" topic_chip_top" if t.get("rank") else ""}" data-topic="{esc(t["name"])}" title="{esc(title)}">'
                   f'<i class="fas fa-tags"></i>{esc(t["name"])}<span class="chip_note">{note}</span></a>')
    return "".join(out)


def publication_link(record):
    """publication_link() of the page: the title as a link to PubMed, else to the DOI, else to the OpenAlex page."""
    title = esc(record.get("title") or "(no title)")
    work = str(record.get("id") or "")
    work = work if re.fullmatch(r"W\d+", work) else ""
    if record.get("pmid"):
        url = f"https://pubmed.ncbi.nlm.nih.gov/{int(record['pmid'])}"
    elif record.get("doi"):
        url = "https://doi.org/" + urllib.parse.quote(str(record["doi"]), safe="/!*'()")
    elif work:
        url = "https://openalex.org/" + work
    else:
        return title
    return f"<a href='{esc(url)}' target='_{work or 'blank'}' rel='noopener'>{title}</a>"


def cited_html(record):
    """cited_note() of the page: the citations of a publication, after its title (nothing for one that is not cited)."""
    n = record.get("cited")
    return f' <span class="pub_cited">{count(n)} citation{"s" if n != 1 else ""}</span>' if n else ""


def topic_kind_label(term):
    """topic_kind_label() of the page."""
    if term["kind"] == "topic":
        return "topic in " + (term.get("subfield") or term.get("field") or "OpenAlex")
    if term["kind"] == "subfield":
        return "subfield of " + (term.get("field") or "OpenAlex")
    return "keyword"


def heading(tag, name, what):
    """The title in the header of the page (#div_graph_title), an <h1> on the page of an author or a topic: the
    author or the topic, and what the page shows of it (graph_title_html() of the page)."""
    long = ' class="gt_long"' if len(name) > 20 else ""      # on a phone a long name takes both lines of the title
    return (f'<{tag} id="div_graph_title" class="graph_title"><b{long}>{esc(name)}</b><span class="gt_colon">: </span>'
            f'<span class="gt_what">{esc(what)}</span></{tag}>')


# the (i) next to "Adjusted citations": the start page opens at the question on how the authors of a topic are ranked
TOPICS_INFO = '<a class="topics_info" href="/#ranking" title="How adjusted citations are calculated" aria-label="How adjusted citations are calculated"><i class="fas fa-info-circle"></i></a>'
ADJUSTED_TITLE = "Citations of the publications of the last 15 years, adjusted for the number of authors: a publication of up to 10 authors counts with all its citations, one of 20 authors with half of them, one of 100 with a tenth"


def two_names(long, short):
    """A column title with a short form for phones (th_names() of the page)."""
    return f'<span class="th_long">{long}</span><span class="th_short">{short}</span>'


def topic_slots(term, data, year=None):
    """The page of a topic: term is its record, data the answer of the action topic_authors ({"n_total", "sort", "authors"}).
    Mirrors render_topic_authors() of the page; year is the current year (an older newest year is shown paler)."""
    authors = data["authors"]
    sort = data.get("sort")                   # the order: "adjusted" (citations), "citations", "publications"; None without citation data
    summary = count(term["n_pubs"]) + " publications, " + count(term["n_authors"]) + " authors with an ORCID iD"
    showing = lambda text: f'<span class="topics_showing"><span class="wide_only">; </span>showing {text}</span>'
    since = f' since {data["window"][0]}' if data.get("window") else ""      # the adjusted citations count the publications of these years
    if sort in ("adjusted", "citations"):
        summary += showing(f'the top {len(authors)} by {"adjusted " if sort == "adjusted" else ""}citations'
                           f'<span class="wide_only"> (authors with at least {data["min_publications"]} publications{since if sort == "adjusted" else ""})</span>')
    elif sort and authors:
        summary += showing(("the top " if len(authors) < data["n_total"] else "all ") + f"{len(authors)} by publications")
    elif len(authors) < data["n_total"]:
        summary += showing(f"the top {len(authors)}")
    if data.get("fallback") and authors:
        summary += (f'<span class="topics_note">The list by {"adjusted " if data["fallback"] != "citations" else ""}citations needs {data["min_publications"]} publications on the topic'
                    f'{since if data["fallback"] != "citations" else ""}: no author has them.</span>')
    if authors and sort:
        # the same table in every order: the title of the column of the order is marked, and so are its numbers
        most = max(1, max(a["adjusted"] for a in authors))
        key = {"adjusted": "", "citations": "", "publications": "", sort: " topics_key"}
        mark = {"adjusted": "", "citations": "", "publications": "", sort: " topics_sorted"}
        rows = ['<table class="topics_ranked"><tr><th class="num">#</th><th>Author</th><th class="topics_orcid">ORCID iD</th>'
                f'<th class="num topics_sortable{mark["adjusted"]}" data-sort="" title="{ADJUSTED_TITLE}. Click to rank by them.">' + two_names("Adjusted citations", "ACIT") + TOPICS_INFO + '</th>'
                f'<th class="num topics_sortable{mark["citations"]}" data-sort="citations" title="All citations of the publications on the topic, of all years and not adjusted. Click to rank by them.">' + two_names("Citations", "CIT") + '</th>'
                f'<th class="num topics_sortable{mark["publications"]}" data-sort="publications" title="Publications on the topic. Click to rank by them.">' + two_names("Publications", "PUB") + '</th>'
                '<th class="num topics_wide">Latest</th></tr>']
        for i, a in enumerate(authors, 1):
            name = a["name"] or a["orcid"]
            old = " old" if a.get("year") and year and a["year"] < year - 5 else ""
            rows.append(f'<tr class="topics_row" data-query="{esc(name + " " + a["orcid"])}"><td class="topics_rank">{i}</td>'
                        f'<td class="topics_author_cell"><a href="{esc(author_path(name, a["orcid"]))}" class="topics_author">{esc(name)}</a></td>'
                        f'<td class="topics_orcid"><a href="https://orcid.org/{esc(a["orcid"])}" target="_blank" rel="noopener" title="ORCID record">{esc(a["orcid"])}</a></td>'
                        f'<td class="num topics_pubs{key["adjusted"]}"><span class="topics_bar"><span style="width: {max(2, round(100 * a["adjusted"] / most))}%"></span></span>'
                        f'<span class="topics_n">{count(a["adjusted"])}</span></td>'
                        f'<td class="num topics_plain{key["citations"]}">{count(a["cited"])}</td><td class="num topics_plain{key["publications"]}">{count(a["n"])}</td>'
                        f'<td class="num topics_year topics_wide{old}">{esc(a["year"]) if a.get("year") else ""}</td></tr>')
        results = "".join(rows) + "</table>"
    elif authors:                             # no citation data: publications only
        most = max(1, max(a["n"] for a in authors))
        rows = ['<table><tr><th class="num">#</th><th>Author</th><th class="topics_orcid">ORCID iD</th><th class="num">Publications</th><th class="num">Latest</th></tr>']
        for i, a in enumerate(authors, 1):
            name = a["name"] or a["orcid"]
            old = " old" if a.get("year") and year and a["year"] < year - 5 else ""
            rows.append(f'<tr class="topics_row" data-query="{esc(name + " " + a["orcid"])}"><td class="topics_rank">{i}</td>'
                        f'<td class="topics_author_cell"><a href="{esc(author_path(name, a["orcid"]))}" class="topics_author">{esc(name)}</a></td>'
                        f'<td class="topics_orcid"><a href="https://orcid.org/{esc(a["orcid"])}" target="_blank" rel="noopener" title="ORCID record">{esc(a["orcid"])}</a></td>'
                        f'<td class="num topics_pubs topics_key"><span class="topics_bar"><span style="width: {max(2, round(100 * a["n"] / most))}%"></span></span>'
                        f'<span class="topics_n">{count(a["n"])}</span></td>'
                        f'<td class="num topics_year{old}">{esc(a["year"]) if a.get("year") else ""}</td></tr>')
        results = "".join(rows) + "</table>"
    else:
        results = '<div class="topics_hint">No authors found.</div>'
    return {
        "title": heading("h1", term["name"], "top authors by " + sort if sort in ("citations", "publications") else "top authors"),
        "h1_start": '<div class="ab_h1">Scientific co-authorship networks, explored interactively</div>',
        "splash_open": '<div id="div_splash" class="splash_div hidden">',
        "start_text": "",
        "topics_open": '<div id="div_topics" class="topics_view">',
        "topics_title": esc(term["name"]) + '<span class="topics_kind">' + esc(topic_kind_label(term)) + "</span>",
        "topics_summary": summary,
        "topics_results": results,
        "data": json_script({"topic": term, "topic_authors": data}, "page_data"),
    }


def author_slots(author):
    """The page of an author. author: {"orcid", "name", "affiliation": (name, country code, year) or None,
    "n_shown": publications listed, "publications": [records of Graph.records()], "coauthors": [{"orcid", "name",
    "n": shared publications, "weight", "affiliation"}] by weight, "n_coauthors": all co-authors, "topics": [the records of the action
    author_topics], "n_topics", "chips": [the records of the topic labels: author_topics with kind=topic, order=rank]}. Mirrors the headers of the panels, the publication list (fetch_publications()),
    load_author_topics() and render_coauthors() of the page."""
    name, orcid = author["name"], author["orcid"]
    who = f"<b>{esc(name)}</b> " + orcid_link(orcid)

    affiliation = affiliation_html(author["affiliation"])
    chips = topic_chips_html(author.get("chips") or [])
    chips = f'<div class="pub_chips" data-orcid="{esc(orcid)}">{chips}</div>' if chips else ""
    publications = (f"Publications: {who} ({author['n_shown']})" + (affiliation + chips + "<br>" if affiliation or chips else "<br><br>")
                    + "<table border=10>"
                    + "".join(f"<tr><td>{esc(r.get('pub_year') or '')}&nbsp;&nbsp;</td><td>{publication_link(r)}{cited_html(r)}</td></tr>" for r in author["publications"])
                    + "</table>")

    topics = author["topics"]
    topics_html = (f"Topics: {who} ({count(author['n_topics'])}" + (f", top {len(topics)}" if len(topics) < author["n_topics"] else "") + ")<br><br>")
    if topics:
        rows = ['<table><tr><td class="num">#</td><td style="color: #aaaaaa">term (click: who publishes on it)</td><td class="num">publications</td><td class="num">latest</td></tr>']
        for i, t in enumerate(topics, 1):
            ranked = (f' author_topic_top" title="{esc(name)} is #{t["rank"]} among the authors of this term' if t.get("rank") else "")
            rows.append(f'<tr><td class="num">{i}</td><td><a href="{esc(topic_path(t["name"]))}" class="author_topic{ranked}" data-term="{int(t["term"])}">{esc(t["name"])}</a>'
                        + (f'<span class="author_topic_rank">#{t["rank"]}</span>' if t.get("rank") else "")
                        + f'<span class="topics_kind">{esc((t.get("subfield") or "topic") if t["kind"] == "topic" else t["kind"])}</span></td>'
                        + f'<td class="num">{count(t["n"])}</td><td class="num">{esc(t["year"]) if t.get("year") else ""}</td></tr>')
        topics_html += "".join(rows) + "</table>"
    else:
        topics_html += "No topics found."

    coauthors = sorted(author["coauthors"], key=lambda c: -c["n"])      # most joint publications first; equals stay in the order of weight
    coauthors_html = (f"Co-authors: {who} (" + (f"{len(coauthors)} of {count(author['n_coauthors'])}" if len(coauthors) < author["n_coauthors"] else str(len(coauthors))) + ")"
                      + '<div class="coauthors_hint">' + COAUTHORS_HINT + "</div>")
    if coauthors:
        rows = ['<table><tr><td class="num">#</td><td style="color: #aaaaaa">co-author (click: open the network)</td><td class="num">joint publications</td><td class="num">weight</td></tr>']
        for i, c in enumerate(coauthors, 1):
            rows.append(f'<tr><td class="num">{i}</td><td><a href="{esc(author_path(c["name"], c["orcid"]))}" class="coauthor_link" data-query="{esc(c["name"] + " " + c["orcid"])}">{esc(c["name"])}</a>'
                        + (f'<div class="coauthor_aff">{esc(affiliation_text(c["affiliation"]))}</div>' if c.get("affiliation") else "")
                        + f'</td><td class="num">{count(c["n"])}</td><td class="num coauthor_weight">{c["weight"]:.2f}</td></tr>')
        coauthors_html += "".join(rows) + "</table>"
    else:
        coauthors_html += "No co-authors found."

    person = {"@context": "https://schema.org", "@type": "Person", "name": name, "url": SITE_URL + author_path(name, orcid),
              "identifier": "https://orcid.org/" + orcid, "sameAs": ["https://orcid.org/" + orcid]}
    if author["affiliation"]:
        person["affiliation"] = {"@type": "Organization", "name": author["affiliation"][0]}
    return {
        "title": heading("h1", name, "co-authorship network"),
        "h1_start": '<div class="ab_h1">Scientific co-authorship networks, explored interactively</div>',
        "splash_open": '<div id="div_splash" class="splash_div hidden">',
        "start_text": "",
        "pub": publications,
        "author_topics": topics_html,
        "coauthors": coauthors_html,
        "ld": linked_data(person),
    }


# the line under the header of the co-authors panel (the same text is in web/index.html, render_coauthors())
COAUTHORS_HINT = ("The co-authors shown in the network: those with the strongest ties by co-authorship weight, where a shared publication with <i>n</i> authors counts 1/(<i>n</i>&minus;1). Click a column to sort by it, a name to open that author's network.")


def topic_index(terms):
    """All topics and subfields of the topic table by field and subfield, for the topic browser of the start page
    (server action topic_index): {"fields": [{"name", "n", "subfields": [{"name", "page", "topics": [names]}]}],
    "n_topics", "n_subfields"}. "page": the subfield has an author list of its own. terms: the records of the
    topic table (name, kind, field, subfield, n_authors)."""
    fields = {}
    for term in terms:
        if term["n_authors"] <= 0:
            continue
        if term["kind"] == "subfield":
            fields.setdefault(term["field"] or "Other", {}).setdefault(term["name"], [True, []])[0] = True
        elif term["kind"] == "topic":
            fields.setdefault(term["field"] or "Other", {}).setdefault(term["subfield"] or "Other", [False, []])[1].append(term["name"])
    out = []
    for field in sorted(fields):
        subfields = [{"name": name, "page": fields[field][name][0], "topics": sorted(fields[field][name][1], key=str.lower)} for name in sorted(fields[field])]
        out.append({"name": field, "n": sum(len(s["topics"]) for s in subfields), "subfields": subfields})
    return {"fields": out, "n_topics": sum(f["n"] for f in out), "n_subfields": sum(len(f["subfields"]) for f in out)}


def topic_browser_slots(index):
    """The topic browser of the start page as the server sends it: the fields as buttons and the number of topics.
    index: the answer of topic_index()."""
    return {"topic_fields": "".join(f'<a href="#topics" class="tb_field" data-field="{esc(f["name"])}">{esc(f["name"])}</a>' for f in index["fields"]),
            "topic_count": f'{index["n_topics"]:,} topics in {index["n_subfields"]:,} subfields and {len(index["fields"])} fields'}
