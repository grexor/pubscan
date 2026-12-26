#!/bin/bash
eval "$(micromamba shell hook --shell bash)"
micromamba activate pubscan

./1_download.sh              # the OpenAlex snapshot
# The ORCID Public Data File is published once a year (October). Put its "summaries" archive into orcid/:
#   https://info.orcid.org/documentation/integration-guide/working-with-bulk-data  (about 50 GB)
rm -f names.db
rm -rf graph topics
python orcid_records.py orcid/ORCID_*_summaries.tar.gz orcid_records.tab.gz   # the names as the ORCID records state them
python 2_authors.py          # authors.tab.gz: the OpenAlex author records with an ORCID
python 3_publications.py     # works.tab.gz, works_topics.tab.gz: the works with an ORCID author
python db_graph.py works.tab.gz authors.tab.gz graph orcid_records.tab.gz          # co-authorship graph and title file (db/graph/)
python db_affiliations.py graph authors.tab.gz                                      # main affiliation of every author (added to db/graph/)
python db_names.py graph names.db authors.tab.gz orcid_records.tab.gz              # name index of the search box (db/names.db)
python db_topics.py works_topics.tab.gz works_topics_vocab.tab.gz graph topics works.tab.gz   # author-topic table for the topic search (db/topics/); works.tab.gz gives the types: preprints do not count in the ranking; packed to 5 bytes a pair (db_topics_pack.py) as the last step
python 4_citations.py citations                                                     # citations.npy: how often every work is cited (reads the whole snapshot again, 2.5 hours)
python citations_check.py citations/citations.npy graph citations/corrections.tab   # counts that look wrong are asked for again at api.openalex.org (at most 950 requests)
python db_citations.py citations/citations.npy works_topics.tab.gz works.tab.gz graph topics citations/full citations/corrections.tab   # citations per publication and per author and term: all, and adjusted (publications of the last 15 years, weighted by the number of authors)
python db_citations_pack.py citations/full topics citations/site                    # the files the server reads (db/citations/): lists of the most cited authors with at least 5 publications on a term (for the adjusted citations: 5 in the last 15 years)
python sitemap.py graph topics ../web                                               # sitemap for search engines (web/sitemap*.xml)
