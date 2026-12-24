# gdocs-library

Indexes the Google Drive research docs (Gemini Deep Research sessions synced to `D:\\GoogleDrive`), matches
Sophie articles to the docs they came from, classifies them, and extracts the papers they cite into the
paper-library backlog. Moved here from `sophie-desk/scripts` when sophie-desk was retired (2026-12-24);
the scripts find their data relative to this folder, so they run unchanged.

```
gdocs-library/
  scripts/   sync_gdocs_index.py (scan D:/GoogleDrive -> gdocs/db/gdocs.db), match_gdoc.py "<title>",
             exact_match_gdocs.py (article <-> doc), classify_gdocs_candidates.py, extract_gdoc_citations.py,
             gdocs_db.py / sqlite_source_db.py (the DB), ollama_call.py (local LLM helper)
  gdocs/     the personal index and cached state (gitignored: titles and content of private research)
  docs/      the DB schema notes carried over (DATABASES.md, gdocs_index.md, article_gdoc_matches.md, candidates.md)
```

Run from this folder, e.g. `python scripts/sync_gdocs_index.py`, `python scripts/match_gdoc.py "Kelly criterion"`.
Citation extraction appends to `~/sophie-code-cache/projects/paper-library/FOLLOWUP-CANDIDATES.md` (the SOPHIE
paper-library project); pass `--candidates-file` to target one topic page under `candidates/`.
The library itself (paper summaries) is in quant-wiki: `wiki/options-vol/<paper>.md`, PDFs in `raw/papers/`.
