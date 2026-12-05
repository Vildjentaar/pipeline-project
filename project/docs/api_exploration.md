# Step 2 — GitHub API Exploration (R1)

Observed on 2026-12-05 with an authenticated token, using `python -m src.explore_api` (default 7-day window; `encode/httpx` re-run with `--days 30` because it had 0 commits in 7 days). Raw measurements: `logs/api_exploration_*.json` (gitignored). These observations replace the proposal's provisional estimates.

## Endpoints and headers
- `GET /repos/{owner}/{repo}` — default branch, license, language, size.
- `GET /repos/{owner}/{repo}/commits?sha=<default_branch>&since=&until=&per_page=100` — commit list.
- `GET /repos/{owner}/{repo}/commits/{sha}?per_page=300` — commit detail with `files[]`.
- Headers: `Authorization: Bearer <token>` (never logged), `Accept: application/vnd.github+json`, `X-GitHub-Api-Version: 2022-11-28`, `User-Agent`.

## Observations per repository
| Repository | Default branch | License | Commits in window | List pages | Avg list page (bytes / s) | Avg detail (bytes / s) | Avg files per sampled commit | Files with / without patch (sampled) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| fastapi/fastapi | master | MIT | 58 (7 d) | 1 | 268,705 / 0.69 | 11,053 / 0.39 | 3.4 | 17 / 0 |
| encode/httpx | master | BSD-3-Clause | 0 (7 d), 6 (30 d) | 1 | 25,571 / 0.36 (30 d) | 5,940 / 0.38 | 1.4 | 7 / 0 |
| astral-sh/ruff | main | MIT | 281 (7 d) | 3 | 848,596 / 0.54 | 110,524 / 0.39 | 38.4 | 191 / 1 |

Detail samples are only 5 commits per repository, so averages are indicative, not final.

## Structures
- **Commit list item** keys: `sha, node_id, commit, url, html_url, comments_url, author, committer, parents`. `commit` keys: `author, committer, message, tree, url, comment_count, verification`. List items contain **no `files`**, so one detail request per commit is required.
- **Commit detail** adds `stats {total, additions, deletions}` and `files[]`.
- **File element** keys: `filename, status, additions, deletions, changes, sha, blob_url, raw_url, contents_url, patch`. `patch` is optional (one ruff file lacked it).
- **Statuses seen:** `added, modified, removed, renamed`. Extensions seen include `py, pyi, rs, md, snap, toml, yml, lock, ipynb` and files with no extension (needs a `(none)` bucket).
- Largest observed patch: 24,366 characters (patch text is sensitive/large — raw storage only).

## Pagination
- List: `Link` header contains `rel="next"`/`rel="last"` only when more pages exist (ruff: 3 pages of 100/100/81; fastapi and httpx: single page, no `Link` header). Empty result is `[]` (2 bytes).
- Detail: the request used `per_page=300`; no sampled commit produced a `next` link (max 1 page; largest had 100 files). Detail pagination was **not observed**, only supported by following `next`, and must still be handled in Step 3 for commits with >300 files.

## Timestamps
- `commit.author.date` and `commit.committer.date` were identical for all 339 listed commits in this sample (no rewrites/rebases observed), and none fell before `since`. Timestamps are ISO-8601 UTC (`Z`). Differences are still possible in general, so the watermark will use the committer date (the field GitHub's `since`/`until` filter on).
- No merge commits (`parents > 1`) occurred in the sample.

## Rate limit
Authenticated limit 5,000/hour (`X-RateLimit-Limit/Remaining/Used/Reset/Resource`). The whole exploration (~20 requests) used 20.

## Implications for Steps 3–4
- Requests per run ≈ list pages + 1 per commit (+ extra pages for huge commits). A 7-day run ≈ 340 commits ≈ ~350 requests; with a 1 s pause ≈ 6 min, within the hourly budget. A 30-day initial window would be roughly 4× that (~1,500 requests, ~25+ min), still under 5,000/hour.
- Raw storage volume estimate: ruff ≈ 110 KB/commit detail, fastapi ≈ 11 KB, httpx ≈ 6 KB.
- Extraction must follow `Link: next` for lists and details, record `patch` presence per file, and handle empty pages.
