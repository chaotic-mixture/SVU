# Reproducibility and release scope

## Offline example

### Verify the packaged example without Python

For [v0.1-preview.1](https://github.com/chaotic-mixture/SVU/releases/tag/v0.1-preview.1), choose `SVU-offline-v0.1-preview.1.zip` and its companion `.sha256` under Assets. The automatic source archives contain different bytes. From the download directory, run **one** command:

- Windows PowerShell: `Get-FileHash -Algorithm SHA256 .\SVU-offline-v0.1-preview.1.zip`
- macOS: `shasum -a 256 SVU-offline-v0.1-preview.1.zip`
- Linux: `sha256sum SVU-offline-v0.1-preview.1.zip`

Compare all 64 hexadecimal characters with the companion file, ignoring letter case. If they differ, stop and check the filename and release. A match checks archive integrity, not the underlying model or market data.

Extract the entire directory and open `index.html` in a desktop browser. In the six-day example, B ends at 2.06 versus 2.00 initially, yet its relative level is 99.04. This is a positive price change and a lag behind the trend. The separate 800-day simulation is not a continuation of these six observations. Neither view is the unpublished market refresh.

### Recompute the six-day example from source

Use Python 3.11 or 3.12 from the repository root:

```text
python -m pip install --require-hashes -r requirements.lock
python -m pytest tests -q
python -m scripts.demo --output reports/demo
```

The example writes JSON and an HTML table from the explicitly synthetic fixture. It is an executable calculation example, not market evidence. The full tests include temporary SQLite and mocked network responses. A historical database test is skipped when private data is absent.

**Check the arithmetic before rounding.** In [this fixture](../tests/fixtures/synthetic_panel.csv), let a and b be each price divided by its own first price. The two equally weighted series have no gaps. The six values in `reports/demo/demo.json` under `icati` should match 100 × √(ab), approximately:

`100.000000, 101.000000, 101.247222, 102.498780, 102.742396, 103.995192`

On day 2 both prices rise 1%, so both relative readings stay at 100. On day 6 the trend rounds to 104.00, but an arithmetic average also gives 104.00. Use day 3 to distinguish them: the arithmetic average gives 101.250000 instead of 101.247222. Use unrounded data throughout. As a second check, the two relative readings (100a/√(ab) and 100b/√(ab)) multiply to 10,000 up to floating-point error. Their **sum** need not be 200. This check is specific to the two-asset example, not a rule for the live basket.

### Can a column swap pass the equal-weight example?

Yes. Use the [unequal-weight test](../tests/test_numeric_contract.py) as a second check.
These synthetic weights exercise the index function, not the published basket policy.

| Observation | A (75%) | B (25%) | First observation = 100 | Second observation = 100 |
|---|---:|---:|---:|---:|
| First | 1 | 1 | 100 | 12.5 |
| Second | 16 | 1 | 800 | 100 |
| Third | 1 | 16 | 200 | 25 |

Since 16 is 2 to the fourth power, the two multipliers are 8 and 2.
Reordering columns with their labels intact must preserve the first-base series.
If 800 and 200 trade places, check whether weights followed column position
instead of asset names. To check a different reference date by hand, multiply
every level by 100/800. The last column is this manual cross-check, not an
additional test assertion. The second-to-third ratio stays 1/4 in both columns.

### What does a baseline source count measure?

In [build_price_panel](../validation/baseline.py), `source_counts` counts valid input rows for symbols that meet the minimum number of distinct observation days. It includes dates later dropped from the common panel. Missing source labels count as `UNKNOWN`; an absent source column yields an empty mapping.

The [synthetic baseline test](../tests/test_baseline.py) shows why three totals differ:

| Question | Count | Why |
| --- | ---: | --- |
| How many rows pass the symbol and validity filters? | 16 | The short series and the zero price are excluded. |
| How many rows contribute on common dates? | 15 | B lacks the first day, so A's observation that day drops out. |
| How many prices enter the aligned panel? | 14 | Two A observations on day two average to one price; seven dates remain for two symbols. |

Only the first total comes from summing source counts. For the second, restrict the filtered input rows to the panel's symbols and normalized dates before counting. For the third, multiply `n_assets` by `n_periods`. None of these counts establishes source independence, redistribution rights or an official publication cutoff.

## Official data reconstruction

```text
python -m scripts.rebuild_research --download
```

This downloads the registered FRED, ECB and LBMA batches, verifies normalized file paths and SHA-256 hashes against their manifests, initializes the research tables, loads the files, creates unique views and entity mappings, then rebuilds the four domain pages, daily dashboard and snapshot. Download batches retain their declared historical request windows. Some sources may be unavailable; a failure must be resolved before claiming successful reproduction. An isolated live reconstruction and subsequent refresh both completed successfully on 2026-09-07; this is a dated observation, not a continuing availability guarantee.

If the downloaded normalized files already exist, use `python -m scripts.rebuild_research` without `--download`. The reconstruction path uses existing research tables and may reload a batch; use a new exported tree for an isolated rebuild. The loaders retain their historical batch behavior and are not a data migration framework.

Refresh after reconstruction:

```text
python -m scripts.daily_official_refresh
```

Refresh fills missing dates from FRED, ECB and LBMA without replacing existing observations. A changed value on an existing source/date is a revision conflict: the source fails visibly and the raw response is retained under a content-hashed filename for review. This conservative policy prevents revised and old prices from silently becoming duplicate modeling rows. Metadata includes observation age; age is informational because different series have different publication calendars and some have ended. Unsupported sources are reported as skipped. Source or output failures produce a nonzero exit code and a `partial_failed` report. Successful source rows may already have been committed if another source fails; report publication is then skipped.

Rebuild and refresh share an operating-system database lock. Publication creates a SQLite backup and all six outputs read that same snapshot. Only after every builder succeeds does `reports/current.json` switch atomically to a complete directory in `reports/generations/`. Failure preserves the previous pointer. Start `python -m scripts.serve_reports` and open `http://127.0.0.1:8000` to follow the current generation. While this local server runs, its own local thread starts the official refresh once per day at 20:00 local time; it stops when the server exits. Use `--refresh-time HH:MM` to change the time or `--no-refresh` to disable it for a browser-only session. The local server exposes published reports, the stable dashboard, the labour page, four current domain views and the optional preview. It does not expose refresh logs, database files or directory listings. For file-based browsing, `reports/index.html` is a stable current homepage; root-level dashboard aliases are refreshed on successful publication. A failure writing a convenience entry is reported separately and does not invalidate an already committed generation.

Run `python -m scripts.check_sources --all` for provider diagnostics. The 2026-09-07 run passed 58 configured endpoint checks using a historical sample window (LBMA uses its JSON series); this does not establish current freshness. The real refresh checked 89 asset/source entries with no failures. Its union reaches 2026-09-04, while the fixed official basket's complete common window ends on 2025-12-30. Changing membership to extend that window is a research decision, not an automatic maintenance step.

No forward fill is used for the official common window. A domain needs every configured member and at least three complete dates. A missing or partial basket must not be represented as the complete official basket.

## Export

The local scheduler uses Python only and needs no AI service. Closing a browser tab does not stop the server: use Ctrl+C in its terminal. Shutdown cancels future scheduled work and waits for any active refresh to finish safely. There is no catch-up run for schedules missed while the server was off; invoke the refresh command manually when needed. Refresh dependencies are checked at startup; `--no-refresh` remains available for report-only viewing. Windows users can run `scripts\start_site.bat`, which prefers the project's `.venv` interpreter. With only a validated labour page available, the server root redirects to `/labor.html`. The country comparison defaults to original-currency trends until a published benchmark is available. Charts default to English and honour a stored Chinese preference. Storage errors leave the in-page switch usable.

### Partial refreshes and the local preview

Market downloads retry a timeout or HTTP 502, 503 or 504 once. Access denials, rate limits, malformed observations and revision conflicts are reported without retry. The command returns a nonzero exit status after an incomplete refresh. The atomically replaced `reports/daily_refresh_latest.json` records the market publication outcome separately from labour data, along with failed symbols and local diagnostics.

The stable home and domain views read the immutable published payloads. If some market downloads succeed and others fail, the home page may link to a local `reports/preview.html` built from committed observations. The preview uses the same membership, version, validation and actual-date intersection as the published chart. Its long chart can extend beyond that intersection. A separate date identifies the latest observation in any series. Preview data never enter `reports/current.json` or earnings conversions. A successful publication retires the previous preview. Failed preview validation leaves the published dashboard available.

```text
python -m scripts.export_public --output dist/candidate
```

The output directory must not already exist. It contains `SVU/`, `SVU-source.zip`, and `SHA256.json`. Only individually allowlisted files are copied; Git history, databases, raw data, generated reports, internal notes and legacy prototypes are excluded. The exporter checks local static imports and some private-content patterns; this is not a substitute for a dedicated secret scanner or review of the final Git history.

Test the exported tree, run its demo, and initialize a new Git repository only inside that clean tree when preparing an actual publication. Export does not create a remote, push, or reuse the internal repository's history. Any external release checklist must be updated to this exact file list and rerun before publication.

### Which date belongs in a market note?

Start with `reports/current.json`. Match its generation and complete status to the corresponding `generations/<generation>/generation.json` under `reports/`. Read the common cutoff from that generation's dashboard payload. If the pointer changes while reading, retry. If the files disagree, do not claim an updated published cutoff.

Use `daily_refresh_latest.json` for diagnostics, not as the publication pointer. Check its generation against the pointer before attributing a published date to that run.

| Refresh evidence | What a reader can conclude |
| --- | --- |
| `publication: retained` with new rows | Local storage changed. No new market generation was committed by this refresh. |
| `publication: entry_failed` | The pointer may already have advanced. Inspect it before reporting a rollback or relying on the homepage. |
| `publication: published` with `status: partial_failed` | Check `labor_status`. Labour or benchmark failure can change the overall status after market publication. |
| `preview.complete_end` and `preview.latest` | The first is the unpublished common cutoff; the second is the latest individual observation. Neither replaces the published cutoff. |

For example, the [December 25 refresh](#current-source-access-limitations-2026-12-25) has three distinct dates: September 18 (published), September 28 (preview common) and December 24 (individual series). The 2,978 inserted observations do not imply a new published date.

For periodic reviews, compare the basket version, observation dates and values, not just the generation ID. A rebuild can repeat identical data, and revisions can leave the final date unchanged. The latest diagnostics file is replaced on each run. Without retained evidence of intervening partial refreshes, describe only the net change you can verify.

Implementation: [refresh outcomes](../scripts/daily_official_refresh.py) and [publication order](../scripts/publication.py).

## Naming and limits

SVU is fixed at 100. ICATI and Domain ICATI are dynamic indices. `domain_svu` and `computed_domain_svu` in existing JSON remain compatibility aliases; they do not introduce another value unit. Historical experiment runners and optional Web APIs are outside this release.

Dependency versions, including transitive packages, are constrained in `constraints.txt` and their release artifact hashes are locked in `requirements.lock`. After an intentional version update, run `python -m scripts.lock_dependencies` and review the lock diff. Hashes protect artifact integrity, not the trustworthiness of a package. Windows CPython 3.12 and Linux CPython 3.11 wheel resolution and hash checks passed locally. Linux runtime execution remains a CI check.

## Offline browser regression

Use Node.js 22 and pnpm 11.19.0:

```text
pnpm install --frozen-lockfile --ignore-scripts
pnpm exec playwright install chromium
python -m scripts.demo --gallery --output reports/demo-gallery
pnpm run test:browser reports/demo-gallery dist/browser-evidence
pnpm run test:browser:labor reports/demo-gallery/labor.html dist/browser-evidence
```

On Linux, use `pnpm exec playwright install --with-deps chromium` to install required browser system libraries. The gallery is explicitly simulated. Checks exercise the daily chart, four domain pages and labour comparisons at desktop and mobile widths. They cover language persistence, blocked storage, mobile controls, missing conversions, axis bounds and tooltip recovery. HTTP requests are blocked during these local-page tests. `pnpm audit` checks the browser tooling dependencies; CI also scans the Python lock with pip-audit. Passing tests establishes the tested software behavior, not economic validity or data redistribution rights.

## Current source access limitations (2026-12-25)

The local run on 2026-12-25 (UTC+8) checked 88 asset series. Of these, 77 gained observations, nine had no new data and two failed. Another 13 entries were skipped. The local database gained 2,978 rows. This includes 39 Turkish lira observations recovered after a timeout from the same run’s verified ECB EUR cross-rate responses. The original failed attempt remains in the run log.

Both `prices.lbma.org.uk` gold PM and silver JSON requests returned HTTP 403. The published common window ends on 2026-09-18. The local preview has observations from all 37 members through 2026-09-28 and individual series through 2026-12-24. BLS and ILOSTAT refreshed successfully. Both BLS series reach November 2026 and the annual data cover 203 countries and territories. Conversions still use the published calendar.

[LBMA's official access notice](https://www.lbma.org.uk/prices-and-data/lbma-precious-metal-prices) states that historical tables moved to MyLBMA and require the relevant IBA licence. The observed 403 alone does not establish its technical cause; public access must not be assumed. A clean machine can run offline tests and fetch independent labour data, but full current-basket reconstruction may be blocked until legitimate data access is available. No provider replacement, forward fill, automatic basket removal or access-control bypass is performed.

Downloaded data and generated pages are excluded from the public source distribution. The repository includes reproducible code and explicitly synthetic fixtures, not a redistribution licence for provider data.
