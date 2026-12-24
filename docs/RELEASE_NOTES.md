# diagnostic-v0.1-candidate

Research source candidate; GitHub source publication is not a production-index release.

## 2026-12-25 — Refresh visibility and a complete offline gallery

- The local refresh added 2,978 market observations across 77 series. Nine checked series had no additions. Both LBMA precious-metal requests returned HTTP 403. The published basket still ends on 2026-09-18.
- A labelled preview shows individual series through 2026-12-24 and a 37-member common window through 2026-09-28. Published domain views and wage conversions remain tied to the previous complete generation.
- The labour snapshot covers 203 countries and territories. The latest US monthly earnings and hours observations are from November 2026.
- The home page now explains partial results. Market downloads retry transient timeouts and selected gateway errors once. Local diagnostics distinguish labour, market publication and preview results.
- On a labour-only installation the server opens the available page and shows original-currency earnings trends while market benchmarks are unavailable.
- All six pages default to English, honour saved Chinese preferences and work with browser storage disabled. Mobile chart controls collapse and the main chart displays the full range of each visible series.
- The offline gallery now includes multi-country earnings, missing conversions and the current v0.4 basket. Browser checks cover the gallery in both languages. Official data and generated reports remain local.

## Earlier changes

Final source review on 2026-09-08 added regression coverage for English labels after chart interaction, language persistence, diagnostic table headings, and scheduler recovery after a failed run. Shutdown now waits for an active refresh to complete, and missing refresh dependencies fail visibly at startup. Windows launch prefers a project virtual environment. Scheduled refresh is ordinary Python tied to the server lifecycle; it does not use AI.

- Public files are selected individually; exported trees do not contain repository history, market databases or internal working notes.
- Added a synthetic offline example, ordered official-data rebuild, public export checks and CI configuration.
- Reject invalid prices, duplicate dates/columns, invalid bases and ambiguous category membership before index computation. Undefined correlations are represented as null; zero remaining weights are marked as skipped.
- Daily refresh supports the registered ECB identifiers, fills historical gaps, retains raw responses on revision conflicts and returns failure when a source or derived output fails. A revision comparison allows only relative floating-point roundoff of 1e-12.
- Daily, domain and snapshot outputs share a read-only SQLite backup and are published as a complete generation through an atomic pointer switch. Failed refreshes preserve the previous published generation; a local report server follows the current pointer.
- Dynamic domain trends are named Domain ICATI. Existing machine keys remain compatibility aliases.
- Requests was upgraded from 2.32.3 to 2.34.2 after reviewing the upstream [release history](https://requests.readthedocs.io/en/latest/community/updates/) and [security advisory](https://github.com/psf/requests/security/advisories/GHSA-gc5v-m9x4-r6x2). The upstream temporary-file issue concerns direct use of the extraction utility, not ordinary HTTP calls; the upgrade is dependency maintenance, not evidence of an exploit in SVU.
- Pytest was upgraded to 9.0.3 for its upstream temporary-directory security fix; see the [pytest changelog](https://docs.pytest.org/en/latest/changelog.html). Python dependencies have a full artifact hash lock, and browser tooling uses a pnpm integrity lock. Dated scans on 2026-09-07 found no known vulnerabilities in either dependency set.
- Rebuild validates input manifests and hashes. Refresh retains distinct raw response revisions, rejects duplicate daily observations and reuses ECB reference responses within a run.
- Fixed tooltip recovery after an empty daily window, mobile page overflow and large-series domain chart extrema calculations. Added synthetic full-page gallery and automated Chromium interaction checks at 1440 and 390 pixels.

On 2026-09-07, an isolated live reconstruction, live incremental refresh, 58 historical endpoint probes and real-data browser checks all passed. The complete official basket still ends on 2025-12-30; newer individual observations do not extend it. Local tests ran on Windows; Linux runtime and remote GitHub CI execution remain unverified. Remote history and data redistribution rights are outside this source candidate. Test success is not an economic claim.

## 2026-10-23: labour and earnings

- Added official BLS monthly and ILOSTAT annual ingestion with atomic page replacement and raw-response hashes.
- Added bilingual country multiselect, one-chart comparison, explicit reference-unit conversions, independent survey selection and missing-data notices. Country colors remain stable when selections change.
- Unified module navigation and added a stable file-based homepage, preserving dated generations.
- Documented the source layout and kept data, databases, private workspace files and generated artifacts outside the release allowlist.
- Live refresh: labour succeeded; 1,322 new asset observations were inserted, but two LBMA HTTP 403 failures preserved the previous complete market publication. See the current access limitations in REPRODUCIBILITY.md.

### Dependency audit follow-up

GitHub Actions passed the Python 3.11/3.12 functional and browser jobs. Its dependency audit reported PYSEC-2026-4320 in certifi 2026.7.22 and PYSEC-2026-4175/4176/4177 in urllib3 2.7.0. Pins were updated to the reported fixed versions, certifi 2026.10.19 and urllib3 2.8.0, with PyPI artifact hashes regenerated. No advisories were ignored and the audit gate remains enabled.


## 2026-11-02: official data refresh

- Refreshed BLS and ILOSTAT successfully; coverage remains 203 countries/territories and the latest BLS observation remains September 2026.
- Added 434 asset observations locally. Of the 88 checked assets, 77 received new observations, 9 had no new observations and 2 failed; another 13 entries were skipped.
- Both LBMA gold and silver JSON endpoints still return HTTP 403. The prior complete market publication is retained, with its common window ending on 2026-09-18. Labour conversions continue to use that published basket.
- Bilingual desktop/mobile labour browser checks passed after the refresh, including country selection and date-window retention.
- Updated both README versions and reproducibility notes. Downloaded data, databases and generated pages remain local and are excluded from the public source repository.
