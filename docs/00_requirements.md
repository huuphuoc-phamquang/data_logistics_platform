# Requirements Map (Section 00)

`docs/` is organized to match the 10 categories in `Coursework Tracking
(Public).xlsx`, sheet "rubic (mini-coursework)" (47 rows, 90 required points
+ 10 bonus) - each numbered file below covers exactly one category, in
order. A companion interactive checklist (same 47 rows, filterable, with a
"how" and "proof location" per item) is kept outside this repo at
`coursework/rubric-checklist.html`.

| # | Doc | Rubric category | Rows | Pts |
|---|---|---|---|---|
| 01 | [`01_engineering_fundamentals.md`](01_engineering_fundamentals.md) | Docker & Docker Compose | 3-4 | 3 |
| 02 | [`02_data_generator_offline.md`](02_data_generator_offline.md) | Data Generator - Offline data problems | 5-10 | 12 |
| 03 | [`03_data_generator_streaming.md`](03_data_generator_streaming.md) | Data Generator - Streaming data problems | 11-14 | 8 |
| 04 | [`04_processing_jobs_spark.md`](04_processing_jobs_spark.md) | Processing Jobs - Spark | 15-20 | 16 |
| 05 | [`05_processing_jobs_flink.md`](05_processing_jobs_flink.md) | Processing Jobs - Flink | 21-25 | 13 |
| 06 | [`06_data_storage.md`](06_data_storage.md) | Data Storage | 26-27 | 4 |
| 07 | [`07_pipeline_orchestration.md`](07_pipeline_orchestration.md) | Pipeline Orchestration (DP1/DP2/DP3) | 28-33 | 12 |
| 08 | [`08_data_governance_datahub.md`](08_data_governance_datahub.md) | Data Governance - DataHub | 34-39 | 12 |
| 09 | [`09_documentation_schema_design.md`](09_documentation_schema_design.md) | Documentation - Schema design / DBeaver | 40-44 | 10 |
| 10 | [`10_novel_ideas.md`](10_novel_ideas.md) | Novel ideas (bonus, skipped) | 45-46 | 10 |

Supporting reference material, not tied to one category, linked from the
relevant numbered docs above: [`quality_report.md`](quality_report.md)
(generator output, design vs measured), [`generator_usage.md`](generator_usage.md)
(setup/usage instructions).

## Status summary

**Done**: rows 3-4, 6-14, 15, 20-44 (everything except the items below).

**Pending (code written, evidence not captured yet)**:
- Row 5 - generator output screenshot ([`02_data_generator_offline.md`](02_data_generator_offline.md) §2.3, [`quality_report.md`](quality_report.md))
- Rows 16-19 - Spark UI screenshots for skew/cardinality/schema-evolution/duplicates ([`04_processing_jobs_spark.md`](04_processing_jobs_spark.md) §1-4)
- Row 20/30/31 evidence - DP2 Airflow graph screenshot is stale, needs recapture ([`07_pipeline_orchestration.md`](07_pipeline_orchestration.md) §2)

**Verify**: Row 42 - `feat.feat_shipment_traffic` has the right columns, but
no dedicated DBeaver column-level screenshot exists yet
([`09_documentation_schema_design.md`](09_documentation_schema_design.md) §7).

**Skipped (bonus)**: Rows 45-46 - [`10_novel_ideas.md`](10_novel_ideas.md).

## Open items - what still needs a screenshot, and what needs a run

| Row(s) | What to run | What to capture | Where it goes |
|---|---|---|---|
| 5 | `python -m swiftroute_gen.quality_report` (or `docker compose run --rm generator`) | Terminal output | New `docs/img/quality-report-terminal.png`, embed in [`quality_report.md`](quality_report.md) |
| 15-19 | Run `dp2_baseline.py` then `dp2_optimizations.py` manually via `docker exec spark-master ...` (commands in [`04_processing_jobs_spark.md`](04_processing_jobs_spark.md)) | Spark UI Stages/SQL tab per demo | Replace `docs/img/skew-aqe-off.png`/`skew-aqe-on.png` (stale) + new `cardinality-before/after.png`, `schema-evolution-before/after.png`, `duplicates-before.png` |
| 20/30/31 | Trigger the `dp2_silver_gold` DAG | Airflow Graph view (7 tasks) | Replace `docs/img/dp2_silver_gold.png` (stale) |
| 42 | Open DBeaver | `feat.feat_shipment_traffic`'s Data/Properties tab | New image in [`09_documentation_schema_design.md`](09_documentation_schema_design.md) §7 |

**Comparison that needs a run** (not blocking points): §5 of
[`04_processing_jobs_spark.md`](04_processing_jobs_spark.md) - checkout
`pre-optimization` branch, trigger `build_silver`, record wall-clock;
checkout `coursework`, trigger again, record. Expected: little to no
difference (`build_silver` is identical code on both branches) - the real
per-problem timing is already printed by each demo's `elapsed:` line.

**Already decided, no action needed**: DataHub screenshots (still valid,
table shapes unchanged); `silver_baseline.*` tables deliberately not
registered in DataHub (internal scaffolding, not graded architecture);
README's architecture diagram (not a scored rubric row).
