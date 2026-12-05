# Incremental loading and historical recovery

The incremental model is
[`int_events_deduplicated`](analytics/models/intermediate/int_events_deduplicated.sql).
It reads the Bronze Parquet files through the ephemeral `stg_events` model and
keeps one row per `event_id`. Its downstream models build the dimensions and
daily facts.

## Initial load and full refresh

With Bronze files already downloaded, run from `analytics/`:

```bash
dbt build --profiles-dir .
```

If the intermediate table does not exist, the model reads **all available Bronze
partitions in this one build**. It does not select a fixed demonstration date.
Downstream marts therefore receive the complete deduplicated input immediately.

A full refresh also reads all available partitions:

```bash
dbt build --profiles-dir . --full-refresh --select int_events_deduplicated+
```

An incremental table that exists but contains no rows has no watermark. It also
reads all available partitions, instead of attempting to cast a missing date.
These cases still require readable Bronze Parquet files; this change does not
create or download missing source data.

## Normal incremental builds

The project default in [`dbt_project.yml`](analytics/dbt_project.yml) is:

```yaml
vars:
  gh_archive_lookback_days: 3
```

For an existing non-empty intermediate table, the model:

1. Reads the greatest **partition date** already loaded.
2. Subtracts the configured number of calendar days.
3. Renders that lower bound as a date literal in the model SQL.
4. Reads every available partition on or after that date, including new dates.
5. Deduplicates the selected events and upserts them using `event_id`.

For example, a latest loaded partition of `2024-01-18` produces an inclusive
lower bound of `2024-01-15` with the default setting. A file added later to
`date=2024-01-15` is included in the next build. There is no upper bound, so a
new partition dated `2024-01-19` is included as well.

The watermark follows `partition_date`, not `event_date`: an event whose timestamp
differs from its archive partition must not advance the partition watermark to
the wrong day. The existing `late_events` warning still reports these mismatches.

Increase or decrease the window for a particular run:

```bash
dbt build --profiles-dir . --vars '{"gh_archive_lookback_days": 7}'
```

The value must be a non-negative integer. Zero rereads the latest loaded
partition and any later partitions. Three days is a configurable recovery policy,
not a source-delivery guarantee. Wider windows reread more data.

## Recover a partition older than the window

For a file added to an older partition, choose an inclusive start date:

```bash
dbt build --profiles-dir . --select int_events_deduplicated+ \
  --vars '{"gh_archive_reprocess_from": "2024-01-10"}'
```

During an incremental build, this value overrides the calculated lookback start.
DuckDB validates and normalizes the date. The run rereads all available partitions
from that date onwards, then rebuilds the downstream marts selected by `+`.
Existing events outside the selected source range remain in the target table.
Repeating the same recovery does not append duplicate event identifiers.

Choose a start date at or before the oldest affected partition. Partitions older
than the normal lookback are not discovered automatically: use this recovery
command, widen the window, or perform a full refresh. This mechanism handles
additions and event updates; it does not reconcile deletions of events from
Bronze. Initial loads and full refreshes always read all partitions, even if the
recovery variable is supplied.

## Regression checks

The tests invoke the actual dbt Fusion executable against temporary DuckDB
databases and tiny generated Bronze partitions. They do not read or modify the
repository's real warehouse and do not download GH Archive events.

Install the dependencies with `uv sync --locked` and make the dbt Fusion runtime
available on `PATH`. From the repository root, run:

```bash
uv run --locked python -m unittest discover -s tests -p 'test_incremental_loading.py' -v
```

Set `DBT_BINARY` to an executable path if dbt is not on `PATH`.

The suite covers the initial multi-day build, repeated builds, a late partition
at the lookback boundary, a configurable wider window, explicit historical
recovery, an empty existing target, a full refresh, updates to an existing event,
invalid lookback settings and disagreement between event and partition dates.
The fixtures also check reconciliation between the
intermediate row count and the repository daily fact totals. The original dbt
data tests run as part of each fixture build.

These are correctness checks on small fixtures, not a new throughput or memory
benchmark of the 16.1-million-event dataset.

The nine regression tests passed with dbt Fusion 2.0.12. Both the initial-load
omission and the late-partition omission were reproduced before the model change.
