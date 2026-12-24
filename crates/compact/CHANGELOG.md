# Changelog

## 0.27.0 (2026-12-24)

### Features

- read merge inputs a few pages at a time

### Bug Fixes

- stop reserving merge memory that is never used

## 0.24.3 (2026-12-21)

### Bug Fixes

- report zero-grace reaps and resource failures per pass
- backfill missing meta.json sizes during the full walk
- estimate merge reader memory from pages, not whole row groups
- shrink unfittable merges to the smallest inputs that fit and skip refused plans
- refuse an unfittable merge whole instead of shrinking it

## 0.24.2 (2026-12-03)

### Bug Fixes

- bound ordered merges and select candidates in SQLite

## 0.24.1 (2026-09-26)

### Bug Fixes

- close object-store consistency gaps
- read the merged metrics block on one partition

## 0.23.4 (2026-09-18)

### Bug Fixes

- remove input meta budget — it was never in the estimate
- track meta.json sizes in catalog for correct admission budgets

## 0.23.3 (2026-09-16)

### Bug Fixes

- widen input meta budget and surface compaction failures

## 0.23.0 (2026-09-15)

### Features

- require conditional S3 semantics
- establish the logs v2 reader contract
- add durable occurrence foundation

## 0.22.0 (2026-09-05)

### Features

- bound compactor memory use
- preserve structured metric points

### Bug Fixes

- harden bounded resource handling
- complete resource envelope hardening

