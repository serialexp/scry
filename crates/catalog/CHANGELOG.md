# Changelog

## 0.28.0 (2026-12-24)

### Performance Improvements

- read the label indexes of many blocks at once

## 0.26.0 (2026-12-23)

### Features

- add dashboards SQLite index table

## 0.24.3 (2026-12-21)

### Bug Fixes

- backfill missing meta.json sizes during the full walk
- add busy_timeout, chunk label IN queries, and populate out-of-order superseded_by
- populate compacted_from from block_lineage in compaction_inputs

## 0.24.2 (2026-12-03)

### Bug Fixes

- bound ordered merges and select candidates in SQLite

## 0.24.1 (2026-09-26)

### Bug Fixes

- close object-store consistency gaps

## 0.23.4 (2026-09-18)

### Bug Fixes

- track meta.json sizes in catalog for correct admission budgets

## 0.23.0 (2026-09-15)

### Features

- establish the logs v2 reader contract
- add fingerprint v1 grouping and bounded catalog query

