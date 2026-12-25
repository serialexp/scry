# Changelog

## 0.29.0 (2026-12-25)

### Features

- report memory in use next to RSS

### Bug Fixes

- survive blocks compacted while a partition is reread

## 0.28.0 (2026-12-24)

### Bug Fixes

- do not count sorted groups many times over

### Performance Improvements

- read the label indexes of many blocks at once
- cache footers and fetch each row group in one round

## 0.26.0 (2026-12-23)

### Features

- add object-store dashboard storage and query-wire RPCs

## 0.24.3 (2026-12-21)

### Bug Fixes

- drain ingest connections before flush, return ACK_THROTTLED on commit failure, preserve WAL batches, and box StructuredMetric tail payload
- isolate per-attempt object-store registry, isolate query control-plane permits, guard trace label scans, and harden label warmer
- fix worker replay window for fast-clock clients and avoid cloning replay map per handshake

### Chores

- satisfy Rust 1.99 clippy lints in server library and integration tests

## 0.24.1 (2026-09-26)

### Bug Fixes

- close object-store consistency gaps
- make grouping, projections, and issue queries scale safely

## 0.24.0 (2026-09-22)

### Features

- add issue details and memory pressure recovery
- add durable scalar evaluation slice

## 0.23.4 (2026-09-18)

### Bug Fixes

- track meta.json sizes in catalog for correct admission budgets

## 0.23.3 (2026-09-16)

### Bug Fixes

- widen input meta budget and surface compaction failures

## 0.23.0 (2026-09-15)

### Features

- establish the logs v2 reader contract
- add negotiated logs v2 ingestion
- add durable occurrence foundation
- serve issue list over the query wire protocol

### Bug Fixes

- make WAL recovery bounded and retry-safe

## 0.22.0 (2026-09-05)

### Features

- bound compactor memory use
- preserve structured metric points
- stream structured points over live tail

### Bug Fixes

- harden bounded resource handling
- complete resource envelope hardening
- keep control-plane requests available

