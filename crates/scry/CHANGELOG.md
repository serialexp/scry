# Changelog

## 0.24.2 (2026-12-03)

### Bug Fixes

- bound ordered merges and select candidates in SQLite

## 0.24.1 (2026-09-26)

### Bug Fixes

- harden clustered evaluation, state, and control store
- close object-store consistency gaps
- make grouping, projections, and issue queries scale safely

## 0.24.0 (2026-09-22)

### Features

- add issue details and memory pressure recovery
- add durable scalar evaluation slice
- add notification target administration
- add Cross Notifier target format

### Bug Fixes

- converge target projections across replicas

### Tests

- cover control bearer rejection

## 0.23.0 (2026-09-15)

### Features

- require conditional S3 semantics
- add negotiated logs v2 ingestion
- add durable occurrence foundation
- add fingerprint v1 grouping and bounded catalog query
- serve issue list over the query wire protocol
- integrate error processing into ingestd maintenance loop

## 0.22.0 (2026-09-05)

### Features

- bound compactor memory use
- preserve structured metric points
- stream structured points over live tail

### Bug Fixes

- harden bounded resource handling
- complete resource envelope hardening

