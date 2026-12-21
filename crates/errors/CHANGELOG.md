# Changelog

## 0.24.3 (2026-12-21)

### Bug Fixes

- prevent OCC1 cursor rewind/deep recursion and preserve tip cursor on idle sweep
- add busy_timeout, chunk label IN queries, and populate out-of-order superseded_by
- fence errors snapshot upload across multipart parts and commit

## 0.24.1 (2026-09-26)

### Bug Fixes

- make grouping, projections, and issue queries scale safely

## 0.24.0 (2026-09-22)

### Features

- add issue details and memory pressure recovery
- add durable scalar evaluation slice

## 0.23.0 (2026-09-15)

### Features

- add durable occurrence foundation
- add fingerprint v1 grouping and bounded catalog query
- serve issue list over the query wire protocol
- integrate error processing into ingestd maintenance loop

