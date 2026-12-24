# Changelog

## 0.28.0 (2026-12-24)

### Performance Improvements

- read the label indexes of many blocks at once

## 0.27.0 (2026-12-24)

### Bug Fixes

- stop reserving merge memory that is never used

## 0.24.3 (2026-12-21)

### Bug Fixes

- backfill missing meta.json sizes during the full walk
- estimate merge reader memory from pages, not whole row groups
- reject invalid zero/oversized bloom headers and trailing bytes
- eliminate O(S) stream scan, per-record v2 label/point allocs, v1 merge panic, and duplicate flush buffers

## 0.24.1 (2026-09-26)

### Bug Fixes

- close object-store consistency gaps

## 0.23.4 (2026-09-18)

### Bug Fixes

- track meta.json sizes in catalog for correct admission budgets

## 0.23.1 (2026-09-15)

### Bug Fixes

- skip duplicate metric descriptors during WAL replay

## 0.23.0 (2026-09-15)

### Features

- establish the logs v2 reader contract
- add negotiated logs v2 ingestion
- add durable occurrence foundation

### Bug Fixes

- make WAL recovery bounded and retry-safe

## 0.22.0 (2026-09-05)

### Features

- bound compactor memory use
- preserve structured metric points
- expose structured points in SQL
- stream structured points over live tail

### Bug Fixes

- harden bounded resource handling
- complete resource envelope hardening

