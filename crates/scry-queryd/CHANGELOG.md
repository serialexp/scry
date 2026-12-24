# Changelog

## 0.28.0 (2026-12-24)

### Performance Improvements

- cache footers and fetch each row group in one round

## 0.25.0 (2026-12-22)

### Refactoring

- keep the convergence consumer above the test module

## 0.24.3 (2026-12-21)

### Bug Fixes

- make tail relay reader cancel-safe, add timeouts, and cancel tasks on shutdown

## 0.24.1 (2026-09-26)

### Bug Fixes

- make grouping, projections, and issue queries scale safely

## 0.24.0 (2026-09-22)

### Features

- add issue details and memory pressure recovery

## 0.23.0 (2026-09-15)

### Features

- require conditional S3 semantics
- serve issue list over the query wire protocol
- integrate error processing into ingestd maintenance loop

## 0.22.0 (2026-09-05)

### Features

- preserve structured metric points
- stream structured points over live tail

### Bug Fixes

- complete resource envelope hardening

