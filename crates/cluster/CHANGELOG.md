# Changelog

## 0.24.3 (2026-12-21)

### Bug Fixes

- backfill missing meta.json sizes during the full walk
- shrink unfittable merges to the smallest inputs that fit and skip refused plans
- refuse an unfittable merge whole instead of shrinking it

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

- require conditional S3 semantics
- establish the logs v2 reader contract

## 0.22.0 (2026-09-05)

### Features

- bound compactor memory use

### Bug Fixes

- harden bounded resource handling

