# Changelog

## 0.24.3 (2026-12-21)

### Bug Fixes

- report zero-grace reaps and resource failures per pass
- honor configured compaction reap grace during catalog convergence
- honor --no-reconcile, avoid double cold-boot full_walk, and handle SIGTERM shutdown in leased mode

## 0.24.2 (2026-12-03)

### Bug Fixes

- bound ordered merges and select candidates in SQLite

## 0.24.1 (2026-09-26)

### Bug Fixes

- close object-store consistency gaps

## 0.23.0 (2026-09-15)

### Features

- require conditional S3 semantics

## 0.22.0 (2026-09-05)

### Features

- bound compactor memory use

### Bug Fixes

- harden bounded resource handling
- complete resource envelope hardening

