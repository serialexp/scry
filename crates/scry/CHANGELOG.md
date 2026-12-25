# Changelog

## 0.29.0 (2026-12-25)

### Features

- report memory in use next to RSS

### Bug Fixes

- stop idle threads from holding freed memory

## 0.28.0 (2026-12-24)

### Performance Improvements

- cache footers and fetch each row group in one round

## 0.26.0 (2026-12-23)

### Bug Fixes

- choose a TLS provider so the pod watcher starts

## 0.25.0 (2026-12-22)

### Features

- commit notification intents with alert transitions
- deliver monitor notifications from the durable outbox
- expose notification deliveries and check selected targets
- hold notifications during silences

### Bug Fixes

- do not send a held alert of a disabled monitor

### Refactoring

- give webhook sending its own bounded transport
- keep the convergence consumer above the test module

## 0.24.3 (2026-12-21)

### Bug Fixes

- report zero-grace reaps and resource failures per pass
- harden alertd proxy path checks and logout CSRF
- enforce auth/admission middleware before JSON extraction, validate test_send intent first, and fix IPv6/multi-addr webhook pinning
- honor configured compaction reap grace during catalog convergence
- decouple --errors-db worker from --no-maintenance
- make tail relay reader cancel-safe, add timeouts, and cancel tasks on shutdown
- route tracing logs to stderr and allow scry list --no-reconcile without objstore env
- close active tail streams on graceful shutdown and fix clippy 1.99 test lints
- use capped exponential backoff when waiting on concurrent test_send results
- honor --no-reconcile, avoid double cold-boot full_walk, and handle SIGTERM shutdown in leased mode

### Chores

- allow clippy double_must_use on async_trait traits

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

