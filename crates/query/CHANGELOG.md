# Changelog

## 0.29.0 (2026-12-25)

### Features

- repeat an earlier survey's queries

### Performance Improvements

- stop reading columns early when that is wasted

## 0.28.0 (2026-12-24)

### Features

- add a survey of query times against a running daemon

### Bug Fixes

- do not count sorted groups many times over

### Performance Improvements

- read the label indexes of many blocks at once
- read only the needed columns when labels are joined
- answer "is this a structured point" without reading points
- cache footers and fetch each row group in one round
- report peak memory in the scan benchmark

## 0.24.3 (2026-12-21)

### Bug Fixes

- honour --show for remote scry get
- fix cache weight/cancel races, filter MetricsTable v1/v2 predicates, push down v3 projections, and fix clippy 1.99
- preserve 30s result-cache bucketing and stream batches in scry get --remote

## 0.24.1 (2026-09-26)

### Bug Fixes

- close object-store consistency gaps

## 0.24.0 (2026-09-22)

### Features

- add issue details and memory pressure recovery
- add durable scalar evaluation slice

## 0.23.0 (2026-09-15)

### Features

- require conditional S3 semantics
- establish the logs v2 reader contract
- add durable occurrence foundation
- serve issue list over the query wire protocol

## 0.22.0 (2026-09-05)

### Features

- preserve structured metric points
- expose structured points in SQL
- add structured metric SQL accessors

