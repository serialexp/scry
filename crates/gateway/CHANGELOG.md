# Changelog

## 0.29.0 (2026-12-25)

### Features

- report memory in use next to RSS

## 0.24.3 (2026-12-21)

### Bug Fixes

- guard non-ASCII exemplar hex, charge work on failed OTLP log encodes, and satisfy clippy 1.99
- preserve shared Scry TCP on client disconnect, map ACK_REJECTED to 400, and use checked batch encoders

## 0.24.2 (2026-12-03)

### Bug Fixes

- confirm ingest delivery before acknowledging exporters

### Refactoring

- encode OTLP errors at the HTTP response boundary

## 0.24.1 (2026-09-26)

### Bug Fixes

- close object-store consistency gaps

## 0.23.0 (2026-09-15)

### Features

- establish the logs v2 reader contract
- preserve OTLP logs in logs v2
- add durable occurrence foundation

### Bug Fixes

- bound logs v2 mapping work

## 0.22.0 (2026-09-05)

### Features

- preserve structured metric points
- stream structured points over live tail

