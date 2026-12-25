# Changelog

## 0.29.0 (2026-12-25)

### Features

- report memory in use next to RSS

## 0.28.0 (2026-12-24)

### Features

- show each agent's failing and skipped scrapes

### Bug Fixes

- limit a scrape only by the size of its page

## 0.27.0 (2026-12-24)

### Bug Fixes

- spread scrapes across the interval

## 0.24.3 (2026-12-21)

### Bug Fixes

- confirm batch acks, retry throttled batches, and bound status send
- harden scrape annotations, UTF-8 escapes, queue backpressure, and status capacity
- sanitize wire label lengths, detect CRI inode rotation/split UTF-8, and prune deleted pods on K8s watch relist

## 0.24.2 (2026-12-03)

### Bug Fixes

- bound log and scrape buffers during ingest outages

## 0.23.0 (2026-09-15)

### Features

- establish the logs v2 reader contract
- add durable occurrence foundation

## 0.22.0 (2026-09-05)

### Features

- pull profiles from opted-in pods

