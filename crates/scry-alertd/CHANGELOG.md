# Changelog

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

## 0.24.3 (2026-12-21)

### Bug Fixes

- enforce auth/admission middleware before JSON extraction, validate test_send intent first, and fix IPv6/multi-addr webhook pinning
- use capped exponential backoff when waiting on concurrent test_send results

### Chores

- allow clippy double_must_use on async_trait traits

## 0.24.1 (2026-09-26)

### Bug Fixes

- harden clustered evaluation, state, and control store

## 0.24.0 (2026-09-22)

### Features

- add durable scalar evaluation slice
- add notification target administration
- add Cross Notifier target format

### Bug Fixes

- converge target projections across replicas

### Tests

- cover control bearer rejection

