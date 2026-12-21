# Changelog

## 0.24.3 (2026-12-21)

### Bug Fixes

- fsync before swap on rotate, handle zero-filled tails/EINTR, and fail closed on sealed corruption

## 0.23.2 (2026-09-15)

### Bug Fixes

- skip torn tails instead of failing closed on replay

## 0.23.0 (2026-09-15)

### Bug Fixes

- make WAL recovery bounded and retry-safe

