# Changelog

All notable changes to this project will be documented in this file.

## [Unreleased]

## [0.2.0](https://github.com/nivek3/tower-rate-limiter/compare/v0.1.6...v0.2.0) - 2026-12-29

### Added

- Choose fixed windows or continuously replenishing GCRA quotas through `with_policy`.
  GCRA supports memory, Redis and PostgreSQL. PostgreSQL users must apply
  `migrations/postgres/0001_gcra.sql` before serving requests.
- Implement `RateLimitPolicy` to return a `Decision` for each client key. Allowed requests
  expose the named decisions through `RateLimitContext::decisions()`.

### Breaking changes and migration

- Replace `.with_store(store).limit(n).window(duration)` with
  `.with_policy(FixedWindow::new(store, n, duration)?)`. Custom stores now implement
  `FixedWindowStore` and return `FixedWindowUsage`. Custom policies replace `LimitProvider`.
- Replace `StoreFailureMode`, `store_failure_mode` and `RateLimitError::Store` with
  `PolicyFailureMode`, `policy_failure_mode` and `RateLimitError::Policy`.
- Use `RateLimitContext::decisions()` in place of `policies()`. Custom response factories
  now receive a `PolicyDecision` on quota rejection.
- Scoped keys now start with the byte length of the policy name. When upgrading from 0.1.6,
  alpha.0 or alpha.1, review custom key encoders and switch replicas together to avoid splitting
  counters. The format is unchanged from alpha.2 ([#88](https://github.com/nivek3/tower-rate-limiter/pull/88)).

### Fixed

- Redis fixed windows keep the charge when the remaining TTL reaches zero, avoiding an HTTP 503
  in transaction and Lua modes ([#100](https://github.com/nivek3/tower-rate-limiter/pull/100)).
- Quota rejections emit a single `Retry-After` header. The middleware releases unused Tower
  readiness reservations before responding ([#72](https://github.com/nivek3/tower-rate-limiter/pull/72),
  [#80](https://github.com/nivek3/tower-rate-limiter/pull/80)).

## [0.2.0-alpha.2](https://github.com/nivek3/tower-rate-limiter/compare/v0.2.0-alpha.1...v0.2.0-alpha.2) - 2026-12-29

### Fixed

- release unused Tower readiness reservations before responding ([#80](https://github.com/nivek3/tower-rate-limiter/pull/80))
- emit a single Retry-After on quota rejection ([#72](https://github.com/nivek3/tower-rate-limiter/pull/72))

### Other

- *(deps)* replace four yanked versions in Cargo.lock ([#98](https://github.com/nivek3/tower-rate-limiter/pull/98))
- target alpha.2 in installation examples and correct the Axum allowlist guide ([#96](https://github.com/nivek3/tower-rate-limiter/pull/96))
- simplify the Axum Redis example and clarify store cloning ([#94](https://github.com/nivek3/tower-rate-limiter/pull/94))
- *(memory-gcra)* disable unused governor jitter dependencies ([#90](https://github.com/nivek3/tower-rate-limiter/pull/90))
- skip temporary strings for plain Draft 11 policy names ([#86](https://github.com/nivek3/tower-rate-limiter/pull/86))
- [**breaking**] length-prefix scoped keys and report formatting errors ([#88](https://github.com/nivek3/tower-rate-limiter/pull/88))
- format client keys directly into the scoped key ([#84](https://github.com/nivek3/tower-rate-limiter/pull/84))
- *(postgres)* share the GCRA namespace across clones and checks ([#82](https://github.com/nivek3/tower-rate-limiter/pull/82))
- *(redis)* assemble transport keys in one allocation ([#78](https://github.com/nivek3/tower-rate-limiter/pull/78))
- *(redis)* reuse the fixed-window Lua script across increments ([#76](https://github.com/nivek3/tower-rate-limiter/pull/76))
- size rate limit fields before transferring header buffers ([#74](https://github.com/nivek3/tower-rate-limiter/pull/74))
- share immutable policy names across decisions ([#70](https://github.com/nivek3/tower-rate-limiter/pull/70))
- *(postgres)* allow time for burst checks across database round trips ([#68](https://github.com/nivek3/tower-rate-limiter/pull/68))
- append escaped policy and client keys into one buffer ([#65](https://github.com/nivek3/tower-rate-limiter/pull/65))
- separate fixed window decisions from future polling ([#63](https://github.com/nivek3/tower-rate-limiter/pull/63))
- *(redis)* centralize GCRA reply tolerance checks ([#61](https://github.com/nivek3/tower-rate-limiter/pull/61))
- clarify printable ASCII policy name boundaries ([#59](https://github.com/nivek3/tower-rate-limiter/pull/59))
- *(redis)* share transport key formatting across adapters ([#57](https://github.com/nivek3/tower-rate-limiter/pull/57))
- *(gcra)* make microsecond rounding explicit ([#55](https://github.com/nivek3/tower-rate-limiter/pull/55))
- *(redis)* use checked conversion for fixed window milliseconds ([#53](https://github.com/nivek3/tower-rate-limiter/pull/53))
- cover fractional and saturated rate limit header durations ([#51](https://github.com/nivek3/tower-rate-limiter/pull/51))
- *(deps)* bump the cargo-dependencies group across 1 directory with 4 updates ([#49](https://github.com/nivek3/tower-rate-limiter/pull/49))
- *(deps)* bump the cargo-dependencies group across 1 directory with 3 updates ([#46](https://github.com/nivek3/tower-rate-limiter/pull/46))
- *(deps)* bump redis ([#43](https://github.com/nivek3/tower-rate-limiter/pull/43))
- update author and repository references

## [0.2.0-alpha.1](https://github.com/nivek3/tower-rate-limiter/compare/v0.2.0-alpha.0...v0.2.0-alpha.1) - 2026-11-03

### Added

- update configuration functions for GCRA policies

## [0.2.0-alpha.0](https://github.com/nivek3/tower-rate-limiter/compare/v0.1.6...v0.2.0-alpha.0) - 2026-11-01

### Added

- Add the Redis path HTTP benchmark harness ([#30](https://github.com/nivek3/tower-rate-limiter/pull/30)).

- Add `MemoryGcra`, `RedisGcra`, and `PostgresGcra` policies behind a common `GcraQuota` and
  `Decision` contract. Memory delegates to governor; Redis uses an attributed upstream Lua
  artifact on ordinary Redis; PostgreSQL uses an application-applied, versioned SQL migration.
- Add explicit Memory GCRA key pruning and an approximate tracked-key count for application-owned
  high-cardinality housekeeping.
- Add the PostgreSQL GCRA migration at `migrations/postgres/0001_gcra.sql`; applications retain
  ownership of schema installation, database permissions, pool lifecycle, and cleanup scheduling.
- Add algorithm-neutral `RateLimitPolicy` and `Decision` interfaces for custom policies.

### Changed

- Move fixed-window limiting behind `FixedWindow<S: FixedWindowStore>` and configure layers with
  `RateLimitBuilder::with_policy`.
- Source response metadata, retry timing, failure handling, and request context from policy
  decisions.

### Other

- Update dependencies and README navigation since 0.1.6.

### Removed

- Remove the request-level `LimitProvider` and the old Store-driven outer limiter interface.

### Migration

- This is the first alpha of the breaking 0.2 release; APIs may change before 0.2.0. Existing Store-based builders must wrap fixed-window stores in
  `FixedWindow` and pass the resulting policy to `with_policy`.

## [0.1.6](https://github.com/nivek3/tower-rate-limiter/compare/v0.1.5...v0.1.6) - 2026-08-13

### Added

- add trusted-proxy client IP extraction and release gates ([#22](https://github.com/nivek3/tower-rate-limiter/pull/22))

### Other

- align tower-rate-limiter with Tower conventions ([#24](https://github.com/nivek3/tower-rate-limiter/pull/24))

### Added

- Add `TrustedProxyClientIpKeyExtractor` with an application-supplied synchronous trusted-peer
  policy before forwarding Headers are considered.
- Add `RateLimit::{get_ref,get_mut,into_inner}` and public `ResponseFuture` access from the crate root.

### Changed

- Make the crate root the only public module facade; implementation modules are now private.
- Rename `RateLimitService` to `RateLimit` and `RateLimitFuture` to `ResponseFuture`.
- Replace `RateLimitPolicy` with `Policy`: rename `policy_name` to `name`, add the configured
  `window`, and replace the stored `remaining` field with `Policy::remaining()`.
- Change `ResponseReason::RateLimited(limit, usage)` to `ResponseReason::RateLimited(policy)`.
- Narrow `KeyExtractor`, `LimitProvider`, `Store`, and `ResponseFactory` to their semantic bounds so
  callers can use non-`Send` local services and futures where Tower permits them.
- Separate `ReqBody` and `ResBody` throughout the Service/Future path, changing
  `ResponseFactory<B>` to `ResponseFactory<ReqBody, ResBody>`.
- Keep Axum integration focused on request extensions without adding a direct Axum dependency.
- Depend on `tower-layer` and `tower-service` directly; keep the full `tower` utility crate for
  development targets only.
- Return Redis increment futures directly instead of exposing `RedisStoreFuture`.

### Release policy

- On the current 0.x line, automatic release-plz releases remain patch releases. Minor and major
  version changes are prepared manually by the maintainer.

## [0.1.5](https://github.com/nivek3/tower-rate-limiter/compare/v0.1.4...v0.1.5) - 2026-08-11

### Fixed

- *(deps)* require http-extract 0.1.3 ([#20](https://github.com/nivek3/tower-rate-limiter/pull/20))

## [0.1.4](https://github.com/nivek3/tower-rate-limiter/compare/v0.1.3...v0.1.4) - 2026-08-10

### Added

- add trusted-proxy client IP extraction ([#18](https://github.com/nivek3/tower-rate-limiter/pull/18))

### Added

- Add `ClientIpKeyExtractor` for trusted-proxy deployments, using strict client-IP Header parsing
  with socket-address fallback.

## [0.1.3](https://github.com/nivek3/tower-rate-limiter/compare/v0.1.2...v0.1.3) - 2026-08-10

### Added

- *(tracing)* add optional structured tracing for Store failures ([#16](https://github.com/nivek3/tower-rate-limiter/pull/16))

### Other

- update README for clarity and quick start guide
- *(redis)* share RedisStore contract tests across runtimes ([#15](https://github.com/nivek3/tower-rate-limiter/pull/15))
- *(redis)* verify RedisStore on the Smol runtime ([#12](https://github.com/nivek3/tower-rate-limiter/pull/12))
- *(redis)* add smol support for RedisStore and implement related tests ([#13](https://github.com/nivek3/tower-rate-limiter/pull/13))

## [0.1.2](https://github.com/nivek3/tower-rate-limiter/compare/v0.1.1...v0.1.2) - 2026-08-09

### Added

- *(redis)* update dependencies and enhance Redis integration ([#11](https://github.com/nivek3/tower-rate-limiter/pull/11))
- integrate moka for memory store caching in rate limiter ([#10](https://github.com/nivek3/tower-rate-limiter/pull/10))

### Other

- simplify rate limiter internals and tests ([#9](https://github.com/nivek3/tower-rate-limiter/pull/9))
- expand mdBook guides and examples ([#6](https://github.com/nivek3/tower-rate-limiter/pull/6))
- add mdBook website with GitHub Pages deployment ([#4](https://github.com/nivek3/tower-rate-limiter/pull/4))

## [0.1.1](https://github.com/nivek3/tower-rate-limiter/compare/v0.1.0...v0.1.1) - 2026-08-07

### Added

- unify rate-limit responses and configuration ([#2](https://github.com/nivek3/tower-rate-limiter/pull/2))

### Added

- Add request bypass predicates through `RateLimitBuilder::skip`.
- Add selectable Draft 7 and Draft 11 RateLimit fields, with an option to disable both fields.

### Changed

- Centralize middleware-generated response construction and RateLimit field finalization.
- Rename `StoreErrorAction` to `StoreFailureMode`.
- Rename `RateLimitError` variants to `Key`, `Quota`, and `Store`.
- Rename caller-supplied key transformation APIs to `with_key_encoder` and `KeyEncoder`.

## [0.1.0] - 2026-08-06

### Added

- Add caller-supplied encoding for complete scoped Store keys.
- Add live Redis fixed-window integration testing in CI.

### Changed

- Consolidate charged-request evaluation and response metadata handling.
- Refactor `RateLimitBuilder` configuration while preserving static dispatch.
- Harden Redis fixed-window key handling and script-result validation.
- Pin the minimum supported Rust version to 1.96.0.

## [0.1.0-alpha.0]

### Added

- Initial prerelease.
