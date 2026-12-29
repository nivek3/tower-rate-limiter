# tower-rate-limiter

[Crates.io](https://crates.io/crates/tower-rate-limiter) ·
[API docs](https://docs.rs/tower-rate-limiter) ·
[Book](https://nivek3.github.io/tower-rate-limiter/) ·
[Examples](https://github.com/nivek3/tower-rate-limiter/tree/main/examples)

Keyed HTTP rate limiting middleware for [Tower](https://github.com/tower-rs/tower).

- Tower-first core with optional Axum integration
- Fixed-window policies plus Memory, Redis, and PostgreSQL GCRA for smooth quotas
- Custom policies, keys, responses, bypass rules, and policy-failure behavior
- IETF draft `RateLimit` and `RateLimit-Policy` response fields

## Quick start

Use Rust 1.96 or newer. The default `memory` feature includes `MemoryStore`. This example
uses Tokio to send three requests to a Tower service in the same process.

```toml
[dependencies]
tower-rate-limiter = "0.2.0"
http = "1"
tokio = { version = "1", features = ["macros", "rt"] }
tower = { version = "0.5", features = ["util"] }
```

Put this in `src/main.rs` and run `cargo run`. The policy allows two requests per IP
in a 60-second window.

```rust
use std::{convert::Infallible, error::Error, net::SocketAddr, time::Duration};
use http::{Request, Response};
use tower::{Layer, ServiceExt, service_fn};
use tower_rate_limiter::{FixedWindow, IpKeyExtractor, MemoryStore, RateLimitLayer};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let policy = FixedWindow::new(MemoryStore::new(), 2, Duration::from_secs(60))?;
    let limiter = RateLimitLayer::builder(IpKeyExtractor::new())
        .policy_name("public-api")
        .with_policy(policy)
        .build()?;
    let service = limiter.layer(service_fn(|_: Request<()>| async {
        Ok::<_, Infallible>(Response::new(()))
    }));

    let peer: SocketAddr = "127.0.0.1:8080".parse()?;
    for _ in 0..3 {
        let request = Request::builder().extension(peer).body(())?;
        let response = service.clone().oneshot(request).await?;
        println!("{}", response.status());
    }
    Ok(())
}
```

You should see `200 OK` twice, then `429 Too Many Requests`. The rejected response includes
`Retry-After`. The example supplies the peer address that `IpKeyExtractor` reads from request
extensions. See the [Axum example](examples/axum_memory.rs) for a server using `ConnectInfo`.

> `MemoryStore` keeps fixed-window counters in one process. Use `RedisStore` with
> `FixedWindow`, or another shared `RateLimitPolicy`, when several application instances must
> enforce the same quota.

## Upgrading to 0.2

From 0.1.x, replace `.with_store(store).limit(n).window(duration)` with
`.with_policy(FixedWindow::new(store, n, duration)?)`. Custom stores now implement
`FixedWindowStore`. For dynamic quotas, implement `RateLimitPolicy` in place of `LimitProvider`.
The policy receives a scoped client key, so extract any request-specific identity first.

Upgrading from 0.1.6, alpha.0 or alpha.1 changes the keys used for shared counters and custom
encoders. Review the [migration notes](https://nivek3.github.io/tower-rate-limiter/configuration.html#policy-identity-and-state-sharing)
before rollout. The key format is unchanged from `0.2.0-alpha.2`.

## GCRA backends

The Generic Cell Rate Algorithm (GCRA) replenishes quota continuously. All three adapters use
`GcraQuota`. A key regains `rate` requests over `period`, up to a maximum of `burst` requests.
For example, the policies below let a fresh key make 20 requests immediately and then regain
one request every 600 ms. Every built-in GCRA adapter charges one request per check.

`GcraQuota` rounds its emission interval **up** to whole microseconds so quota rounding itself
does not increase the configured rate. Redis retains upstream floating-point arithmetic and can
admit fewer or more requests at precision boundaries; it does not promise strict microsecond
enforcement. The adapters return the same `Decision` meanings—limit, window, remaining capacity,
reset, and, after rejection, the earliest retry—but do not promise identical timing fields or
identical admission at every boundary. See the [GCRA overview](https://nivek3.github.io/tower-rate-limiter/gcra.html).

### Memory

Use `MemoryGcra` for a single process. It delegates GCRA accounting to `governor`; cloned policies
share their in-process state, while separately constructed policies do not. It has no async runtime
or external-service dependency.

```toml
[dependencies]
tower-rate-limiter = { version = "0.2.0", default-features = false, features = ["memory-gcra"] }
```

```rust
use std::{error::Error, time::Duration};
use tower_rate_limiter::{GcraQuota, IpKeyExtractor, MemoryGcra, RateLimitLayer};

fn configure() -> Result<RateLimitLayer<IpKeyExtractor, MemoryGcra>, Box<dyn Error>> {
    let quota = GcraQuota::new(100, Duration::from_secs(60), 20)?;
    let limiter = RateLimitLayer::builder(IpKeyExtractor::new())
        .policy_name("public-api")
        .with_policy(MemoryGcra::new(quota))
        .build()?;
    Ok(limiter)
}
```

For a runnable server with application-owned periodic cleanup, see
[`axum_memory_gcra.rs`](examples/axum_memory_gcra.rs). An unbounded stream of new keys requires
an explicit cleanup and memory-budget strategy; `MemoryGcra` does not automatically evict keys.

### Redis

Use `RedisGcra` when replicas need one shared rate. It runs against ordinary Redis with scripting
enabled—no Redis Stack or `redis-cell` module is required. The pinned upstream Lua artifact itself
requires Redis 3.2 or newer.

```toml
[dependencies]
redis = "1"
tower-rate-limiter = { version = "0.2.0", default-features = false, features = ["redis-gcra", "runtime-tokio"] }
```

```rust
use std::{error::Error, time::Duration};
use tower_rate_limiter::{GcraQuota, IpKeyExtractor, RateLimitLayer, RedisGcra};

async fn configure() -> Result<RateLimitLayer<IpKeyExtractor, RedisGcra>, Box<dyn Error>> {
    let client = redis::Client::open("redis://127.0.0.1/")?;
    let connection = client.get_multiplexed_async_connection().await?;
    let quota = GcraQuota::new(100, Duration::from_secs(60), 20)?;

    let limiter = RateLimitLayer::builder(IpKeyExtractor::new())
        .policy_name("public-api")
        .with_policy(RedisGcra::new(connection, quota).with_namespace("my-service"))
        .build()?;
    Ok(limiter)
}
```

Use `runtime-smol` instead of `runtime-tokio` for Smol. The
[Redis GCRA guide](https://nivek3.github.io/tower-rate-limiter/redis-gcra.html) documents Redis
permissions, failure behavior, and operational limits.
See [`axum_redis_gcra.rs`](examples/axum_redis_gcra.rs) for a complete runnable Axum server.

### PostgreSQL

Use `PostgresGcra` when PostgreSQL is the shared state service. It uses a caller-owned `sqlx::PgPool`
and the application's PostgreSQL clock. Before traffic begins, apply
[`migrations/postgres/0001_gcra.sql`](migrations/postgres/0001_gcra.sql) with the application's
migration runner; the library never creates schema objects at runtime. This adapter is Tokio-only
through SQLx.

```toml
[dependencies]
sqlx = { version = "0.9", default-features = false, features = ["postgres", "runtime-tokio"] }
tower-rate-limiter = { version = "0.2.0", default-features = false, features = ["postgres-gcra"] }
```

```rust
use std::{error::Error, time::Duration};
use tower_rate_limiter::{GcraQuota, IpKeyExtractor, PostgresGcra, RateLimitLayer};

fn configure(pool: sqlx::PgPool) -> Result<RateLimitLayer<IpKeyExtractor, PostgresGcra>, Box<dyn Error>> {
    let quota = GcraQuota::new(100, Duration::from_secs(60), 20)?;
    let limiter = RateLimitLayer::builder(IpKeyExtractor::new())
        .policy_name("public-api-v2")
        .with_policy(PostgresGcra::new(pool, quota).with_namespace("my-service"))
        .build()?;
    Ok(limiter)
}
```

The [Memory GCRA](https://nivek3.github.io/tower-rate-limiter/memory-gcra.html),
[Redis GCRA](https://nivek3.github.io/tower-rate-limiter/redis-gcra.html), and
[PostgreSQL GCRA](https://nivek3.github.io/tower-rate-limiter/postgres-gcra.html) guides cover
their state, namespace, migration, permission, and cleanup contracts.

`IpKeyExtractor` reads the peer socket address from request extensions. When using forwarded
client-IP headers, define and enforce the trusted-proxy boundary first. See
[Axum and Redis](https://nivek3.github.io/tower-rate-limiter/adapters.html) and the
[production guide](https://nivek3.github.io/tower-rate-limiter/production.html).

## Documentation

- [Quick start](https://nivek3.github.io/tower-rate-limiter/getting-started.html)
- [Configuration](https://nivek3.github.io/tower-rate-limiter/configuration.html)
- [How it works](https://nivek3.github.io/tower-rate-limiter/concepts.html)
- [GCRA backends](https://nivek3.github.io/tower-rate-limiter/gcra.html)
- [Examples](https://nivek3.github.io/tower-rate-limiter/examples.html)
- [API documentation](https://docs.rs/tower-rate-limiter)

## Benchmarks

The repository includes a Docker Compose benchmark harness with isolated Redis, a benchmark server,
and an optional in-network `wrk` load generator. Results are written to `benchmarks/output/` with
raw measurements, `summary.csv`, and `report.txt`. See the
[benchmark guide](https://github.com/nivek3/tower-rate-limiter/blob/main/benchmarks/README.md)
for local runs, resource limits, and reproducible settings.

## Contributing

Bug reports, feature requests, and contributions are welcome through
[GitHub Issues](https://github.com/nivek3/tower-rate-limiter/issues).

## License

Licensed under either

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE)); or
- MIT License ([LICENSE-MIT](LICENSE-MIT)).

The vendored Redis GCRA artifact and its upstream notices are documented in
[THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).
