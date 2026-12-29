# tower-rate-limiter

HTTP rate limiting for [Tower](https://github.com/tower-rs/tower) with optional Axum support.
Set quotas per IP address, account, or custom key.

[Crates.io] &ensp; [API docs] &ensp; [Book] &ensp; [Examples] &ensp; [Upgrading to 0.2.0]

[Crates.io]: https://crates.io/crates/tower-rate-limiter
[API docs]: https://docs.rs/tower-rate-limiter
[Book]: https://nivek3.github.io/tower-rate-limiter/
[Examples]: https://github.com/nivek3/tower-rate-limiter/tree/main/examples
[Upgrading to 0.2.0]: #upgrading-to-020
[axum-memory]: https://github.com/nivek3/tower-rate-limiter/blob/main/examples/axum_memory.rs
[axum-redis]: https://github.com/nivek3/tower-rate-limiter/blob/main/examples/axum_redis.rs

Use **fixed windows** to reset a quota all at once or **GCRA** to replenish it continuously.

| Backend | Fixed window | GCRA |
| --- | --- | --- |
| Memory | [MemoryStore](#quick-start) | [Setup](#memory) |
| Redis | [RedisStore][axum-redis] | [Setup](#redis) |
| PostgreSQL | — | [Setup](#postgresql) |

You can customize policies, keys, responses, bypass rules, and how to handle policy failures.
The middleware supports the IETF draft [`RateLimit` and `RateLimit-Policy` response fields](https://nivek3.github.io/tower-rate-limiter/rate-limit-fields.html).

## Quick start

This Tower service allows **two requests per IP every 60 seconds**. It uses the default
`memory` feature and runs entirely in one process.

**1. Add dependencies to `Cargo.toml`** (Rust 1.96 or newer)

```toml
[dependencies]
tower-rate-limiter = "0.2.0"
http = "1"
tokio = { version = "1", features = ["macros", "rt"] }
tower = { version = "0.5", features = ["util"] }
```

**2. Save the service in `src/main.rs`**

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

**3. Check the output of `cargo run`**

```text
200 OK
200 OK
429 Too Many Requests
```

The third response includes a `Retry-After` header. Each request carries the same peer address
in its extensions, so `IpKeyExtractor` assigns all three requests to the same key.

- **Using Axum?** See how the [Axum example][axum-memory] supplies `ConnectInfo`.
- **Behind a proxy?** Define which proxies you trust before using forwarded client IP headers.
  See the [production guide](https://nivek3.github.io/tower-rate-limiter/production.html).
- **Running multiple replicas?** Use `FixedWindow` with [`RedisStore`][axum-redis]
  or another shared `RateLimitPolicy` to enforce a single quota across instances.

## GCRA backends

The [Generic Cell Rate Algorithm (GCRA)](https://nivek3.github.io/tower-rate-limiter/gcra.html)
restores `rate` requests over each `period`, up to a maximum of `burst` requests per key.
Each check costs one request.

All three examples use the same `GcraQuota`. At **100 requests per minute** with a **burst of 20**,
a fresh key can make 20 requests immediately and then regains one request every 600 ms.

### Memory

`MemoryGcra` uses `governor` and requires no async runtime or external service. Clones share
state within a process. Separately constructed policies have independent state.

> **Key cleanup.** `MemoryGcra` never evicts keys automatically. If new keys can arrive
> indefinitely, plan for periodic cleanup and set a memory budget.

<details>
<summary>Configure MemoryGcra</summary>

```toml
[dependencies.tower-rate-limiter]
version = "0.2.0"
default-features = false
features = ["memory-gcra"]
```

```rust
use std::{error::Error, time::Duration};
use tower_rate_limiter::{GcraQuota, IpKeyExtractor, MemoryGcra, RateLimitLayer};

fn configure() -> Result<RateLimitLayer<IpKeyExtractor, MemoryGcra>, Box<dyn Error>> {
    let quota = GcraQuota::new(100, Duration::from_secs(60), 20)?;
    let policy = MemoryGcra::new(quota);

    let limiter = RateLimitLayer::builder(IpKeyExtractor::new())
        .policy_name("public-api")
        .with_policy(policy)
        .build()?;

    Ok(limiter)
}
```

</details>

- [Memory guide](https://nivek3.github.io/tower-rate-limiter/memory-gcra.html)
- [Axum example with periodic cleanup](https://github.com/nivek3/tower-rate-limiter/blob/main/examples/axum_memory_gcra.rs)

### Redis

`RedisGcra` shares quota across replicas using a Lua script. The bundled script requires
Redis 3.2 or newer with scripting enabled. Redis Stack and `redis-cell` are unnecessary.

The example uses `runtime-tokio`. For Smol, switch to `runtime-smol`.

<details>
<summary>Configure RedisGcra</summary>

```toml
[dependencies.redis]
version = "1"

[dependencies.tower-rate-limiter]
version = "0.2.0"
default-features = false
features = ["redis-gcra", "runtime-tokio"]
```

```rust
use std::{error::Error, time::Duration};
use tower_rate_limiter::{GcraQuota, IpKeyExtractor, RateLimitLayer, RedisGcra};

async fn configure() -> Result<RateLimitLayer<IpKeyExtractor, RedisGcra>, Box<dyn Error>> {
    let client = redis::Client::open("redis://127.0.0.1/")?;
    let connection = client.get_multiplexed_async_connection().await?;

    let quota = GcraQuota::new(100, Duration::from_secs(60), 20)?;
    let policy = RedisGcra::new(connection, quota).with_namespace("my-service");

    let limiter = RateLimitLayer::builder(IpKeyExtractor::new())
        .policy_name("public-api")
        .with_policy(policy)
        .build()?;

    Ok(limiter)
}
```

</details>

- [Redis guide](https://nivek3.github.io/tower-rate-limiter/redis-gcra.html)
- [Axum example](https://github.com/nivek3/tower-rate-limiter/blob/main/examples/axum_redis_gcra.rs)

### PostgreSQL

`PostgresGcra` uses your application's `sqlx::PgPool` and the PostgreSQL server clock.
This adapter requires Tokio.

> **Before serving traffic**, apply [`0001_gcra.sql`](migrations/postgres/0001_gcra.sql)
> with your migration runner. The library never creates schema objects at runtime.

<details>
<summary>Configure PostgresGcra</summary>

```toml
[dependencies.sqlx]
version = "0.9"
default-features = false
features = ["postgres", "runtime-tokio"]

[dependencies.tower-rate-limiter]
version = "0.2.0"
default-features = false
features = ["postgres-gcra"]
```

```rust
use std::{error::Error, time::Duration};
use tower_rate_limiter::{GcraQuota, IpKeyExtractor, PostgresGcra, RateLimitLayer};

fn configure(
    pool: sqlx::PgPool,
) -> Result<RateLimitLayer<IpKeyExtractor, PostgresGcra>, Box<dyn Error>> {
    let quota = GcraQuota::new(100, Duration::from_secs(60), 20)?;
    let policy = PostgresGcra::new(pool, quota).with_namespace("my-service");

    let limiter = RateLimitLayer::builder(IpKeyExtractor::new())
        .policy_name("public-api-v2")
        .with_policy(policy)
        .build()?;

    Ok(limiter)
}
```

</details>

- [PostgreSQL guide](https://nivek3.github.io/tower-rate-limiter/postgres-gcra.html)

### Timing and precision

All three adapters report the same information in a `Decision` — the limit, window, remaining
capacity, reset time, and earliest retry after rejection. Exact timings and admission decisions
can differ at precision boundaries.

`GcraQuota` rounds the interval between requests **up** to whole microseconds to avoid
increasing the configured rate. Redis uses floating-point arithmetic and may admit more or
fewer requests at these boundaries. See [Redis precision limits](https://nivek3.github.io/tower-rate-limiter/redis-gcra.html#precision)
before relying on microsecond-scale quotas.

## Upgrading to 0.2.0

When upgrading from `0.1.x`, update the components you use.

- **Fixed windows** — Replace `.with_store(store).limit(n).window(duration)` with
  `.with_policy(FixedWindow::new(store, n, duration)?)`.
- **Custom stores** — Implement `FixedWindowStore`.
- **Dynamic quotas** — Replace `LimitProvider` with `RateLimitPolicy`. The policy receives
  a scoped client key, so extract request-specific identity first.

> **Shared counters and custom encoders.** Version `0.2.0` prefixes each scoped key with
> the byte length of the policy name. When upgrading from `0.1.x`, review the
> [migration notes](https://nivek3.github.io/tower-rate-limiter/configuration.html#policy-identity-and-state-sharing)
> and coordinate the rollout across replicas to avoid splitting counters.

## Documentation

- [Quick start](https://nivek3.github.io/tower-rate-limiter/getting-started.html)
- [How it works](https://nivek3.github.io/tower-rate-limiter/concepts.html)
- [Configuration](https://nivek3.github.io/tower-rate-limiter/configuration.html)
- [Axum and Redis](https://nivek3.github.io/tower-rate-limiter/adapters.html)
- [GCRA backends](https://nivek3.github.io/tower-rate-limiter/gcra.html)
- [Production guide](https://nivek3.github.io/tower-rate-limiter/production.html)

## Benchmarks

Follow the [benchmark guide](https://github.com/nivek3/tower-rate-limiter/blob/main/benchmarks/README.md)
to run Docker Compose with an isolated Redis instance, a benchmark server, and an optional
in-network `wrk` load generator. The harness writes raw measurements, `summary.csv`, and
`report.txt` to `benchmarks/output/`.

## Contributing

Bug reports, feature requests, and contributions are welcome through
[GitHub Issues](https://github.com/nivek3/tower-rate-limiter/issues).

## License

Choose either [Apache 2.0](LICENSE-APACHE) or [MIT](LICENSE-MIT).

See [third-party notices](THIRD_PARTY_NOTICES.md) for the vendored Redis GCRA artifact
and its upstream notices.
