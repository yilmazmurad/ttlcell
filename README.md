**English** | [Türkçe](README.tr.md)

# ttlcell

[![CI](https://github.com/yilmazmurad/ttlcell/actions/workflows/ci.yml/badge.svg)](https://github.com/yilmazmurad/ttlcell/actions/workflows/ci.yml)
![MSRV](https://img.shields.io/badge/MSRV-1.85-blue)
![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-green)

A **runtime-agnostic async cell for one expiring value** — an OAuth access
token, a JWKS key set, a remote config / feature-flag snapshot, a
service-discovery result — with **single-flight refresh, refresh-ahead,
stale-if-error and error backoff**. Zero dependencies, no async runtime, no
`unsafe`.

```rust
use std::time::Duration;
use ttlcell::TtlCell;

let token: TtlCell<String, MyError> = TtlCell::builder(Duration::from_secs(3600))
    .refresh_ahead(Duration::from_secs(300))   // renew 5 minutes before expiry
    .stale_if_error(Duration::from_secs(120))  // survive a 2-minute IdP outage
    .error_backoff(Duration::from_secs(10))    // don't hammer a failing upstream
    .build();

// 1000 concurrent requests => exactly one call to the token endpoint.
let t = token.get_with_ttl(|| async {
    let resp = fetch_token().await?;           // your HTTP client
    Ok((resp.access_token, Duration::from_secs(resp.expires_in)))
}).await?;
```

## Which Rust ecosystem gap does it fill?

Almost every backend has a handful of "one value that expires" problems, and
getting them right under concurrency is surprisingly subtle: thundering herds
on expiry, everyone blocking while a token is renewed, an identity provider
blip turning into a full outage, retry storms, and leaders that get cancelled
mid-refresh leaving everybody hanging.

Existing crates cover only pieces of this:

| Crate | What's missing for this use case |
|-------|----------------------------------|
| `tokio::sync::OnceCell`, `async-once-cell` | initialise once – no expiry / refresh at all |
| `async_singleflight`, `singleflight-async` | deduplicate calls, but don't store a value with a TTL |
| `cached`, `ttl_cache`, `timed-map` | TTL storage, but no refresh-ahead, stale-if-error or shared errors |
| `moka` (future cache) | great keyed cache, but heavy for a single value and has no stale-if-error / refresh-ahead-while-serving / error backoff |
| `refreshable` | a value pushed by subscriptions, not pulled on TTL |
| per-SDK token managers | tied to one SDK / one runtime (usually Tokio) |

`ttlcell` is the small, dependency-free primitive in between: one value, the
full stale-while-refresh policy, and it works on **any executor** (Tokio,
async-std, smol, `futures::executor`, embedded, WASM) because it never spawns
tasks or sleeps — time comes from a pluggable `Clock`.

## Features

- **Single-flight loading** – the loader runs at most once at a time; all
  concurrent callers share the result (errors are shared as `Arc<E>`).
- **Refresh-ahead** – inside the `refresh_ahead` window only the caller that
  triggers the refresh waits; everyone else keeps getting the still-valid value.
- **Stale-if-error** – an expired value is served for `stale_if_error` while
  loads fail.
- **Error backoff** – after a failure, no new attempt for `error_backoff`; callers
  get the stale value or the shared last error immediately.
- **Per-value TTL** – `get_with_ttl` lets the loader return the lifetime
  (e.g. `expires_in`).
- **Cancellation & panic safe** – if the leading future is dropped or panics,
  a waiting caller takes over; the cell never wedges.
- **Consistent overrides** – `set` / `invalidate` during an in-flight load win;
  the stale load result is not stored.
- **Introspection** – `peek`, `peek_stale`, `freshness`, `time_to_live`,
  `refresh_due`, `is_loading`, `last_error`.
- **Testable time** – `ManualClock` (or any `Fn() -> Duration`) for
  deterministic tests; WASM-friendly since `Clock` returns `Duration`.
- `Send + Sync`, cheap `Clone` (shared `Arc`), `#![forbid(unsafe_code)]`,
  zero runtime dependencies.

## Install

```sh
cargo add --git https://github.com/yilmazmurad/ttlcell
```

(Not published on crates.io.)

## Usage

### Basic

```rust
use std::time::Duration;
use ttlcell::TtlCell;

let jwks: TtlCell<Jwks, reqwest::Error> = TtlCell::new(Duration::from_secs(600));
let keys = jwks.get_with(|| async { download_jwks().await }).await?;
```

### Infallible loaders

```rust
let cell = ttlcell::TtlCell::new(Duration::from_secs(60));
let n: u64 = cell.get_or_load(|| async { expensive_count().await }).await;
```

### Background refresh on your own runtime

`ttlcell` never spawns, so refresh-ahead normally makes the triggering caller
wait. To make *no* request wait, drive the refresh yourself:

```rust
if cell.refresh_due() && !cell.is_loading() {
    let c = cell.clone();
    tokio::spawn(async move { let _ = c.refresh(load).await; });
}
```

### Manual control

```rust
cell.set(value);                          // e.g. token from a login response
cell.set_with_ttl(value, Duration::from_secs(30));
cell.invalidate();                        // e.g. after a 401
let forced = cell.refresh(load).await;    // reload now (deduplicated)
```

### Deterministic tests

```rust
use ttlcell::{ManualClock, TtlCell};

let clock = ManualClock::new();
let cell: TtlCell<u32, String> = TtlCell::builder(Duration::from_secs(10))
    .clock(clock.clone())
    .build();
clock.advance(Duration::from_secs(11)); // value expired, no sleeping
```

## Semantics at a glance

| State (`Freshness`) | No load running | Load running |
|---------------------|-----------------|--------------|
| `Fresh` | return value | return value |
| `RefreshDue` | this caller refreshes (on error: returns the still-valid value) | return value immediately |
| `Stale` / `Expired` / `Empty` | this caller loads (on error: stale value if within `stale_if_error`, else `Err`) | wait and share the result |
| any, during `error_backoff` | no load: stale/valid value or the last error | – |

A runnable example: `cargo run --example oauth_token`.

## Development / tests

```sh
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-features          # integration tests + doc tests
cargo +1.85 test                   # MSRV
cargo check --lib --target wasm32-unknown-unknown
```

The test suite covers single-flight (single- and multi-threaded), shared
errors, refresh-ahead, stale-if-error, backoff, per-value TTL, leader
cancellation and panics, `set`/`invalidate` races, and `Send`/`Sync` bounds.
CI runs fmt, clippy, tests, docs, a WASM build and the MSRV (1.85) check.

## License

Licensed under either of [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE) at
your option.
