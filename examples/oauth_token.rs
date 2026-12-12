//! Caches an OAuth-style access token with refresh-ahead and stale-if-error.
//!
//! Run with: `cargo run --example oauth_token`

use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use futures::executor::block_on;
use ttlcell::{ManualClock, TtlCell};

#[derive(Debug)]
struct AuthError(&'static str);

impl std::fmt::Display for AuthError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

static ISSUED: AtomicU32 = AtomicU32::new(0);

/// Pretend token endpoint: returns a token and its `expires_in`.
async fn fetch_token(fail: bool) -> Result<(String, Duration), AuthError> {
    if fail {
        return Err(AuthError("token endpoint unavailable"));
    }
    let n = ISSUED.fetch_add(1, Ordering::SeqCst) + 1;
    Ok((format!("token-{n}"), Duration::from_secs(3600)))
}

fn main() {
    let clock = ManualClock::new();
    let tokens: TtlCell<String, AuthError> = TtlCell::builder(Duration::from_secs(3600))
        .refresh_ahead(Duration::from_secs(300)) // renew 5 min early
        .stale_if_error(Duration::from_secs(120)) // tolerate 2 min outage
        .error_backoff(Duration::from_secs(10))
        .clock(clock.clone())
        .build();

    block_on(async {
        let t = tokens.get_with_ttl(|| fetch_token(false)).await.unwrap();
        println!("first call   -> {t}");

        clock.advance(Duration::from_secs(1000));
        let t = tokens.get_with_ttl(|| fetch_token(false)).await.unwrap();
        println!(
            "cached       -> {t} (ttl left: {:?})",
            tokens.time_to_live()
        );

        clock.advance(Duration::from_secs(2400)); // inside refresh-ahead window
        let t = tokens.get_with_ttl(|| fetch_token(false)).await.unwrap();
        println!("refreshed    -> {t}");

        clock.advance(Duration::from_secs(3660)); // expired, endpoint down
        let t = tokens.get_with_ttl(|| fetch_token(true)).await.unwrap();
        let err = tokens.last_error().expect("load failed");
        println!("stale-if-err -> {t} (last error: {err})");
    });
}
