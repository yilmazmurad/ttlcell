[English](README.md) | **Türkçe**

# ttlcell

[![CI](https://github.com/yilmazmurad/ttlcell/actions/workflows/ci.yml/badge.svg)](https://github.com/yilmazmurad/ttlcell/actions/workflows/ci.yml)
![MSRV](https://img.shields.io/badge/MSRV-1.85-blue)
![Lisans](https://img.shields.io/badge/lisans-MIT%20veya%20Apache--2.0-green)

**Süresi dolan tek bir değer** için — OAuth erişim token'ı, JWKS anahtar seti,
uzak yapılandırma / feature-flag anlık görüntüsü, servis keşfi sonucu —
**runtime'dan bağımsız bir async hücre**: **tek uçuşlu (single-flight) yenileme,
önden yenileme (refresh-ahead), hata durumunda bayat değer (stale-if-error) ve
hata geri çekilmesi (error backoff)**. Sıfır bağımlılık, async runtime yok,
`unsafe` yok.

```rust
use std::time::Duration;
use ttlcell::TtlCell;

let token: TtlCell<String, MyError> = TtlCell::builder(Duration::from_secs(3600))
    .refresh_ahead(Duration::from_secs(300))   // bitmeden 5 dk önce yenile
    .stale_if_error(Duration::from_secs(120))  // 2 dakikalık IdP kesintisine dayan
    .error_backoff(Duration::from_secs(10))    // bozuk servise yüklenme
    .build();

// 1000 eşzamanlı istek => token uç noktasına tam olarak bir çağrı.
let t = token.get_with_ttl(|| async {
    let resp = fetch_token().await?;           // kendi HTTP istemciniz
    Ok((resp.access_token, Duration::from_secs(resp.expires_in)))
}).await?;
```

## Rust ekosisteminde hangi boşluğu dolduruyor?

Neredeyse her backend'de birkaç "süresi dolan tek değer" problemi vardır ve
bunları eşzamanlılık altında doğru yapmak sanıldığından zordur: süre dolunca
sürü etkisi (thundering herd), token yenilenirken herkesin beklemesi, kimlik
sağlayıcıdaki kısa bir aksaklığın tam kesintiye dönüşmesi, retry fırtınaları ve
yenileme ortasında iptal edilen lider yüzünden herkesin asılı kalması.

Mevcut crate'ler bu işin yalnızca parçalarını çözüyor:

| Crate | Bu kullanım için eksik olan |
|-------|-----------------------------|
| `tokio::sync::OnceCell`, `async-once-cell` | bir kez başlatır – süre dolumu / yenileme yok |
| `async_singleflight`, `singleflight-async` | çağrıları tekilleştirir ama değeri TTL ile saklamaz |
| `cached`, `ttl_cache`, `timed-map` | TTL'li saklama var; önden yenileme, stale-if-error, paylaşılan hata yok |
| `moka` (future cache) | harika anahtarlı cache ama tek değer için ağır; stale-if-error / servis ederken önden yenileme / hata backoff'u yok |
| `refreshable` | abonelikle itilen değer, TTL ile çekilen değil |
| SDK'lara özel token yöneticileri | tek SDK'ya / tek runtime'a (genelde Tokio) bağlı |

`ttlcell` aradaki küçük, bağımlılıksız yapı taşıdır: tek değer, eksiksiz
"yenilerken bayat değer sun" politikası ve hiçbir zaman task başlatmadığı veya
uyumadığı için **her executor'da** (Tokio, async-std, smol,
`futures::executor`, gömülü sistemler, WASM) çalışır — zaman, takılıp
çıkarılabilir bir `Clock`'tan gelir.

## Özellikler

- **Tek uçuşlu yükleme** – loader aynı anda en fazla bir kez çalışır; tüm
  eşzamanlı çağıranlar sonucu paylaşır (hatalar `Arc<E>` olarak paylaşılır).
- **Önden yenileme** – `refresh_ahead` penceresinde yalnızca yenilemeyi
  tetikleyen çağıran bekler; diğerleri hâlâ geçerli olan değeri almaya devam eder.
- **Stale-if-error** – yükleme başarısız olurken süresi dolmuş değer
  `stale_if_error` boyunca sunulur.
- **Hata backoff'u** – başarısızlıktan sonra `error_backoff` boyunca yeni deneme
  yapılmaz; çağıranlar bayat değeri ya da paylaşılan son hatayı hemen alır.
- **Değere özel TTL** – `get_with_ttl` ile loader ömrü kendisi döndürür
  (ör. `expires_in`).
- **İptal ve panic güvenli** – lider future düşürülürse veya panic olursa
  bekleyen bir çağıran devralır; hücre asla kilitlenmez.
- **Tutarlı override** – yükleme sürerken yapılan `set` / `invalidate` kazanır;
  eski yükleme sonucu saklanmaz.
- **İçgözlem** – `peek`, `peek_stale`, `freshness`, `time_to_live`,
  `refresh_due`, `is_loading`, `last_error`.
- **Test edilebilir zaman** – deterministik testler için `ManualClock` (veya
  herhangi bir `Fn() -> Duration`); `Clock` `Duration` döndürdüğü için WASM dostu.
- `Send + Sync`, ucuz `Clone` (paylaşılan `Arc`), `#![forbid(unsafe_code)]`,
  sıfır çalışma zamanı bağımlılığı.

## Kurulum

```sh
cargo add --git https://github.com/yilmazmurad/ttlcell
```

(crates.io'da yayımlanmamıştır.)

## Kullanım

### Temel

```rust
use std::time::Duration;
use ttlcell::TtlCell;

let jwks: TtlCell<Jwks, reqwest::Error> = TtlCell::new(Duration::from_secs(600));
let keys = jwks.get_with(|| async { download_jwks().await }).await?;
```

### Hata vermeyen loader'lar

```rust
let cell = ttlcell::TtlCell::new(Duration::from_secs(60));
let n: u64 = cell.get_or_load(|| async { expensive_count().await }).await;
```

### Kendi runtime'ınızda arka plan yenilemesi

`ttlcell` task başlatmaz; bu yüzden önden yenilemede tetikleyen çağıran bekler.
*Hiçbir* isteğin beklememesi için yenilemeyi kendiniz sürün:

```rust
if cell.refresh_due() && !cell.is_loading() {
    let c = cell.clone();
    tokio::spawn(async move { let _ = c.refresh(load).await; });
}
```

### Elle kontrol

```rust
cell.set(value);                          // ör. login yanıtından gelen token
cell.set_with_ttl(value, Duration::from_secs(30));
cell.invalidate();                        // ör. 401 aldıktan sonra
let forced = cell.refresh(load).await;    // şimdi yeniden yükle (tekilleştirilmiş)
```

### Deterministik testler

```rust
use ttlcell::{ManualClock, TtlCell};

let clock = ManualClock::new();
let cell: TtlCell<u32, String> = TtlCell::builder(Duration::from_secs(10))
    .clock(clock.clone())
    .build();
clock.advance(Duration::from_secs(11)); // değer süresi doldu, uyumadan
```

## Kısaca davranış

| Durum (`Freshness`) | Yükleme yokken | Yükleme sürerken |
|---------------------|----------------|------------------|
| `Fresh` | değeri döndür | değeri döndür |
| `RefreshDue` | bu çağıran yeniler (hata olursa hâlâ geçerli değeri döndürür) | değeri hemen döndür |
| `Stale` / `Expired` / `Empty` | bu çağıran yükler (hata olursa `stale_if_error` içindeyse bayat değer, değilse `Err`) | bekle ve sonucu paylaş |
| herhangi biri, `error_backoff` sırasında | yükleme yok: bayat/geçerli değer ya da son hata | – |

Çalıştırılabilir örnek: `cargo run --example oauth_token`.

## Geliştirme / testler

```sh
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-features          # entegrasyon testleri + doc testleri
cargo +1.85 test                   # MSRV
cargo check --lib --target wasm32-unknown-unknown
```

Test paketi; tek ve çok iş parçacıklı single-flight'ı, paylaşılan hataları,
önden yenilemeyi, stale-if-error'u, backoff'u, değere özel TTL'i, liderin
iptali ve panic'ini, `set`/`invalidate` yarışlarını ve `Send`/`Sync`
sınırlarını kapsar. CI; fmt, clippy, testler, dokümantasyon, WASM derlemesi ve
MSRV (1.85) kontrolünü çalıştırır.

## Lisans

İsteğinize göre [MIT](LICENSE-MIT) veya [Apache-2.0](LICENSE-APACHE) ile
lisanslanmıştır.
