//! A seeded corpus of message streams whose values are correlated over time, as in real
//! subscriptions: clocks advance, prices and positions walk, series repeat their labels.
//!
//! Each family's pools (symbols, metric names, catalog, customers) are shared by all of its
//! streams; each stream draws its own walk, entities and order of events.

use std::collections::BTreeMap;

use prost::Message;

use crate::codec::{Kind, Schema};
use crate::rng::Rng;

pub const FAMILIES: [&str; 7] = ["track", "fleet", "quote", "metric", "log", "chat", "order"];

// ---------------------------------------------------------------------------------------------
// Messages
// ---------------------------------------------------------------------------------------------

#[derive(Clone, PartialEq, Message)]
pub struct Position {
    #[prost(string, tag = "1")]
    pub entity_id: String,
    #[prost(int64, tag = "2")]
    pub timestamp_ms: i64,
    #[prost(double, tag = "3")]
    pub latitude: f64,
    #[prost(double, tag = "4")]
    pub longitude: f64,
    #[prost(float, tag = "5")]
    pub altitude_m: f32,
    #[prost(float, tag = "6")]
    pub speed_mps: f32,
    #[prost(float, tag = "7")]
    pub heading_deg: f32,
}

#[derive(Clone, PartialEq, Message)]
pub struct Quote {
    #[prost(string, tag = "1")]
    pub symbol: String,
    #[prost(string, tag = "2")]
    pub exchange: String,
    #[prost(double, tag = "3")]
    pub bid: f64,
    #[prost(double, tag = "4")]
    pub ask: f64,
    #[prost(int32, tag = "5")]
    pub bid_size: i32,
    #[prost(int32, tag = "6")]
    pub ask_size: i32,
    #[prost(int64, tag = "7")]
    pub timestamp_ns: i64,
    #[prost(uint64, tag = "8")]
    pub sequence: u64,
}

#[derive(Clone, PartialEq, Message)]
pub struct MetricSample {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(btree_map = "string, string", tag = "2")]
    pub labels: BTreeMap<String, String>,
    #[prost(double, tag = "3")]
    pub value: f64,
    #[prost(int64, tag = "4")]
    pub timestamp_ms: i64,
    #[prost(int32, tag = "5")]
    pub kind: i32,
}

#[derive(Clone, PartialEq, Message)]
pub struct LogRecord {
    #[prost(int64, tag = "1")]
    pub timestamp_ns: i64,
    #[prost(int32, tag = "2")]
    pub severity: i32,
    #[prost(string, tag = "3")]
    pub body: String,
    #[prost(btree_map = "string, string", tag = "4")]
    pub attributes: BTreeMap<String, String>,
    #[prost(bytes = "vec", tag = "5")]
    pub trace_id: Vec<u8>,
    #[prost(bytes = "vec", tag = "6")]
    pub span_id: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ChatMessage {
    #[prost(string, tag = "1")]
    pub message_id: String,
    #[prost(string, tag = "2")]
    pub room_id: String,
    #[prost(string, tag = "3")]
    pub sender_id: String,
    #[prost(string, tag = "4")]
    pub sender_name: String,
    #[prost(string, tag = "5")]
    pub text: String,
    #[prost(int64, tag = "6")]
    pub sent_at_ms: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct LineItem {
    #[prost(string, tag = "1")]
    pub sku: String,
    #[prost(int32, tag = "2")]
    pub quantity: i32,
    #[prost(double, tag = "3")]
    pub unit_price: f64,
}

#[derive(Clone, PartialEq, Message)]
pub struct Address {
    #[prost(string, tag = "1")]
    pub street: String,
    #[prost(string, tag = "2")]
    pub city: String,
    #[prost(string, tag = "3")]
    pub postal_code: String,
    #[prost(string, tag = "4")]
    pub country: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct Order {
    #[prost(string, tag = "1")]
    pub order_id: String,
    #[prost(string, tag = "2")]
    pub customer_id: String,
    #[prost(message, repeated, tag = "3")]
    pub items: Vec<LineItem>,
    #[prost(message, optional, tag = "4")]
    pub shipping: Option<Address>,
    #[prost(int64, tag = "5")]
    pub created_at_ms: i64,
    #[prost(int64, tag = "6")]
    pub total_cents: i64,
}

// ---------------------------------------------------------------------------------------------
// Schemas, as a generator would emit them from the descriptors
// ---------------------------------------------------------------------------------------------

pub fn schema(family: &str) -> Schema {
    use Kind::*;
    let string_map = vec![(1, Bytes), (2, Bytes)];
    let types = match family {
        "track" | "fleet" => vec![vec![
            (1, Bytes),
            (2, Varint),
            (3, Double),
            (4, Double),
            (5, Float),
            (6, Float),
            (7, Float),
        ]],
        "quote" => vec![vec![
            (1, Bytes),
            (2, Bytes),
            (3, Double),
            (4, Double),
            (5, Varint),
            (6, Varint),
            (7, Varint),
            (8, Varint),
        ]],
        "metric" => vec![
            vec![
                (1, Bytes),
                (2, Message(1)),
                (3, Double),
                (4, Varint),
                (5, Varint),
            ],
            string_map,
        ],
        "log" => vec![
            vec![
                (1, Varint),
                (2, Varint),
                (3, Bytes),
                (4, Message(1)),
                (5, Bytes),
                (6, Bytes),
            ],
            string_map,
        ],
        "chat" => vec![vec![
            (1, Bytes),
            (2, Bytes),
            (3, Bytes),
            (4, Bytes),
            (5, Bytes),
            (6, Varint),
        ]],
        "order" => vec![
            vec![
                (1, Bytes),
                (2, Bytes),
                (3, Message(1)),
                (4, Message(2)),
                (5, Varint),
                (6, Varint),
            ],
            vec![(1, Bytes), (2, Varint), (3, Double)],
            vec![(1, Bytes), (2, Bytes), (3, Bytes), (4, Bytes)],
        ],
        _ => panic!("unknown family {family}"),
    };
    Schema { types }
}

// ---------------------------------------------------------------------------------------------
// Generators
// ---------------------------------------------------------------------------------------------

/// A stream's messages, serialized.
pub fn stream(family: &str, index: u64, messages: usize) -> Vec<Vec<u8>> {
    let family_seed = family.bytes().fold(0xcbf2_9ce4_8422_2325u64, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x100_0000_01b3)
    });
    let mut pools = Rng::new(family_seed);
    let mut rng = Rng::new(family_seed ^ (index + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15));
    // A plausible wall clock in 2026, offset per stream.
    let epoch_ms = 1_790_000_000_000i64 + rng.below(86_400_000) as i64;
    match family {
        "track" => track(&mut rng, epoch_ms, 1, messages),
        "fleet" => track(&mut rng, epoch_ms, 100, messages),
        "quote" => quotes(&mut pools, &mut rng, epoch_ms, messages),
        "metric" => metrics(&mut pools, &mut rng, epoch_ms, messages),
        "log" => logs(&mut pools, &mut rng, epoch_ms, messages),
        "chat" => chat(&mut pools, &mut rng, epoch_ms, messages),
        "order" => orders(&mut pools, &mut rng, epoch_ms, messages),
        _ => panic!("unknown family {family}"),
    }
}

struct Vehicle {
    id: String,
    lat: f64,
    lon: f64,
    alt: f64,
    speed: f64,
    heading: f64,
}

/// Vehicles reporting positions: one per stream (a track), or many interleaved (a fleet).
/// Positions are filtered estimates, so latitude and longitude are full-precision doubles;
/// headings are reported to a tenth of a degree.
fn track(rng: &mut Rng, epoch_ms: i64, vehicles: usize, messages: usize) -> Vec<Vec<u8>> {
    let base_lat = rng.range(30.0, 50.0);
    let base_lon = rng.range(-120.0, -75.0);
    let mut fleet: Vec<Vehicle> = (0..vehicles)
        .map(|_| Vehicle {
            id: format!("veh-{:06}", rng.below(1_000_000)),
            lat: base_lat + rng.range(-0.2, 0.2),
            lon: base_lon + rng.range(-0.2, 0.2),
            alt: rng.range(50.0, 400.0),
            speed: rng.range(0.0, 30.0),
            heading: rng.range(0.0, 360.0),
        })
        .collect();
    let mut now = epoch_ms;
    (0..messages)
        .map(|_| {
            // Each vehicle reports about once a second.
            now += (1000.0 / vehicles as f64 * rng.range(0.8, 1.2)).round() as i64;
            let v = &mut fleet[rng.index(vehicles)];
            v.heading = (v.heading + rng.normal() * 3.0).rem_euclid(360.0);
            v.speed = (v.speed + rng.normal() * 0.5).clamp(0.0, 40.0);
            let meters = v.speed;
            v.lat += meters * v.heading.to_radians().cos() / 111_320.0;
            v.lon += meters * v.heading.to_radians().sin() / (111_320.0 * v.lat.to_radians().cos());
            v.alt += rng.normal() * 0.3;
            Position {
                entity_id: v.id.clone(),
                timestamp_ms: now,
                latitude: v.lat,
                longitude: v.lon,
                altitude_m: v.alt as f32,
                speed_mps: v.speed as f32,
                heading_deg: ((v.heading * 10.0).round() / 10.0) as f32,
            }
            .encode_to_vec()
        })
        .collect()
}

/// Top-of-book quotes for many symbols, as a market data feed sends them: prices in cents, sizes
/// in round lots, nanosecond timestamps, a sequence number.
fn quotes(pools: &mut Rng, rng: &mut Rng, epoch_ms: i64, messages: usize) -> Vec<Vec<u8>> {
    let symbols: Vec<String> = (0..500)
        .map(|_| {
            let n = 1 + pools.index(4);
            (0..n)
                .map(|_| (b'A' + pools.below(26) as u8) as char)
                .collect()
        })
        .collect();
    let exchanges = [
        "XNAS", "XNYS", "ARCX", "BATS", "EDGX", "IEXG", "MEMX", "XCHI", "XBOS", "EDGA", "BATY",
        "XPHL",
    ];
    // Mid prices in cents, per symbol.
    let mut mids: Vec<i64> = (0..symbols.len())
        .map(|_| (rng.range(5.0, 500.0) * 100.0) as i64)
        .collect();
    let mut now_ns = epoch_ms * 1_000_000;
    let mut sequence = rng.below(1 << 40);
    (0..messages)
        .map(|_| {
            let s = rng.zipf(symbols.len());
            now_ns += rng.exponential(50_000.0) as i64 + 1;
            sequence += 1;
            mids[s] = (mids[s] + (rng.normal() * 2.0).round() as i64).max(10);
            let spread = 1 + rng.index(4) as i64;
            Quote {
                symbol: symbols[s].clone(),
                exchange: exchanges[rng.zipf(exchanges.len())].to_owned(),
                bid: (mids[s] - spread) as f64 / 100.0,
                ask: (mids[s] + spread) as f64 / 100.0,
                bid_size: 100 * (1 + rng.zipf(50) as i32),
                ask_size: 100 * (1 + rng.zipf(50) as i32),
                timestamp_ns: now_ns,
                sequence,
            }
            .encode_to_vec()
        })
        .collect()
}

#[derive(Clone, Copy)]
enum SeriesKind {
    Counter,
    /// A gauge of bytes: integer values.
    Bytes,
    /// A ratio reported to four decimals.
    Ratio,
    /// A latency in seconds: a full-precision double.
    Seconds,
}

/// OpenTelemetry-style metric samples: each stream scrapes a fixed set of series every 15
/// seconds and sends every series in the same order, so a scrape's samples share a timestamp.
fn metrics(pools: &mut Rng, rng: &mut Rng, epoch_ms: i64, messages: usize) -> Vec<Vec<u8>> {
    let names: Vec<(String, SeriesKind)> = [
        ("http_server_requests_total", SeriesKind::Counter),
        ("http_server_request_duration_seconds", SeriesKind::Seconds),
        ("process_resident_memory_bytes", SeriesKind::Bytes),
        ("process_cpu_utilization_ratio", SeriesKind::Ratio),
        ("rpc_client_calls_total", SeriesKind::Counter),
        ("rpc_client_duration_seconds", SeriesKind::Seconds),
        ("db_client_connections_usage", SeriesKind::Bytes),
        ("runtime_gc_pause_seconds", SeriesKind::Seconds),
        ("kafka_consumer_lag_records", SeriesKind::Bytes),
        ("cache_hit_ratio", SeriesKind::Ratio),
    ]
    .into_iter()
    .map(|(n, k)| (n.to_owned(), k))
    .collect();
    let services: Vec<String> = (0..20)
        .map(|i| {
            format!(
                "svc-{}",
                ["checkout", "cart", "search", "auth", "payments"][i % 5]
            ) + &format!("-{}", i / 5)
        })
        .collect();
    let routes = [
        "/api/v1/users/{id}",
        "/api/v1/orders",
        "/api/v1/orders/{id}",
        "/api/v1/search",
        "/healthz",
        "/api/v2/cart/{id}/items",
    ];
    let methods = ["GET", "POST", "PUT", "DELETE"];
    let codes = ["200", "201", "204", "400", "404", "500"];
    let _ = pools.next_u64();
    let service = &services[rng.index(services.len())];
    let instance = format!(
        "10.{}.{}.{}:9464",
        rng.below(256),
        rng.below(256),
        rng.below(256)
    );
    // 60 series per stream.
    struct Series {
        name: usize,
        labels: BTreeMap<String, String>,
        value: f64,
    }
    let mut series: Vec<Series> = (0..60)
        .map(|_| {
            let name = rng.index(names.len());
            let mut labels = BTreeMap::new();
            labels.insert("service.name".to_owned(), service.clone());
            labels.insert("service.instance.id".to_owned(), instance.clone());
            labels.insert(
                "http.route".to_owned(),
                routes[rng.index(routes.len())].to_owned(),
            );
            labels.insert(
                "http.request.method".to_owned(),
                methods[rng.zipf(methods.len())].to_owned(),
            );
            if rng.below(2) == 0 {
                labels.insert(
                    "http.response.status_code".to_owned(),
                    codes[rng.zipf(codes.len())].to_owned(),
                );
            }
            Series {
                name,
                labels,
                value: rng.range(0.0, 1000.0).round(),
            }
        })
        .collect();
    let mut out = Vec::with_capacity(messages);
    let mut now = epoch_ms;
    'scrapes: loop {
        now += 15_000 + rng.below(20) as i64;
        for s in &mut series {
            if out.len() == messages {
                break 'scrapes;
            }
            let (name, kind) = &names[s.name];
            let value = match kind {
                SeriesKind::Counter => {
                    s.value += (rng.exponential(40.0)).round();
                    s.value
                }
                SeriesKind::Bytes => {
                    // Pages of 4 KiB.
                    s.value = (s.value + (rng.normal() * 50.0).round()).max(0.0);
                    s.value * 4096.0
                }
                SeriesKind::Ratio => (rng.range(0.0, 1.0) * 10_000.0).round() / 10_000.0,
                SeriesKind::Seconds => rng.exponential(0.05),
            };
            out.push(
                MetricSample {
                    name: name.clone(),
                    labels: s.labels.clone(),
                    value,
                    timestamp_ms: now,
                    kind: match kind {
                        SeriesKind::Counter => 1,
                        _ => 2,
                    },
                }
                .encode_to_vec(),
            );
        }
    }
    out
}

/// Structured logs of one service: templated bodies with fresh parameters, a few attributes,
/// and random trace and span IDs.
fn logs(pools: &mut Rng, rng: &mut Rng, epoch_ms: i64, messages: usize) -> Vec<Vec<u8>> {
    let templates: [&str; 10] = [
        "GET /api/v1/users/{} completed in {} ms",
        "POST /api/v1/orders created order {} for customer {}",
        "cache miss for key session:{} (ttl {} s)",
        "user {} logged in from {}",
        "retrying request to payments after {} ms (attempt {})",
        "slow query on orders took {} ms: rows={}",
        "connection pool exhausted, waiting {} ms, queue={}",
        "published event OrderShipped id={} partition={}",
        "rate limit exceeded for api key {} ({} req/s)",
        "health check ok, uptime {} s, goroutines {}",
    ];
    let functions: Vec<String> = (0..40)
        .map(|i| {
            format!(
                "com.example.{}.Handler.handle{}",
                ["orders", "users", "auth", "cart"][i % 4],
                i
            )
        })
        .collect();
    let _ = pools.next_u64();
    let service = format!(
        "svc-{}",
        ["checkout", "cart", "search", "auth", "payments"][rng.index(5)]
    );
    let hosts: Vec<String> = (0..5)
        .map(|_| format!("ip-10-0-{}-{}.ec2.internal", rng.below(256), rng.below(256)))
        .collect();
    let mut now_ns = epoch_ms * 1_000_000;
    (0..messages)
        .map(|_| {
            now_ns += rng.exponential(2_000_000.0) as i64 + 1;
            let t = rng.zipf(templates.len());
            let mut parts = templates[t].split("{}");
            let mut body = parts.next().unwrap().to_owned();
            for part in parts {
                let param = match rng.below(3) {
                    0 => rng.below(10_000).to_string(),
                    1 => format!("{:x}", rng.next_u64() >> 16),
                    _ => format!(
                        "10.{}.{}.{}",
                        rng.below(256),
                        rng.below(256),
                        rng.below(256)
                    ),
                };
                body.push_str(&param);
                body.push_str(part);
            }
            let mut attributes = BTreeMap::new();
            attributes.insert("service.name".to_owned(), service.clone());
            attributes.insert("host.name".to_owned(), hosts[rng.zipf(hosts.len())].clone());
            attributes.insert(
                "code.function".to_owned(),
                functions[rng.zipf(functions.len())].clone(),
            );
            if t < 2 {
                attributes.insert(
                    "http.response.status_code".to_owned(),
                    ["200", "201", "404", "500"][rng.zipf(4)].to_owned(),
                );
            }
            LogRecord {
                timestamp_ns: now_ns,
                severity: [9, 9, 9, 13, 17][rng.zipf(5)],
                body,
                attributes,
                trace_id: rng.bytes(16),
                span_id: rng.bytes(8),
            }
            .encode_to_vec()
        })
        .collect()
}

/// One chat room's messages: random message IDs, a handful of members, free text.
fn chat(pools: &mut Rng, rng: &mut Rng, epoch_ms: i64, messages: usize) -> Vec<Vec<u8>> {
    let vocabulary: Vec<String> = (0..2000)
        .map(|_| {
            let n = 2 + pools.zipf(9);
            (0..n)
                .map(|_| (b'a' + pools.below(26) as u8) as char)
                .collect()
        })
        .collect();
    let first_names = [
        "alex", "sam", "jordan", "taylor", "casey", "riley", "morgan", "jamie", "avery", "quinn",
    ];
    let room = rng.uuid();
    let members: Vec<(String, String)> = (0..8)
        .map(|_| {
            (
                rng.uuid(),
                format!(
                    "{} {}",
                    first_names[rng.index(10)],
                    &vocabulary[rng.index(2000)]
                ),
            )
        })
        .collect();
    let mut now = epoch_ms;
    (0..messages)
        .map(|_| {
            now += rng.exponential(8_000.0) as i64 + 1;
            let (id, name) = &members[rng.zipf(members.len())];
            let words = 3 + rng.index(18);
            let text = (0..words)
                .map(|_| vocabulary[rng.zipf(vocabulary.len())].as_str())
                .collect::<Vec<_>>()
                .join(" ");
            ChatMessage {
                message_id: rng.uuid(),
                room_id: room.clone(),
                sender_id: id.clone(),
                sender_name: name.clone(),
                text,
                sent_at_ms: now,
            }
            .encode_to_vec()
        })
        .collect()
}

/// An order feed: random order IDs, repeat customers with their addresses, catalog items with
/// fixed prices.
fn orders(pools: &mut Rng, rng: &mut Rng, epoch_ms: i64, messages: usize) -> Vec<Vec<u8>> {
    let catalog: Vec<(String, i64)> = (0..500)
        .map(|_| {
            (
                format!(
                    "SKU-{:05}-{}",
                    pools.below(100_000),
                    ["S", "M", "L", "XL"][pools.index(4)]
                ),
                99 + pools.below(20_000) as i64,
            )
        })
        .collect();
    let cities = [
        ("Portland", "97201", "US"),
        ("Austin", "73301", "US"),
        ("Berlin", "10115", "DE"),
        ("Toronto", "M5H", "CA"),
        ("Lyon", "69001", "FR"),
    ];
    let streets = [
        "Main St",
        "Oak Ave",
        "Pine Rd",
        "Maple Dr",
        "Cedar Ln",
        "Elm St",
        "Hauptstraße",
        "Rue de la République",
    ];
    let customers: Vec<(String, Address)> = (0..2000)
        .map(|_| {
            let (city, postal, country) = cities[pools.index(cities.len())];
            (
                pools.uuid(),
                Address {
                    street: format!(
                        "{} {}",
                        1 + pools.below(9999),
                        streets[pools.index(streets.len())]
                    ),
                    city: city.to_owned(),
                    postal_code: postal.to_owned(),
                    country: country.to_owned(),
                },
            )
        })
        .collect();
    let mut now = epoch_ms;
    (0..messages)
        .map(|_| {
            now += rng.exponential(200.0) as i64 + 1;
            let (customer, address) = &customers[rng.zipf(customers.len())];
            let items: Vec<LineItem> = (0..1 + rng.zipf(4))
                .map(|_| {
                    let (sku, cents) = &catalog[rng.zipf(catalog.len())];
                    LineItem {
                        sku: sku.clone(),
                        quantity: 1 + rng.zipf(5) as i32,
                        unit_price: *cents as f64 / 100.0,
                    }
                })
                .collect();
            let total_cents = items
                .iter()
                .map(|i| (i.unit_price * 100.0).round() as i64 * i64::from(i.quantity))
                .sum();
            Order {
                order_id: rng.uuid(),
                customer_id: customer.clone(),
                items,
                shipping: Some(address.clone()),
                created_at_ms: now,
                total_cents,
            }
            .encode_to_vec()
        })
        .collect()
}
