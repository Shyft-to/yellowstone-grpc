use {
    crate::{
        config::ConfigPrometheus,
        plugin::{
            filter::{Filter, FilterStats},
            message::SlotStatus,
        },
        version::Version,
    },
    agave_geyser_plugin_interface::geyser_plugin_interface::SlotStatus as GeyserSlosStatus,
    http_body_util::{combinators::BoxBody, BodyExt, Empty as BodyEmpty, Full as BodyFull},
    hyper::{
        body::{Bytes, Incoming as BodyIncoming},
        service::service_fn,
        Request, Response, StatusCode,
    },
    hyper_util::{
        rt::tokio::{TokioExecutor, TokioIo},
        server::conn::auto::Builder as ServerBuilder,
    },
    log::{debug, error, info},
    prometheus::{
        Histogram, HistogramOpts, HistogramVec, IntCounter, IntCounterVec, IntGauge, IntGaugeVec,
        Opts, Registry, TextEncoder,
    },
    std::{
        convert::Infallible,
        sync::{
            atomic::{AtomicU64, Ordering},
            Once,
        },
    },
    tokio::net::TcpListener,
    tokio_util::{sync::CancellationToken, task::TaskTracker},
};

lazy_static::lazy_static! {
    pub static ref REGISTRY: Registry = Registry::new();

    static ref VERSION: IntCounterVec = IntCounterVec::new(
        Opts::new("yellowstone_grpc_geyser_version", "Plugin version info"),
        &["buildts", "git", "package", "proto", "rustc", "solana", "version"]
    ).unwrap();

    static ref SLOT_STATUS: IntGaugeVec = IntGaugeVec::new(
        Opts::new("yellowstone_grpc_geyser_slot_status", "Lastest received slot from Geyser"),
        &["status"]
    ).unwrap();

    static ref SLOT_STATUS_PLUGIN: IntGaugeVec = IntGaugeVec::new(
        Opts::new("yellowstone_grpc_geyser_slot_status_plugin", "Latest processed slot in the plugin to client queues"),
        &["status"]
    ).unwrap();

    static ref INVALID_FULL_BLOCKS: IntGaugeVec = IntGaugeVec::new(
        Opts::new("yellowstone_grpc_geyser_invalid_full_blocks_total", "Total number of fails on constructin full blocks"),
        &["reason"]
    ).unwrap();

    static ref MESSAGE_QUEUE_SIZE: IntGauge = IntGauge::new(
        "yellowstone_grpc_geyser_message_queue_size", "Size of geyser message queue"
    ).unwrap();

    static ref DESHRED_QUEUE_SIZE: IntGauge = IntGauge::new(
        "yellowstone_grpc_geyser_deshred_queue_size", "Size of deshred message queue"
    ).unwrap();

    static ref BLOCK_RECONSTRUCTION_QUEUE_SIZE: IntGauge = IntGauge::new(
        "yellowstone_grpc_geyser_block_reconstruction_queue_size", "Size of block reconstruction message queue"
    ).unwrap();

    static ref SUBSCRIPTIONS_TOTAL: IntGaugeVec = IntGaugeVec::new(
        Opts::new("yellowstone_grpc_geyser_subscriptions_total", "Total number of subscriptions to gRPC service"),
        &["endpoint", "subscription"]
    ).unwrap();

    static ref MISSED_STATUS_MESSAGE: IntCounterVec = IntCounterVec::new(
        Opts::new("yellowstone_grpc_geyser_missed_status_message_total", "Number of missed messages by commitment"),
        &["status"]
    ).unwrap();

    static ref GRPC_MESSAGE_SENT: IntCounterVec = IntCounterVec::new(
        Opts::new(
            "yellowstone_grpc_geyser_message_sent_count",
            "Number of message sent over grpc to downstream client",
        ),
        &["subscriber_id"]
    ).unwrap();

    static ref GRPC_SUBSCRIBER_SEND_BANDWIDTH_LOAD: IntGaugeVec = IntGaugeVec::new(
        Opts::new(
            "yellowstone_grpc_geyser_subscriber_send_bandwidth_load",
            "Current Send load we send to subscriber channel (in bytes per second)"
        ),
        &["subscriber_id"]
    ).unwrap();

    static ref GRPC_SUBSCRIBER_QUEUE_SIZE: HistogramVec = HistogramVec::new(
        HistogramOpts::new(
            "yellowstone_grpc_geyser_subscriber_queue_size",
            "Current size of subscriber channel queue"
        )
        .buckets(vec![1.0, 10.0, 100.0, 1000.0, 10000.0, 20000.0, 50000.0, 100_000.0, 175_000.0, 250_000.0, 500_000.0, 1_000_000.0]),
        &["subscriber_id", "kind"]
    ).unwrap();

    static ref GRPC_CLIENT_DISCONNECTS: IntCounterVec = IntCounterVec::new(
        Opts::new(
            "yellowstone_grpc_geyser_client_disconnects_total",
            "Total client disconnections by reason"
        ),
        &["subscriber_id", "reason"]
    ).unwrap();

    static ref GEYSER_ACCOUNT_UPDATE_RECEIVED: Histogram = Histogram::with_opts(
        HistogramOpts::new(
            "yellowstone_grpc_geyser_account_update_data_size_kib",
            "Histogram of all account update data (kib) received from Geyser plugin"
        )
        .buckets(vec![5.0, 10.0, 20.0, 30.0, 50.0, 100.0, 200.0, 300.0, 500.0, 1000.0, 2000.0, 3000.0, 5000.0, 10000.0])
    ).unwrap();

    static ref MESSAGE_LATENCY: HistogramVec = HistogramVec::new(
        HistogramOpts::new(
            "yellowstone_grpc_geyser_message_latency_seconds",
            "Time from the geyser callback (created_at) to the update being encoded for a live processed subscriber, by message kind"
        )
        .buckets(vec![
            0.000_05, 0.000_1, 0.000_25, 0.000_5, 0.001, 0.002_5, 0.005, 0.01, 0.025, 0.05, 0.1,
            0.25, 0.5, 1.0, 2.5, 5.0,
        ]),
        &["kind"]
    ).unwrap();

    // Resolved once: no label lookup per message. Never reset, or these handles detach.
    static ref MESSAGE_LATENCY_BY_KIND: Vec<(&'static str, Histogram)> = MESSAGE_LATENCY_KINDS
        .iter()
        .map(|kind| (*kind, MESSAGE_LATENCY.with_label_values(&[*kind])))
        .collect();

    static ref HANDOFF_LATENCY: HistogramVec = HistogramVec::new(
        HistogramOpts::new(
            "yellowstone_grpc_geyser_message_handoff_latency_seconds",
            "Time from the geyser callback (created_at) to tonic handing the frame that holds the update to h2, for a live processed subscriber, by message kind. Covers the whole plugin pipeline, encode and tonic's buffering; not h2's socket write"
        )
        .buckets(vec![
            0.000_005, 0.000_01, 0.000_015, 0.000_02, 0.000_025, 0.000_03, 0.000_04, 0.000_05,
            0.000_075, 0.000_1, 0.000_15, 0.000_25, 0.000_5, 0.001, 0.002_5, 0.005, 0.01,
            0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 5.0,
        ]),
        &["kind"]
    ).unwrap();

    // Resolved once, like MESSAGE_LATENCY_BY_KIND.
    static ref HANDOFF_LATENCY_BY_KIND: Vec<(&'static str, Histogram)> = MESSAGE_LATENCY_KINDS
        .iter()
        .map(|kind| (*kind, HANDOFF_LATENCY.with_label_values(&[*kind])))
        .collect();

    static ref ENCODE_DURATION: HistogramVec = HistogramVec::new(
        HistogramOpts::new(
            "yellowstone_grpc_geyser_encode_seconds",
            "Time tonic spends encoding one update for a live processed subscriber (FilteredUpdate::encode_raw, start to end), by message kind. message_latency_seconds stops where this starts"
        )
        .buckets(vec![
            0.000_001, 0.000_002_5, 0.000_005, 0.000_01, 0.000_025, 0.000_05, 0.000_1,
            0.000_25, 0.000_5, 0.001, 0.002_5, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0,
        ]),
        &["kind"]
    ).unwrap();

    // Resolved once, like MESSAGE_LATENCY_BY_KIND.
    static ref ENCODE_DURATION_BY_KIND: Vec<(&'static str, Histogram)> = MESSAGE_LATENCY_KINDS
        .iter()
        .map(|kind| (*kind, ENCODE_DURATION.with_label_values(&[*kind])))
        .collect();

    static ref CALLBACK_DURATION: HistogramVec = HistogramVec::new(
        HistogramOpts::new(
            "yellowstone_grpc_geyser_callback_seconds",
            "Time Agave's thread spends inside a geyser callback, entry to return (conversion and channel send included), by callback"
        )
        .buckets(vec![
            0.000_001, 0.000_002_5, 0.000_005, 0.000_01, 0.000_025, 0.000_05, 0.000_1,
            0.000_25, 0.000_5, 0.001, 0.002_5, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0,
        ]),
        &["callback"]
    ).unwrap();

    // Resolved once, like MESSAGE_LATENCY_BY_KIND.
    static ref CALLBACK_DURATION_BY_NAME: Vec<(&'static str, Histogram)> = CALLBACK_NAMES
        .iter()
        .map(|name| (*name, CALLBACK_DURATION.with_label_values(&[*name])))
        .collect();

    static ref PRE_ENCODED_CACHE_HIT: IntCounterVec = IntCounterVec::new(
        Opts::new("yellowstone_grpc_geyser_pre_encoded_cache_hit", "Pre-encoded cache hits by message type"),
        &["type"]
    ).unwrap();

    static ref PRE_ENCODED_CACHE_MISS: IntCounterVec = IntCounterVec::new(
        Opts::new("yellowstone_grpc_geyser_pre_encoded_cache_miss", "Pre-encoded cache misses by message type"),
        &["type"]
    ).unwrap();

    static ref GRPC_CONCURRENT_SUBSCRIBE_PER_SUBSCRIBER_ID: IntGaugeVec = IntGaugeVec::new(
        Opts::new(
            "yellowstone_grpc_geyser_concurrent_subscribe_per_subscriber_id",
            "Current concurrent subscriptions per subscriber ID"
        ),
        &["subscriber_id"]
    ).unwrap();

    static ref TOTAL_TRAFFIC_SENT: IntCounter = IntCounter::new(
        "yellowstone_grpc_geyser_total_traffic_sent_bytes",
        "Total traffic sent to subscriber by type (account_update, block_meta, etc)"
    ).unwrap();

    static ref GRPC_METHOD_CALL_COUNT: IntCounterVec = IntCounterVec::new(
        Opts::new("yellowstone_grpc_geyser_method_call_count", "Total number of calls to GetVersion gRPC method"),
        &["method"]
    ).unwrap();

    static ref GRPC_SUBSCRIPTION_LIMIT_EXCEEDED: IntCounterVec = IntCounterVec::new(
        Opts::new(
            "yellowstone_grpc_geyser_subscription_limit_exceeded_total",
            "Number of subscribe attempts that exceeded the per-subscriber limit"
        ),
        &["subscriber_id"]
    ).unwrap();

    static ref GRPC_SERVICE_OUTBOUND_BYTES: IntGaugeVec = IntGaugeVec::new(
        Opts::new("yellowstone_grpc_geyser_service_outbound_bytes", "Current emitted bytes by tonic service response bodies per active subscriber stream"),
        &["subscriber_id", "uri_path"]
    ).unwrap();

    static ref GEYSER_EVENT_DROPPED: IntCounterVec = IntCounterVec::new(
        Opts::new(
            "yellowstone_grpc_geyser_event_dropped_total",
            "Total number of events dropped in the plugin due to drop_list"
        ),
        &["event"]
    ).unwrap();

    static ref GEYSER_BLOCK_MISMATCH_TRANSACTION: IntCounter = IntCounter::new(
        "yellowstone_grpc_geyser_block_mismatch_transaction", "Number of block mismatch transactions encountered in the plugin"
    ).unwrap();

    static ref GEYSER_UNTRACK_SLOT_EVENT_DROPPED: IntCounter = IntCounter::new(
        "yellowstone_grpc_geyser_untrack_slot_event_dropped_total", "Number of geyser event drop due to untrack slot"
    ).unwrap();


    static ref IP_CONNCUR_RATE_LIMIT_EXCEEDED: IntCounterVec = IntCounterVec::new(
        Opts::new(
            "yellowstone_grpc_geyser_ip_concurrent_rate_limit_exceeded_total",
            "Number of incoming connections that exceeded the per-IP connection limit at the transport layer"
        ),
        &["remote_peer_ip"]
    ).unwrap();

    static ref UNAUTHORIZED_COUNT: IntCounter = IntCounter::new(
        "yellowstone_grpc_geyser_unauthorized_count_total",
        "Number of unauthorized requests to the gRPC service"
    ).unwrap();

    static ref AUTHORIZED_COUNT: IntCounter = IntCounter::new(
        "yellowstone_grpc_geyser_authorized_count_total",
        "Number of authorized requests to the gRPC service"
    ).unwrap();

    static ref METHOD_RATELIMITED_COUNT: IntCounterVec = IntCounterVec::new(
        Opts::new(
            "yellowstone_grpc_geyser_method_ratelimited_count_total",
            "Number of requests that were rate limited by the method ratelimiter"
        ),
        &["subscriber_id", "method"]
    ).unwrap();

    static ref FILTER_STATS: HistogramVec = HistogramVec::new(
        HistogramOpts::new(
            "yellowstone_grpc_geyser_filter_stats",
            "Distribution of filter stats dimensions"
        ).buckets(vec![
            0.0,
            1.0,
            10.0,
            50.0,
            100.0,
            1000.0,
            2000.0,
            5000.0,
            10000.0,
            20000.0,
            50000.0,
            100000.0,
            175000.0,
            250000.0,
            375000.0,
            500000.0,
            800000.0,
            1_000_000.0,
            2_500_000.0,
        ]),
        &["subscriber_id", "type", "prop"]
    ).unwrap();
}

pub struct PrometheusService;

impl PrometheusService {
    pub async fn spawn(
        config: Option<ConfigPrometheus>,
        cancellation_token: CancellationToken,
        task_tracker: TaskTracker,
        version: &Version,
    ) -> std::io::Result<()> {
        static REGISTER: Once = Once::new();
        REGISTER.call_once(|| {
            macro_rules! register {
                ($collector:ident) => {
                    REGISTRY
                        .register(Box::new($collector.clone()))
                        .expect("collector can't be registered");
                };
            }
            register!(VERSION);
            register!(SLOT_STATUS);
            register!(SLOT_STATUS_PLUGIN);
            register!(INVALID_FULL_BLOCKS);
            register!(MESSAGE_QUEUE_SIZE);
            register!(BLOCK_RECONSTRUCTION_QUEUE_SIZE);
            register!(SUBSCRIPTIONS_TOTAL);
            register!(MISSED_STATUS_MESSAGE);
            register!(GRPC_MESSAGE_SENT);
            register!(GEYSER_ACCOUNT_UPDATE_RECEIVED);
            register!(GRPC_SUBSCRIBER_SEND_BANDWIDTH_LOAD);
            register!(GRPC_SUBSCRIBER_QUEUE_SIZE);
            register!(GRPC_CLIENT_DISCONNECTS);
            register!(MESSAGE_LATENCY);
            register!(CALLBACK_DURATION);
            register!(ENCODE_DURATION);
            register!(HANDOFF_LATENCY);
            register!(PRE_ENCODED_CACHE_HIT);
            register!(PRE_ENCODED_CACHE_MISS);
            register!(GRPC_CONCURRENT_SUBSCRIBE_PER_SUBSCRIBER_ID);
            register!(TOTAL_TRAFFIC_SENT);
            register!(GRPC_METHOD_CALL_COUNT);
            register!(GRPC_SUBSCRIPTION_LIMIT_EXCEEDED);
            register!(GRPC_SERVICE_OUTBOUND_BYTES);
            register!(GEYSER_EVENT_DROPPED);
            register!(GEYSER_BLOCK_MISMATCH_TRANSACTION);
            register!(GEYSER_UNTRACK_SLOT_EVENT_DROPPED);
            register!(IP_CONNCUR_RATE_LIMIT_EXCEEDED);
            register!(UNAUTHORIZED_COUNT);
            register!(AUTHORIZED_COUNT);
            register!(METHOD_RATELIMITED_COUNT);

            register!(FILTER_STATS);

            VERSION
                .with_label_values(&[
                    version.buildts,
                    version.git,
                    version.package,
                    version.proto,
                    version.rustc,
                    version.solana,
                    version.version,
                ])
                .inc();
        });

        if let Some(ConfigPrometheus { address, .. }) = config {
            let listener = TcpListener::bind(&address).await?;
            info!("start prometheus server: {address}");
            let task_tracker_clone = task_tracker.clone();
            task_tracker.spawn(async move {
                debug!("Prometheus server listening on {}", address);
                loop {
                    let stream = tokio::select! {
                        () = cancellation_token.cancelled() => {
                            info!("Prometheus server received cancellation");
                            break
                        },
                        maybe_conn = listener.accept() => {
                            match maybe_conn {
                                Ok((stream, _addr)) => stream,
                                Err(error) => {
                                    error!("failed to accept new connection: {error}");
                                    break;
                                }
                            }
                        }
                    };
                    task_tracker_clone.spawn(async move {
                        let peer_addr = stream.peer_addr().ok();
                        debug!(
                            "Prometheus server accepted new connection from {:?}",
                            peer_addr
                        );
                        if let Err(error) = ServerBuilder::new(TokioExecutor::new())
                            .serve_connection(
                                TokioIo::new(stream),
                                service_fn(move |req: Request<BodyIncoming>| async move {
                                    match req.uri().path() {
                                        "/metrics" => metrics_handler(),
                                        _ => not_found_handler(),
                                    }
                                }),
                            )
                            .await
                        {
                            error!("failed to handle request: {error}");
                        }
                        debug!("Prometheus server finished connection from {:?}", peer_addr);
                    });
                }
                info!("Prometheus server exiting");
            });
        }
        Ok(())
    }
}

fn metrics_handler() -> http::Result<Response<BoxBody<Bytes, Infallible>>> {
    let metrics = TextEncoder::new()
        .encode_to_string(&REGISTRY.gather())
        .unwrap_or_else(|error| {
            error!("could not encode custom metrics: {}", error);
            String::new()
        });
    Response::builder()
        .status(StatusCode::OK)
        .body(BodyFull::new(Bytes::from(metrics)).boxed())
}

fn not_found_handler() -> http::Result<Response<BoxBody<Bytes, Infallible>>> {
    Response::builder()
        .status(StatusCode::NOT_FOUND)
        .body(BodyEmpty::new().boxed())
}

pub fn observe_filter_complexity(subscriber_id: &str, observation: &FilterStats) {
    FILTER_STATS
        .with_label_values(&[subscriber_id, "accounts", "len"])
        .observe(observation.accounts.len() as f64);
    for score in &observation.accounts {
        FILTER_STATS
            .with_label_values(&[subscriber_id, "accounts", "accounts_len"])
            .observe(score.accounts_len as f64);
        FILTER_STATS
            .with_label_values(&[subscriber_id, "accounts", "owners_len"])
            .observe(score.owners_len as f64);
    }

    FILTER_STATS
        .with_label_values(&[subscriber_id, "transactions", "len"])
        .observe(observation.transactions.len() as f64);
    for score in &observation.transactions {
        FILTER_STATS
            .with_label_values(&[subscriber_id, "transactions", "accounts_include_len"])
            .observe(score.accounts_include_len as f64);
        FILTER_STATS
            .with_label_values(&[subscriber_id, "transactions", "accounts_exclude_len"])
            .observe(score.accounts_exclude_len as f64);
        FILTER_STATS
            .with_label_values(&[subscriber_id, "transactions", "accounts_required_len"])
            .observe(score.accounts_required_len as f64);
        FILTER_STATS
            .with_label_values(&[subscriber_id, "transactions", "token_accounts_enabled"])
            .observe(if score.token_accounts_enabled {
                1.0
            } else {
                0.0
            });
    }

    FILTER_STATS
        .with_label_values(&[subscriber_id, "transaction_status", "len"])
        .observe(observation.transaction_status.len() as f64);
    for score in &observation.transaction_status {
        FILTER_STATS
            .with_label_values(&[subscriber_id, "transaction_status", "accounts_include_len"])
            .observe(score.accounts_include_len as f64);
        FILTER_STATS
            .with_label_values(&[subscriber_id, "transaction_status", "accounts_exclude_len"])
            .observe(score.accounts_exclude_len as f64);
        FILTER_STATS
            .with_label_values(&[subscriber_id, "transaction_status", "accounts_required_len"])
            .observe(score.accounts_required_len as f64);
        FILTER_STATS
            .with_label_values(&[
                subscriber_id,
                "transaction_status",
                "token_accounts_enabled",
            ])
            .observe(if score.token_accounts_enabled {
                1.0
            } else {
                0.0
            });
    }

    FILTER_STATS
        .with_label_values(&[subscriber_id, "blocks", "len"])
        .observe(observation.blocks.len() as f64);
    for score in &observation.blocks {
        FILTER_STATS
            .with_label_values(&[subscriber_id, "blocks", "include_len"])
            .observe(score.include_len as f64);
        FILTER_STATS
            .with_label_values(&[subscriber_id, "blocks", "exclude_len"])
            .observe(score.exclude_len as f64);
    }
}

pub fn incr_ip_conncur_rate_limit_exceeded(remote_peer_ip: Option<String>) {
    IP_CONNCUR_RATE_LIMIT_EXCEEDED
        .with_label_values(&[remote_peer_ip.as_deref().unwrap_or("unknown")])
        .inc();
}

pub fn incr_unauthorized_count() {
    UNAUTHORIZED_COUNT.inc();
}

pub fn incr_authorized_count() {
    AUTHORIZED_COUNT.inc();
}

pub fn incr_method_ratelimited_count<S1: AsRef<str>, S2: AsRef<str>>(
    subscriber_id: S1,
    method: S2,
) {
    METHOD_RATELIMITED_COUNT
        .with_label_values(&[subscriber_id.as_ref(), method.as_ref()])
        .inc();
}

pub fn incr_geyser_event_dropped<S: AsRef<str>>(event: S) {
    GEYSER_EVENT_DROPPED
        .with_label_values(&[event.as_ref()])
        .inc();
}

pub fn incr_geyser_block_mismatch_transaction() {
    GEYSER_BLOCK_MISMATCH_TRANSACTION.inc();
}

pub fn incr_geyser_untrack_slot_event_dropped() {
    GEYSER_UNTRACK_SLOT_EVENT_DROPPED.inc();
}

pub fn incr_grpc_message_sent_counter<S: AsRef<str>>(remote_id: S) {
    GRPC_MESSAGE_SENT
        .with_label_values(&[remote_id.as_ref()])
        .inc();
}

pub fn update_slot_status(status: &GeyserSlosStatus, slot: u64) {
    SLOT_STATUS
        .with_label_values(&[status.as_str()])
        .set(slot as i64);
}

pub fn update_slot_plugin_status(status: SlotStatus, slot: u64) {
    SLOT_STATUS_PLUGIN
        .with_label_values(&[status.as_str()])
        .set(slot as i64);
}

pub fn update_invalid_blocks(reason: impl AsRef<str>) {
    INVALID_FULL_BLOCKS
        .with_label_values(&[reason.as_ref()])
        .inc();
    INVALID_FULL_BLOCKS.with_label_values(&["all"]).inc();
}

pub fn message_queue_size_inc() {
    MESSAGE_QUEUE_SIZE.inc()
}

pub fn deshred_queue_size_inc(amount: i64) {
    DESHRED_QUEUE_SIZE.add(amount);
}

pub fn block_reconstruction_queue_size_inc() {
    BLOCK_RECONSTRUCTION_QUEUE_SIZE.inc()
}

pub fn message_queue_size_dec() {
    MESSAGE_QUEUE_SIZE.dec();
}

pub fn message_queue_size_dec_by(amount: i64) {
    MESSAGE_QUEUE_SIZE.sub(amount);
}

pub fn deshred_queue_size_dec() {
    DESHRED_QUEUE_SIZE.dec()
}

pub fn block_reconstruction_queue_size_dec_by(amount: i64) {
    BLOCK_RECONSTRUCTION_QUEUE_SIZE.sub(amount);
}

pub fn subscription_limit_exceeded_inc<S: AsRef<str>>(subscriber_id: S) {
    GRPC_SUBSCRIPTION_LIMIT_EXCEEDED
        .with_label_values(&[subscriber_id.as_ref()])
        .inc();
}

pub fn update_subscriptions(endpoint: &str, old: Option<&Filter>, new: Option<&Filter>) {
    for (multiplier, filter) in [(-1, old), (1, new)] {
        if let Some(filter) = filter {
            SUBSCRIPTIONS_TOTAL
                .with_label_values(&[endpoint, "grpc_total"])
                .add(multiplier);

            for (name, value) in filter.get_metrics() {
                SUBSCRIPTIONS_TOTAL
                    .with_label_values(&[endpoint, name])
                    .add((value as i64) * multiplier);
            }
        }
    }
}

pub fn missed_status_message_inc(status: SlotStatus) {
    MISSED_STATUS_MESSAGE
        .with_label_values(&[status.as_str()])
        .inc()
}

pub fn observe_geyser_account_update_received(data_bytesize: usize) {
    GEYSER_ACCOUNT_UPDATE_RECEIVED.observe(data_bytesize as f64 / 1024.0);
}

pub fn set_subscriber_send_bandwidth_load<S: AsRef<str>>(subscriber_id: S, load: i64) {
    GRPC_SUBSCRIBER_SEND_BANDWIDTH_LOAD
        .with_label_values(&[subscriber_id.as_ref()])
        .set(load);
}

pub fn observe_subscriber_queue_size<S: AsRef<str>>(
    subscriber_id: S,
    size: u64,
    kind: &'static str,
) {
    GRPC_SUBSCRIBER_QUEUE_SIZE
        .with_label_values(&[subscriber_id.as_ref(), kind])
        .observe(size as f64);
}

/// Reads the `yellowstone_grpc_geyser_client_disconnects_total` counter for one subscriber
/// and reason.
///
/// # Arguments
///
/// * `subscriber_id` - The `subscriber_id` label.
/// * `reason` - The `reason` label, for example `request_too_large`.
///
/// # Returns
///
/// The counter value, `0` if that label pair was never counted.
#[cfg(test)]
pub fn client_disconnect_count(subscriber_id: &str, reason: &str) -> u64 {
    GRPC_CLIENT_DISCONNECTS
        .with_label_values(&[subscriber_id, reason])
        .get()
}

pub fn incr_client_disconnect<S: AsRef<str>>(subscriber_id: S, reason: &str) {
    GRPC_CLIENT_DISCONNECTS
        .with_label_values(&[subscriber_id.as_ref(), reason])
        .inc();
}

/// Geyser callbacks timed by [`observe_callback`], named as in `GeyserPlugin`.
pub const CALLBACK_NAMES: [&str; 14] = [
    "update_account_from_snapshot",
    "update_account_for_bank",
    "notify_end_of_startup",
    "update_bank_status",
    "update_slot_status",
    "notify_transaction_for_bank",
    "notify_entry_update_parent",
    "notify_deshred_update_parent",
    "notify_entry_for_bank",
    "notify_block_metadata_for_bank",
    "notify_deshred_transaction",
    "notify_block_footer",
    "notify_contact_info",
    "notify_contact_info_removed",
];

/// Records how long one geyser callback ran, entry to return (monotonic clock).
pub fn observe_callback(callback: &str, elapsed: std::time::Duration) {
    if let Some((_, histogram)) = CALLBACK_DURATION_BY_NAME
        .iter()
        .find(|(name, _)| *name == callback)
    {
        histogram.observe(elapsed.as_secs_f64());
    }
}

/// Kinds accepted by [`observe_message_latency`].
pub const MESSAGE_LATENCY_KINDS: [&str; 9] = [
    "account",
    "slot",
    "transaction",
    "transaction_status",
    "block",
    "block_meta",
    "entry",
    "entry_update_parent",
    "block_footer",
];

/// Latency metrics time 1 message in this many. `1` times every message.
pub const DEFAULT_LATENCY_SAMPLE_RATE: u64 = 64;

static LATENCY_SAMPLE_RATE: AtomicU64 = AtomicU64::new(DEFAULT_LATENCY_SAMPLE_RATE);

/// Sets the 1-in-N rate used by the latency metrics. `0` counts as `1`.
pub fn set_latency_sample_rate(rate: u64) {
    LATENCY_SAMPLE_RATE.store(rate.max(1), Ordering::Relaxed);
}

/// Whether the message stamped `created_at` is in the 1-in-`rate` latency sample.
///
/// The decision depends on `created_at` alone, so every stage (callback, encode) and every
/// client that uses the same rate picks the very same messages, with no flag carried and no
/// shared counter: their percentiles are directly comparable.
pub const fn latency_sampled(created_at: &prost_types::Timestamp, rate: u64) -> bool {
    if rate <= 1 {
        return true;
    }
    let key = (created_at.seconds as u64)
        .wrapping_mul(1_000_000_000)
        .wrapping_add(created_at.nanos as u64);
    // Multiplicative hash: spreads clocks with coarse (e.g. microsecond) resolution too.
    (key.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32).is_multiple_of(rate)
}

/// [`latency_sampled`] at the configured rate.
pub fn latency_sampled_here(created_at: &prost_types::Timestamp) -> bool {
    latency_sampled(created_at, LATENCY_SAMPLE_RATE.load(Ordering::Relaxed))
}

/// Records `now - created_at` for one update of `kind`, if the message is sampled. Both are
/// wall-clock readings of this host, so no cross-machine skew; a backwards clock step yields a
/// negative age, which is skipped.
pub fn observe_message_latency(kind: &str, created_at: &prost_types::Timestamp) {
    if !latency_sampled_here(created_at) {
        return;
    }
    let Some(age) = message_age(created_at, std::time::SystemTime::now()) else {
        return;
    };
    if let Some((_, histogram)) = MESSAGE_LATENCY_BY_KIND.iter().find(|(k, _)| *k == kind) {
        histogram.observe(age);
    }
}

/// Records how long encoding one update of `kind` took. The caller decides sampling: it times
/// only updates for which [`observe_message_latency`] was called.
pub fn observe_encode(kind: &str, elapsed: std::time::Duration) {
    if let Some((_, histogram)) = ENCODE_DURATION_BY_KIND.iter().find(|(k, _)| *k == kind) {
        histogram.observe(elapsed.as_secs_f64());
    }
}

#[cfg(test)]
pub fn encode_count(kind: &str) -> u64 {
    ENCODE_DURATION
        .with_label_values(&[kind])
        .get_sample_count()
}

thread_local! {
    /// Sampled updates encoded on this thread whose frame has not reached h2 yet. See
    /// `crate::handoff`.
    static AWAITING_HANDOFF: std::cell::RefCell<Vec<(&'static str, prost_types::Timestamp)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Bounds [`AWAITING_HANDOFF`] if updates are encoded outside a timed body (tests, other paths).
const AWAITING_HANDOFF_MAX: usize = 4_096;

/// Queues a sampled update just encoded by tonic, to be timed when its frame is handed to h2.
pub fn await_handoff(kind: &'static str, created_at: prost_types::Timestamp) {
    AWAITING_HANDOFF.with_borrow_mut(|awaiting| {
        if awaiting.len() < AWAITING_HANDOFF_MAX {
            awaiting.push((kind, created_at));
        }
    });
}

/// Forgets updates queued outside a timed body, before polling one.
pub fn clear_awaiting_handoff() {
    AWAITING_HANDOFF.with_borrow_mut(Vec::clear);
}

/// Records `now - created_at` for every queued update: their frame was just handed to h2.
pub fn observe_handoff() {
    AWAITING_HANDOFF.with_borrow_mut(|awaiting| {
        if awaiting.is_empty() {
            return;
        }
        let now = std::time::SystemTime::now();
        for (kind, created_at) in awaiting.drain(..) {
            let Some(age) = message_age(&created_at, now) else {
                continue;
            };
            if let Some((_, histogram)) = HANDOFF_LATENCY_BY_KIND.iter().find(|(k, _)| *k == kind) {
                histogram.observe(age);
            }
        }
    });
}

#[cfg(test)]
pub fn handoff_count(kind: &str) -> u64 {
    HANDOFF_LATENCY
        .with_label_values(&[kind])
        .get_sample_count()
}

/// Seconds from `created_at` to `now`, or `None` if `created_at` is invalid or later than `now`.
fn message_age(created_at: &prost_types::Timestamp, now: std::time::SystemTime) -> Option<f64> {
    let created_at = std::time::SystemTime::try_from(*created_at).ok()?;
    Some(now.duration_since(created_at).ok()?.as_secs_f64())
}

#[cfg(test)]
pub fn message_latency_count(kind: &str) -> u64 {
    MESSAGE_LATENCY
        .with_label_values(&[kind])
        .get_sample_count()
}

pub fn pre_encoded_cache_hit(msg_type: &str) {
    PRE_ENCODED_CACHE_HIT.with_label_values(&[msg_type]).inc();
}

pub fn pre_encoded_cache_miss(msg_type: &str) {
    PRE_ENCODED_CACHE_MISS.with_label_values(&[msg_type]).inc();
}

pub fn incr_grpc_method_call_count<S: AsRef<str>>(method: S) {
    GRPC_METHOD_CALL_COUNT
        .with_label_values(&[method.as_ref()])
        .inc();
}

pub fn add_grpc_service_outbound_bytes<S: AsRef<str>, P: AsRef<str>>(
    subscriber_id: S,
    uri_path: P,
    bytes: u64,
) {
    GRPC_SERVICE_OUTBOUND_BYTES
        .with_label_values(&[subscriber_id.as_ref(), uri_path.as_ref()])
        .add(bytes as i64);
}

pub fn reset_grpc_service_outbound_bytes<S: AsRef<str>, P: AsRef<str>>(
    subscriber_id: S,
    uri_path: P,
) {
    GRPC_SERVICE_OUTBOUND_BYTES
        .with_label_values(&[subscriber_id.as_ref(), uri_path.as_ref()])
        .set(0);
}

pub fn add_total_traffic_sent(bytes: u64) {
    TOTAL_TRAFFIC_SENT.inc_by(bytes);
}

pub fn set_grpc_concurrent_subscribe_per_subscriber_id<S: AsRef<str>>(subscriber_id: S, size: u64) {
    GRPC_CONCURRENT_SUBSCRIBE_PER_SUBSCRIBER_ID
        .with_label_values(&[subscriber_id.as_ref()])
        .set(size as i64);
}

pub fn remove_grpc_concurrent_subscribe_per_subscriber_id<S: AsRef<str>>(subscriber_id: S) {
    // Prometheus keys children by label hash, so a colliding id or a reset can remove it first.
    GRPC_CONCURRENT_SUBSCRIBE_PER_SUBSCRIBER_ID
        .remove_label_values(&[subscriber_id.as_ref()])
        .ok();
}

/// Reset all metrics on plugin unload to prevent metric accumulation across plugin lifecycle
pub fn reset_metrics() {
    // Reset gauge metrics to 0
    MESSAGE_QUEUE_SIZE.set(0);
    DESHRED_QUEUE_SIZE.set(0);
    BLOCK_RECONSTRUCTION_QUEUE_SIZE.set(0);

    // Reset gauge vectors (clears all label combinations)
    SUBSCRIPTIONS_TOTAL.reset();
    SLOT_STATUS.reset();
    SLOT_STATUS_PLUGIN.reset();
    INVALID_FULL_BLOCKS.reset();
    GRPC_SUBSCRIBER_SEND_BANDWIDTH_LOAD.reset();
    GRPC_SUBSCRIBER_QUEUE_SIZE.reset();

    // Reset counter vectors (clears all label combinations)
    MISSED_STATUS_MESSAGE.reset();
    GRPC_MESSAGE_SENT.reset();
    GRPC_CLIENT_DISCONNECTS.reset();
    GRPC_CONCURRENT_SUBSCRIBE_PER_SUBSCRIBER_ID.reset();
    TOTAL_TRAFFIC_SENT.reset();
    GRPC_SERVICE_OUTBOUND_BYTES.reset();
    GRPC_SUBSCRIPTION_LIMIT_EXCEEDED.reset();
    GRPC_METHOD_CALL_COUNT.reset();

    // Pre-encoding
    PRE_ENCODED_CACHE_HIT.reset();
    PRE_ENCODED_CACHE_MISS.reset();

    GEYSER_EVENT_DROPPED.reset();
    GEYSER_BLOCK_MISMATCH_TRANSACTION.reset();
    GEYSER_UNTRACK_SLOT_EVENT_DROPPED.reset();

    IP_CONNCUR_RATE_LIMIT_EXCEEDED.reset();
    UNAUTHORIZED_COUNT.reset();
    AUTHORIZED_COUNT.reset();
    METHOD_RATELIMITED_COUNT.reset();
    FILTER_STATS.reset();
    // Note: VERSION and GEYSER_ACCOUNT_UPDATE_RECEIVED are intentionally not reset
    // - VERSION contains build info set once on startup
    // - GEYSER_ACCOUNT_UPDATE_RECEIVED is a Histogram which doesn't support reset()
}

#[cfg(test)]
mod message_latency_tests {
    use {
        super::message_age,
        prost_types::Timestamp,
        std::time::{Duration, SystemTime},
    };

    #[test]
    fn age_is_seconds_since_created_at_and_none_when_in_the_future() {
        let now = SystemTime::now();
        let past = Timestamp::from(now - Duration::from_millis(1500));
        let future = Timestamp::from(now + Duration::from_secs(1));
        let age = message_age(&past, now).expect("past timestamp has an age");
        assert!((age - 1.5).abs() < 1e-6, "age {age}");
        assert_eq!(message_age(&future, now), None);
    }

    #[test]
    fn sampling_is_one_in_n_and_the_same_for_the_same_timestamp() {
        use super::latency_sampled;
        let base = SystemTime::now();
        let stamps: Vec<Timestamp> = (0..100_000u64)
            .map(|i| Timestamp::from(base + Duration::from_micros(i * 37)))
            .collect();
        assert!(stamps.iter().all(|ts| latency_sampled(ts, 1)));
        let sampled = stamps.iter().filter(|ts| latency_sampled(ts, 64)).count();
        assert!(
            (1_200..=1_950).contains(&sampled),
            "~1/64 of 100k, got {sampled}"
        );
        for ts in &stamps[..1000] {
            assert_eq!(latency_sampled(ts, 64), latency_sampled(&ts.clone(), 64));
        }
    }
}
