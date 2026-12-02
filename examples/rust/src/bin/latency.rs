//! Measures how old each update is when this client receives it, and serves the result to
//! Prometheus.
//!
//! For every update: `client receive time - created_at`, where `created_at` is stamped by the
//! plugin inside the Agave geyser callback. That covers the whole path: plugin pipeline, gRPC
//! encode, network, and this client's decode. Both timestamps are wall clocks of two hosts, so the
//! result includes their clock offset: run on the same host as the validator, or keep both hosts
//! synced (chrony/PTP) and keep the offset in mind. Negative ages are counted, not observed.
//!
//! Subscribes at processed: higher commitments add the consensus wait to `created_at`'s age.
//!
//! ```sh
//! cargo run --release --bin latency -- --endpoint http://127.0.0.1:10000 --metrics-listen 0.0.0.0:9101
//! curl -s localhost:9101/metrics | grep yellowstone_client
//! ```

use {
    clap::Parser,
    futures::stream::StreamExt,
    log::{error, info, warn},
    prometheus::{
        Encoder, HistogramOpts, HistogramVec, IntCounterVec, Opts, Registry, TextEncoder,
    },
    std::{
        collections::HashMap,
        io::{Read, Write},
        net::TcpListener,
        time::{Duration, SystemTime},
    },
    tonic::transport::channel::ClientTlsConfig,
    yellowstone_grpc_client::GeyserGrpcClient,
    yellowstone_grpc_geyser::metrics::latency_sampled,
    yellowstone_grpc_proto::prelude::{
        subscribe_update::UpdateOneof, CommitmentLevel, SubscribeRequest,
        SubscribeRequestFilterAccounts, SubscribeRequestFilterBlocksMeta,
        SubscribeRequestFilterSlots, SubscribeRequestFilterTransactions,
    },
};

#[derive(Debug, Parser)]
#[clap(about = "Plugin-callback-to-client latency per update, exported to Prometheus")]
struct Args {
    /// gRPC endpoint of the plugin.
    #[clap(long, default_value = "http://127.0.0.1:10000")]
    endpoint: String,

    #[clap(long)]
    x_token: Option<String>,

    /// Where to serve `/metrics` for Prometheus.
    #[clap(long, default_value = "0.0.0.0:9101")]
    metrics_listen: String,

    /// Include vote transactions (very high volume).
    #[clap(long)]
    vote: bool,

    /// Also subscribe to accounts owned by these programs (base58). Repeatable.
    #[clap(long)]
    account_owner: Vec<String>,

    /// Time 1 update in this many (`1` = all). Use the plugin's `prometheus.latency_sample_rate`
    /// to time the very same messages the plugin times.
    #[clap(long, default_value_t = yellowstone_grpc_geyser::metrics::DEFAULT_LATENCY_SAMPLE_RATE)]
    latency_sample_rate: u64,
}

const fn kind(update: &UpdateOneof) -> Option<&'static str> {
    Some(match update {
        UpdateOneof::Account(_) => "account",
        UpdateOneof::Slot(_) => "slot",
        UpdateOneof::Transaction(_) => "transaction",
        UpdateOneof::TransactionStatus(_) => "transaction_status",
        UpdateOneof::Block(_) => "block",
        UpdateOneof::BlockMeta(_) => "block_meta",
        UpdateOneof::Entry(_) => "entry",
        UpdateOneof::EntryUpdateParent(_) => "entry_update_parent",
        UpdateOneof::BlockFooter(_) => "block_footer",
        UpdateOneof::Ping(_) | UpdateOneof::Pong(_) => return None,
    })
}

/// Serves the registry's text exposition on every request, whatever the path.
fn serve_metrics(listen: String, registry: Registry) -> anyhow::Result<()> {
    let listener = TcpListener::bind(&listen)?;
    info!("serving metrics on http://{listen}/metrics");
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut request = [0u8; 1024];
            let _ = stream.read(&mut request);
            let mut body = Vec::new();
            if TextEncoder::new()
                .encode(&registry.gather(), &mut body)
                .is_err()
            {
                continue;
            }
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = stream.write_all(head.as_bytes());
            let _ = stream.write_all(&body);
        }
    });
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
    let args = Args::parse();

    let registry = Registry::new();
    let latency = HistogramVec::new(
        HistogramOpts::new(
            "yellowstone_client_message_latency_seconds",
            "Client receive time minus created_at (plugin geyser callback), per update kind",
        )
        .buckets(vec![
            0.000_1, 0.000_25, 0.000_5, 0.001, 0.002_5, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5,
            1.0, 2.5, 5.0, 10.0,
        ]),
        &["kind"],
    )?;
    let negative = IntCounterVec::new(
        Opts::new(
            "yellowstone_client_negative_latency_total",
            "Updates whose created_at is later than the client clock: clock offset between hosts",
        ),
        &["kind"],
    )?;
    registry.register(Box::new(latency.clone()))?;
    registry.register(Box::new(negative.clone()))?;
    serve_metrics(args.metrics_listen.clone(), registry)?;

    let request = SubscribeRequest {
        transactions: HashMap::from([(
            "latency".to_owned(),
            SubscribeRequestFilterTransactions {
                vote: (!args.vote).then_some(false),
                ..Default::default()
            },
        )]),
        slots: HashMap::from([("latency".to_owned(), SubscribeRequestFilterSlots::default())]),
        blocks_meta: HashMap::from([(
            "latency".to_owned(),
            SubscribeRequestFilterBlocksMeta::default(),
        )]),
        accounts: if args.account_owner.is_empty() {
            HashMap::new()
        } else {
            HashMap::from([(
                "latency".to_owned(),
                SubscribeRequestFilterAccounts {
                    owner: args.account_owner.clone(),
                    ..Default::default()
                },
            )])
        },
        commitment: Some(CommitmentLevel::Processed as i32),
        ..Default::default()
    };

    loop {
        let result: anyhow::Result<()> = async {
            let mut client = GeyserGrpcClient::build_from_shared(args.endpoint.clone())?
                .x_token(args.x_token.clone())?
                .tls_config(ClientTlsConfig::new().with_native_roots())?
                .http2_adaptive_window(true)
                .max_decoding_message_size(64 * 1024 * 1024)
                .connect()
                .await?;
            // Keep the sink: dropping it half-closes the request stream.
            let (_sink, mut stream) = client.subscribe_with_request(Some(request.clone())).await?;
            info!("subscribed to {}", args.endpoint);
            while let Some(update) = stream.next().await {
                let update = update?;
                let now = SystemTime::now();
                let (Some(oneof), Some(created_at)) =
                    (update.update_oneof.as_ref(), update.created_at)
                else {
                    continue;
                };
                let Some(kind) = kind(oneof) else { continue };
                if !latency_sampled(&created_at, args.latency_sample_rate) {
                    continue;
                }
                let Ok(created_at) = SystemTime::try_from(created_at) else {
                    continue;
                };
                match now.duration_since(created_at) {
                    Ok(age) => latency
                        .with_label_values(&[kind])
                        .observe(age.as_secs_f64()),
                    Err(_) => negative.with_label_values(&[kind]).inc(),
                }
            }
            anyhow::bail!("stream ended")
        }
        .await;
        if let Err(error) = result {
            error!("{error:#}");
        }
        warn!("reconnecting in 1s");
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}
