pub(crate) mod bitcoin_rpc;
mod routes;
pub mod stats;
mod utils;
use std::sync::atomic::{AtomicBool, Ordering};
use std::{
    collections::HashMap,
    error::Error as StdError,
    fmt,
    sync::{Arc, LazyLock, Mutex},
    time::{Duration, Instant},
};

use crate::{
    api::bitcoin_rpc::{BitcoindRpc, BitcoindRpcError, PrioTx},
    dashboard::{assets::static_handler, open_dashboard},
    router::Router,
    Configuration,
};
use axum::{
    routing::{get, post},
    Router as AxumRouter,
};
use bitcoin::{
    consensus::encode::{deserialize_hex, FromHexError},
    Transaction, Txid,
};
use routes::Api;
use stats::StatsSender;
use tracing::{error, info};

const MEMPOOL_SPACE_API_BASE_URL: &str = "https://mempool.space/api";
const PRIORITIZED_TRANSACTIONS_POLL_INTERVAL: Duration = Duration::from_secs(60);
const BAD_TRANSACTIONS_CLEAR_INTERVAL: Duration = Duration::from_secs(3 * 60 * 60);
pub(crate) static START_TX_PRIO: AtomicBool = AtomicBool::new(true);
pub(crate) static PRIORITIZED_TRANSACTIONS_POLL_LOCK: LazyLock<Arc<tokio::sync::Mutex<()>>> =
    LazyLock::new(|| Arc::new(tokio::sync::Mutex::new(())));

const NODE_PRIORITIZED_VIEW_MAX_AGE: Duration = Duration::from_secs(30);

/// The last reading of the node's prioritized transactions, and when it was taken. This is used to avoid repeated calls to `getprioritisetransaction` for every API request.
static NODE_PRIORITIZED_VIEW: Mutex<Option<(HashMap<Txid, PrioTx>, Instant)>> = Mutex::new(None);

pub(crate) fn set_node_prioritized_view(transactions: Option<&HashMap<Txid, PrioTx>>) {
    if let Ok(mut view) = NODE_PRIORITIZED_VIEW.lock() {
        *view = transactions.map(|transactions| (transactions.clone(), Instant::now()));
    }
}

pub(crate) fn node_prioritized_view() -> Option<HashMap<Txid, PrioTx>> {
    let view = NODE_PRIORITIZED_VIEW.lock().ok()?;
    let (transactions, taken_at) = view.as_ref()?;
    (taken_at.elapsed() <= NODE_PRIORITIZED_VIEW_MAX_AGE).then(|| transactions.clone())
}

#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct MempoolSpaceAcceleration {
    txid: bitcoin::Txid,
    fee_delta: i64,
}

// Holds shared state (like the router) that so that it can be accessed in all routes.
#[derive(Clone)]
pub struct AppState {
    router: Router,
    stats_sender: StatsSender,
    downstream_handoff: crate::DownstreamHandoffSender,
    api_tx_token: Option<String>,
    prioritizing_txs: Option<PrioritizingTxs>,
}

#[derive(Clone)]
struct PrioritizingTxs {
    rpc: Arc<BitcoindRpc>,
}

pub(crate) async fn reset_node_fee_deltas_at_startup() -> bool {
    let Some(config) = Configuration::bitcoind_rpc_config() else {
        return true;
    };
    let rpc = BitcoindRpc::new(config.url, config.user, config.pwd);

    match reset_node_fee_deltas(&rpc).await {
        Ok(reset_count) => {
            info!(reset_count, "reset bitcoind fee deltas at startup");
            true
        }
        Err(error) => {
            error!(
                %error,
                "failed to reset bitcoind fee deltas at startup; the declaration policy task finishes the reset after bitcoind has loaded its mempool"
            );
            false
        }
    }
}

async fn reset_node_fee_deltas(rpc: &BitcoindRpc) -> Result<usize, BitcoindRpcError> {
    let mempool_loaded = rpc.mempool_loaded().await.unwrap_or(false);
    let fee_deltas: Vec<(Txid, i64)> = rpc
        .get_prioritised_transactions()
        .await?
        .into_values()
        .filter(|transaction| transaction.fee_delta != 0)
        .map(|transaction| (transaction.txid, transaction.fee_delta))
        .collect();
    rpc.prioritise_transactions(&bitcoin_rpc::reset_adjustments(&fee_deltas))
        .await?;

    if mempool_loaded {
        crate::declaration_policy::startup_reset_saw_every_fee_delta();
    }
    Ok(fee_deltas.len())
}

pub(crate) async fn start(
    router: Router,
    stats_sender: StatsSender,
    downstream_handoff: crate::DownstreamHandoffSender,
) {
    let api_tx_token = Configuration::api_tx_token();
    let prioritizing_txs = Configuration::bitcoind_rpc_config().map(|config| PrioritizingTxs {
        rpc: Arc::new(BitcoindRpc::new(config.url, config.user, config.pwd)),
    });
    // The declaration policy works on every network, so it does not wait for START_TX_PRIO.
    let _declaration_policy_task = prioritizing_txs.as_ref().map(|config| {
        crate::shared::utils::AbortOnDrop::from(tokio::spawn(
            crate::declaration_policy::keep_node_on_policy(
                Arc::clone(&config.rpc),
                Arc::clone(&PRIORITIZED_TRANSACTIONS_POLL_LOCK),
            ),
        ))
    });
    let mut _tx_prio_tasks = None;
    if START_TX_PRIO.load(Ordering::Relaxed) {
        if let Some(config) = prioritizing_txs.as_ref() {
            let mut tasks = crate::shared::utils::AbortOnDrop::from(tokio::spawn(
                poll_mempool_space_accelerations(
                    Arc::clone(&config.rpc),
                    Arc::clone(&PRIORITIZED_TRANSACTIONS_POLL_LOCK),
                ),
            ));
            tokio::time::sleep(Duration::from_secs(30)).await;

            // This periodically aligns prioritized transactions in the cache with the node. If a
            // positively prioritized transaction is missing from the mempool, it fetches the
            // transaction from mempool.space and submits it to the node.
            tasks.add_task(tokio::spawn(poll_node_prioritized_transactions(
                Arc::clone(&config.rpc),
                Arc::clone(&PRIORITIZED_TRANSACTIONS_POLL_LOCK),
            )));

            tasks.add_task(tokio::spawn(clear_bad_transactions_periodically(
                Arc::clone(&PRIORITIZED_TRANSACTIONS_POLL_LOCK),
            )));

            _tx_prio_tasks = Some(tasks);
        }
    }

    let state = AppState {
        router,
        stats_sender,
        downstream_handoff,
        api_tx_token,
        prioritizing_txs,
    };
    let app = AxumRouter::new()
        .route("/api/health", get(Api::health_check))
        .route("/api/capabilities", get(Api::get_capabilities))
        .route(
            "/api/merge-mining/status",
            get(Api::get_merge_mining_status),
        )
        .route(
            "/api/coinbase/op-return",
            post(crate::merge_mining::set_pair_api),
        )
        .route(
            "/api/merge-mining/found-job",
            get(crate::merge_mining::poll_found_job_api),
        )
        .route(
            "/api/tx/prioritize/restore/{txid}",
            post(Api::restore_tx_priority),
        )
        .route(
            "/api/tx/prioritize/{txid}/{feedelta}",
            post(Api::prioritize_transaction),
        )
        .route(
            "/api/tx/prioritized",
            get(Api::get_prioritized_transactions),
        )
        .route("/api/pool/info", get(Api::get_pool_info))
        .route("/api/stats/miners", get(Api::get_downstream_stats))
        .route("/api/stats/aggregate", get(Api::get_aggregate_stats))
        .route("/api/stats/session-timing", get(Api::get_session_timing))
        .route("/api/stats/system", get(Api::system_stats))
        .route("/api/templates/recent", get(Api::get_recent_templates))
        .route("/api/declaration-policy", post(Api::set_declaration_policy))
        .route("/api/templates/{template_id}", get(Api::get_template_by_id))
        // Dashboard routes
        .route("/", get(static_handler))
        .route("/{*path}", get(static_handler))
        .with_state(state);

    let api_server_port = crate::config::Configuration::api_server_port();
    let api_bind_address =
        std::env::var("API_BIND_ADDRESS").unwrap_or_else(|_| "0.0.0.0".to_string());
    let api_server_addr = format!("{api_bind_address}:{api_server_port}");
    loop {
        let listener = match tokio::net::TcpListener::bind(&api_server_addr).await {
            Ok(listener) => listener,
            Err(error) => {
                error!(%error, %api_server_addr, "API server could not bind; mining remains active");
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                continue;
            }
        };
        info!(%api_server_addr, "API server listening");
        open_dashboard(&api_server_port);
        if let Err(error) = axum::serve(listener, app.clone()).await {
            error!(%error, "API server stopped; mining remains active");
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
}

async fn clear_bad_transactions_periodically(poll_lock: Arc<tokio::sync::Mutex<()>>) {
    loop {
        tokio::time::sleep(BAD_TRANSACTIONS_CLEAR_INTERVAL).await;
        let _poll_guard = poll_lock.lock().await;
        crate::prioritized_transactions::BAD_TRANSACTIONS.clear();
        info!("cleared bad transactions cache");
    }
}

async fn poll_node_prioritized_transactions(
    rpc: Arc<BitcoindRpc>,
    poll_lock: Arc<tokio::sync::Mutex<()>>,
) {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .expect("valid mempool.space HTTP client");
    let mut interval = tokio::time::interval(PRIORITIZED_TRANSACTIONS_POLL_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        interval.tick().await;
        let _poll_guard = poll_lock.lock().await;
        reconcile_node_prioritized_transactions(
            &rpc,
            &client,
            MEMPOOL_SPACE_API_BASE_URL,
            &crate::prioritized_transactions::PRIORITIZED_TRANSACTIONS,
            &crate::prioritized_transactions::MEMPOOL_DOT_SPACE_ACCELERATED,
        )
        .await;
    }
}

/// Copies the node fee delta into the store of its source, for example after a change with
/// `bitcoin-cli`. The node total is the part of that source only when no other part is in it: no
/// part of the other source, and no declaration policy hold.
fn copy_node_fee_delta(
    stores: [&crate::prioritized_transactions::TransactionStore<i64>; 2],
    transaction: &PrioTx,
) {
    let mut sources = stores
        .into_iter()
        .filter(|store| store.get(&transaction.txid).is_some());
    let (Some(source), None) = (sources.next(), sources.next()) else {
        return;
    };
    if !crate::declaration_policy::may_contain_hold(&transaction.txid, transaction.fee_delta) {
        source.update_existing(&transaction.txid, transaction.fee_delta);
    }
}

async fn reconcile_node_prioritized_transactions(
    rpc: &BitcoindRpc,
    client: &reqwest::Client,
    mempool_space_api_base_url: &str,
    manually_prioritized: &crate::prioritized_transactions::TransactionStore<i64>,
    mempool_space_accelerated: &crate::prioritized_transactions::TransactionStore<i64>,
) {
    let transactions = match rpc.get_prioritised_transactions().await {
        Ok(transactions) => transactions,
        Err(error) => {
            error!(%error, "failed to fetch prioritized transactions from bitcoind");
            return;
        }
    };

    // a node will remove any prioritizations on unconfirmed transactions. So, if a tx gets mined,
    // it will removed from prioritization and therefore from internal caches thank to these lines
    for store in [manually_prioritized, mempool_space_accelerated] {
        for txid in store.snapshot_txids() {
            if !transactions.contains_key(&txid) {
                store.remove(&txid);
            }
        }
    }

    for transaction in transactions.into_values() {
        if crate::prioritized_transactions::BAD_TRANSACTIONS
            .get(&transaction.txid)
            .is_some()
        {
            continue;
        }

        copy_node_fee_delta(
            [manually_prioritized, mempool_space_accelerated],
            &transaction,
        );

        if transaction.fee_delta <= 0 || transaction.in_mempool {
            continue;
        }

        match fetch_mempool_space_transaction_from(
            client,
            mempool_space_api_base_url,
            transaction.txid,
        )
        .await
        {
            Ok(fetched_transaction) => match rpc.submit_transaction(&fetched_transaction).await {
                Ok(_) => {
                    info!(
                        txid = %transaction.txid,
                        fee_delta = transaction.fee_delta,
                        "submitted missing prioritized transaction to bitcoind"
                    );
                }
                Err(error) => {
                    error!(
                        txid = %transaction.txid,
                        fee_delta = transaction.fee_delta,
                        %error,
                        "failed to submit missing prioritized transaction to bitcoind"
                    );

                    crate::prioritized_transactions::BAD_TRANSACTIONS
                        .record(transaction.txid, transaction.fee_delta);
                    if let Err(error) = rpc
                        .prioritise_transaction(&transaction.txid, -transaction.fee_delta)
                        .await
                    {
                        error!(
                            txid = %transaction.txid,
                            fee_delta = transaction.fee_delta,
                            %error,
                            "failed to restore rejected transaction fee delta to zero"
                        );
                    } else {
                        manually_prioritized.update_existing(&transaction.txid, 0);
                        mempool_space_accelerated.update_existing(&transaction.txid, 0);
                        set_node_prioritized_view(None);
                    }
                }
            },
            Err(error) => {
                error!(
                    txid = %transaction.txid,
                    fee_delta = transaction.fee_delta,
                    %error,
                    "failed to fetch missing prioritized transaction from mempool.space"
                );
            }
        }
    }
}

// NOTE what the inner loop does
// 1. Fetch accelerations and build the desired set
// 2. get the list of prio transactions with getptioritisedtransactions and make the list of
//    those txs whose prioritization need to be changed, with the fee_delta adjustment to apply.
// 3. call prioritise_transaction for all these transactions with the fee_delta adjustment to apply
// 4. for all the tx that are in the accelerations from mempool.space but not in the local cache,
//    fetch them from mempool.space api, validate, write in the list to_be_recorded
// 5. for all the tx that are in the local cache but not in the accelerations from mempool.space,
//    restore transaction true priority and evict them from local cache
// 6. for all txs in to_be_recorded, record it in the local cache
//
// NOTE this cancels manually submitted transactions. This is a feature that needs to be added
// again in the future. It may be sufficient to add a marker on local cache for these txs
async fn poll_mempool_space_accelerations(
    rpc: Arc<BitcoindRpc>,
    poll_lock: Arc<tokio::sync::Mutex<()>>,
) {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .expect("valid mempool.space HTTP client");
    let mut interval = tokio::time::interval(Duration::from_secs(30));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        interval.tick().await;
        let _poll_guard = poll_lock.lock().await;
        match fetch_mempool_space_accelerations(&client).await {
            Ok(accelerations) => {
                let cached_txids =
                    crate::prioritized_transactions::MEMPOOL_DOT_SPACE_ACCELERATED.snapshot();
                for (txid, fee_delta) in &accelerations {
                    let fee_delta_adjustment = *fee_delta - cached_txids.get(txid).unwrap_or(&0);
                    if fee_delta_adjustment != 0 {
                        if let Err(error) =
                            rpc.prioritise_transaction(txid, fee_delta_adjustment).await
                        {
                            error!(%txid, %error, "failed to prioritize mempool.space transaction");
                        } else {
                            crate::prioritized_transactions::MEMPOOL_DOT_SPACE_ACCELERATED
                                .record(*txid, *fee_delta);
                            // The fee delta changed, so the cache is no longer valid. Clear it so that the next API request will fetch a fresh view from the node.
                            set_node_prioritized_view(None);
                            crate::declaration_policy::wake();
                        }
                    }
                    if !cached_txids.contains_key(txid) {
                        match fetch_mempool_space_transaction(&client, *txid).await {
                            Ok(transaction) => {
                                if let Err(e) = rpc.submit_transaction(&transaction).await {
                                    error!(%txid, %e, "failed to restore mempool.space transaction priority after submit error");
                                }
                            }
                            Err(error) => {
                                error!(%txid, %error, "failed to fetch or parse mempool.space transaction");
                            }
                        }
                    }
                }
            }
            Err(error) => {
                error!(%error, "failed to fetch or parse mempool.space accelerations");
            }
        }
    }
}

// the other fields of this call are ignored. This is the shape of a typical api response
// curl -s https://mempool.space/api/v1/services/accelerator/accelerations | jq
//[
//  {
//    "txid": "83bfbcebd65f98e15fbfabe9294d6831a426ec47904cd6b9b69875eba124e75d",
//    "added": 1785519334,
//    "feeDelta": 6438,
//    "effectiveVsize": 652,
//    "effectiveFee": 652,
//    "pools": [
//      112,
//      102,
//      94,
//      143,
//      110,
//      105,
//      4,
//      44,
//      43,
//      2,
//      116,
//      6,
//      115,
//      111,
//      36
//    ]
//  }
//]
async fn fetch_mempool_space_accelerations(
    client: &reqwest::Client,
) -> reqwest::Result<HashMap<bitcoin::Txid, i64>> {
    let accelerations = client
        .get("https://mempool.space/api/v1/services/accelerator/accelerations")
        .send()
        .await?
        .error_for_status()?
        .json::<Vec<MempoolSpaceAcceleration>>()
        .await?;

    Ok(accelerations
        .into_iter()
        .map(|acceleration| (acceleration.txid, acceleration.fee_delta))
        .collect())
}

#[derive(Debug)]
enum FetchMempoolSpaceTransactionError {
    Request(reqwest::Error),
    Decode(FromHexError),
    TxidMismatch { requested: Txid, received: Txid },
}

impl fmt::Display for FetchMempoolSpaceTransactionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Request(error) => write!(formatter, "mempool.space request failed: {error}"),
            Self::Decode(error) => write!(
                formatter,
                "failed to decode mempool.space transaction hex: {error}"
            ),
            Self::TxidMismatch {
                requested,
                received,
            } => write!(
                formatter,
                "mempool.space returned transaction {received} for requested transaction {requested}"
            ),
        }
    }
}

impl StdError for FetchMempoolSpaceTransactionError {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            Self::Request(error) => Some(error),
            Self::Decode(error) => Some(error),
            Self::TxidMismatch { .. } => None,
        }
    }
}

impl From<reqwest::Error> for FetchMempoolSpaceTransactionError {
    fn from(error: reqwest::Error) -> Self {
        Self::Request(error)
    }
}

impl From<FromHexError> for FetchMempoolSpaceTransactionError {
    fn from(error: FromHexError) -> Self {
        Self::Decode(error)
    }
}

async fn fetch_mempool_space_transaction(
    client: &reqwest::Client,
    txid: Txid,
) -> Result<Transaction, FetchMempoolSpaceTransactionError> {
    fetch_mempool_space_transaction_from(client, MEMPOOL_SPACE_API_BASE_URL, txid).await
}

async fn fetch_mempool_space_transaction_from(
    client: &reqwest::Client,
    api_base_url: &str,
    txid: Txid,
) -> Result<Transaction, FetchMempoolSpaceTransactionError> {
    let transaction_hex = client
        .get(format!("{api_base_url}/tx/{txid}/hex"))
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?;
    let transaction: Transaction = deserialize_hex(transaction_hex.trim())?;
    let received_txid = transaction.compute_txid();

    if received_txid != txid {
        return Err(FetchMempoolSpaceTransactionError::TxidMismatch {
            requested: txid,
            received: received_txid,
        });
    }

    Ok(transaction)
}

#[cfg(test)]
mod tests {
    use super::{
        copy_node_fee_delta, fetch_mempool_space_transaction_from,
        reconcile_node_prioritized_transactions, reset_node_fee_deltas, BitcoindRpc,
        FetchMempoolSpaceTransactionError, PrioTx,
    };
    use axum::{
        extract::{Path, State},
        http::StatusCode,
        routing::{get, post},
        Json, Router,
    };
    use bitcoin::{
        consensus::encode::{deserialize_hex, serialize_hex},
        Transaction, Txid,
    };
    use serde_json::{json, Value};
    use std::{
        collections::HashMap,
        sync::{Arc, Mutex},
    };
    use tokio::sync::mpsc::{unbounded_channel, UnboundedSender};

    const RAW_TX: &str = concat!(
        "01000000",
        "01",
        "0000000000000000000000000000000000000000000000000000000000000000",
        "ffffffff",
        "00",
        "ffffffff",
        "01",
        "0000000000000000",
        "00",
        "00000000",
    );

    async fn raw_transaction(Path(_txid): Path<Txid>) -> &'static str {
        RAW_TX
    }

    async fn spawn_mempool_space_server() -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("test server should bind");
        let address = listener.local_addr().expect("test server local address");
        let app = Router::new().route("/api/tx/{txid}/hex", get(raw_transaction));
        let server = tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("test server should run");
        });

        (format!("http://{address}/api"), server)
    }

    #[tokio::test]
    async fn fetches_and_decodes_mempool_space_transaction_hex() {
        let expected: Transaction = deserialize_hex(RAW_TX).expect("valid test transaction");
        let expected_txid = expected.compute_txid();
        let (api_base_url, server) = spawn_mempool_space_server().await;

        let transaction = fetch_mempool_space_transaction_from(
            &reqwest::Client::new(),
            &api_base_url,
            expected_txid,
        )
        .await
        .expect("transaction should be fetched and decoded");

        assert_eq!(transaction, expected);
        server.abort();
    }

    #[tokio::test]
    async fn rejects_a_transaction_that_does_not_match_the_requested_txid() {
        let transaction: Transaction = deserialize_hex(RAW_TX).expect("valid test transaction");
        let received = transaction.compute_txid();
        let requested = "0000000000000000000000000000000000000000000000000000000000000001"
            .parse()
            .expect("valid test txid");
        let (api_base_url, server) = spawn_mempool_space_server().await;

        let error =
            fetch_mempool_space_transaction_from(&reqwest::Client::new(), &api_base_url, requested)
                .await
                .expect_err("mismatched transaction should be rejected");

        assert!(matches!(
            error,
            FetchMempoolSpaceTransactionError::TxidMismatch {
                requested: actual_requested,
                received: actual_received,
            } if actual_requested == requested && actual_received == received
        ));
        server.abort();
    }

    #[derive(Clone)]
    struct ResetFeeDeltasServerState {
        fee_deltas: Arc<Mutex<HashMap<Txid, i64>>>,
        requests: UnboundedSender<Value>,
        mempool_loaded: bool,
    }

    async fn reset_fee_deltas_bitcoind(
        State(state): State<ResetFeeDeltasServerState>,
        Json(body): Json<Value>,
    ) -> (StatusCode, Json<Value>) {
        state
            .requests
            .send(body.clone())
            .expect("test should receive bitcoind request");

        match body {
            Value::Array(calls) => {
                let answers = calls
                    .iter()
                    .map(|call| reset_fee_deltas_call(&state, call).1);
                (StatusCode::OK, Json(answers.collect()))
            }
            call => {
                let (status, answer) = reset_fee_deltas_call(&state, &call);
                (status, Json(answer))
            }
        }
    }

    fn reset_fee_deltas_call(
        state: &ResetFeeDeltasServerState,
        body: &Value,
    ) -> (StatusCode, Value) {
        match body.get("method").and_then(Value::as_str) {
            Some("getprioritisedtransactions") => {
                let transactions = state
                    .fee_deltas
                    .lock()
                    .expect("fee delta mutex should not be poisoned")
                    .iter()
                    .map(|(txid, fee_delta)| {
                        (
                            txid.to_string(),
                            json!({
                                "fee_delta": fee_delta,
                                "in_mempool": true
                            }),
                        )
                    })
                    .collect::<serde_json::Map<_, _>>();
                (
                    StatusCode::OK,
                    json!({
                        "result": transactions,
                        "error": null,
                        "id": "dmnd-client"
                    }),
                )
            }
            Some("prioritisetransaction") => {
                let txid = body["params"][0]
                    .as_str()
                    .expect("txid should be a string")
                    .parse::<Txid>()
                    .expect("txid should be valid");
                let adjustment = body["params"][2]
                    .as_i64()
                    .expect("fee delta adjustment should be an integer");
                let mut fee_deltas = state
                    .fee_deltas
                    .lock()
                    .expect("fee delta mutex should not be poisoned");
                let updated_fee_delta = fee_deltas
                    .get(&txid)
                    .copied()
                    .unwrap_or_default()
                    .checked_add(adjustment)
                    .expect("fee delta should not overflow");
                if updated_fee_delta == 0 {
                    fee_deltas.remove(&txid);
                } else {
                    fee_deltas.insert(txid, updated_fee_delta);
                }
                (
                    StatusCode::OK,
                    json!({
                        "result": true,
                        "error": null,
                        "id": "dmnd-client"
                    }),
                )
            }
            Some("getmempoolinfo") => (
                StatusCode::OK,
                json!({
                    "result": { "loaded": state.mempool_loaded },
                    "error": null,
                    "id": "dmnd-client"
                }),
            ),
            _ => (
                StatusCode::BAD_REQUEST,
                json!({
                    "result": null,
                    "error": {
                        "code": -32601,
                        "message": "unknown method"
                    },
                    "id": "dmnd-client"
                }),
            ),
        }
    }

    // The reset at start sees every fee delta only on a node that has loaded mempool.dat. On a node
    // that still loads it, the policy task must finish the reset later.
    #[tokio::test]
    async fn startup_reset_is_done_only_on_a_loaded_node() {
        for mempool_loaded in [false, true] {
            startup_reset_on_a_node(mempool_loaded).await;
        }
    }

    async fn startup_reset_on_a_node(mempool_loaded: bool) {
        let _held = crate::declaration_policy::clear_for_tests().await;
        let (requests, _received_requests) = unbounded_channel();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("test server should bind");
        let address = listener.local_addr().expect("test server local address");
        let app = Router::new()
            .route("/", post(reset_fee_deltas_bitcoind))
            .with_state(ResetFeeDeltasServerState {
                fee_deltas: Arc::new(Mutex::new(HashMap::new())),
                requests,
                mempool_loaded,
            });
        let server = tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("test server should run");
        });
        let rpc = BitcoindRpc::new(
            format!("http://{address}"),
            "user".to_string(),
            "password".to_string(),
        );

        reset_node_fee_deltas(&rpc)
            .await
            .expect("fee deltas should be reset");
        assert_eq!(
            crate::declaration_policy::leftovers_pending(),
            !mempool_loaded
        );

        server.abort();
    }

    #[tokio::test]
    async fn startup_reset_reverses_every_node_fee_delta_and_is_idempotent() {
        let _held = crate::declaration_policy::clear_for_tests().await;
        let positive_txid = "0000000000000000000000000000000000000000000000000000000000000001"
            .parse::<Txid>()
            .expect("valid txid");
        let negative_txid = "0000000000000000000000000000000000000000000000000000000000000002"
            .parse::<Txid>()
            .expect("valid txid");
        let minimum_txid = "0000000000000000000000000000000000000000000000000000000000000003"
            .parse::<Txid>()
            .expect("valid txid");
        let fee_deltas = Arc::new(Mutex::new(HashMap::from([
            (positive_txid, 75_000),
            (negative_txid, -25_000),
            (minimum_txid, i64::MIN),
        ])));
        let (requests, mut received_requests) = unbounded_channel();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("test server should bind");
        let address = listener.local_addr().expect("test server local address");
        let app = Router::new()
            .route("/", post(reset_fee_deltas_bitcoind))
            .with_state(ResetFeeDeltasServerState {
                fee_deltas: Arc::clone(&fee_deltas),
                requests,
                mempool_loaded: true,
            });
        let server = tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("test server should run");
        });
        let rpc = BitcoindRpc::new(
            format!("http://{address}"),
            "user".to_string(),
            "password".to_string(),
        );

        assert_eq!(
            reset_node_fee_deltas(&rpc)
                .await
                .expect("fee deltas should be reset"),
            3
        );
        assert!(fee_deltas
            .lock()
            .expect("fee delta mutex should not be poisoned")
            .is_empty());

        for method in ["getmempoolinfo", "getprioritisedtransactions"] {
            assert_eq!(
                received_requests.recv().await.expect("bitcoind request")["method"],
                method
            );
        }
        let batch = received_requests
            .recv()
            .await
            .expect("prioritisetransaction batch");
        let calls = batch.as_array().expect("the reset should be one batch");
        assert_eq!(calls.len(), 4);
        let mut adjustments: HashMap<Txid, Vec<i64>> = HashMap::new();
        for request in calls {
            assert_eq!(request["method"], "prioritisetransaction");
            assert_eq!(request["params"][1], 0);
            adjustments
                .entry(
                    request["params"][0]
                        .as_str()
                        .expect("txid should be a string")
                        .parse::<Txid>()
                        .expect("txid should be valid"),
                )
                .or_default()
                .push(
                    request["params"][2]
                        .as_i64()
                        .expect("fee delta adjustment should be an integer"),
                );
        }
        assert_eq!(
            adjustments,
            HashMap::from([
                (positive_txid, vec![-75_000]),
                (negative_txid, vec![25_000]),
                (minimum_txid, vec![i64::MAX, 1]),
            ])
        );

        assert_eq!(
            reset_node_fee_deltas(&rpc)
                .await
                .expect("a repeated reset should succeed"),
            0
        );
        for method in ["getmempoolinfo", "getprioritisedtransactions"] {
            assert_eq!(
                received_requests
                    .recv()
                    .await
                    .expect("second bitcoind request")["method"],
                method
            );
        }
        assert!(received_requests.try_recv().is_err());

        server.abort();
    }

    #[derive(Clone)]
    struct ReconciliationServerState {
        txid: Txid,
        in_mempool_txid: Txid,
        non_positive_txid: Txid,
        transaction_hex: String,
        reject_submission: bool,
        requests: UnboundedSender<Value>,
    }

    async fn reconciliation_bitcoind(
        State(state): State<ReconciliationServerState>,
        Json(body): Json<Value>,
    ) -> (StatusCode, Json<Value>) {
        state
            .requests
            .send(body.clone())
            .expect("test should receive bitcoind request");

        match body.get("method").and_then(Value::as_str) {
            Some("getprioritisedtransactions") => {
                let mut transactions = serde_json::Map::new();
                transactions.insert(
                    state.txid.to_string(),
                    json!({
                        "fee_delta": 75_000,
                        "in_mempool": false
                    }),
                );
                transactions.insert(
                    state.in_mempool_txid.to_string(),
                    json!({
                        "fee_delta": 50_000,
                        "in_mempool": true
                    }),
                );
                // A declaration policy hold that mempool.dat brought back after a crash.
                transactions.insert(
                    state.non_positive_txid.to_string(),
                    json!({
                        "fee_delta": -2_100_000_000_000_000_i64 + 4,
                        "in_mempool": false
                    }),
                );
                (
                    StatusCode::OK,
                    Json(json!({
                        "result": transactions,
                        "error": null,
                        "id": "dmnd-client"
                    })),
                )
            }
            Some("sendrawtransaction") => {
                assert_eq!(body["params"], json!([state.transaction_hex]));
                if state.reject_submission {
                    (
                        StatusCode::OK,
                        Json(json!({
                            "result": null,
                            "error": {
                                "code": -26,
                                "message": "bad transaction"
                            },
                            "id": "dmnd-client"
                        })),
                    )
                } else {
                    (
                        StatusCode::OK,
                        Json(json!({
                            "result": state.txid,
                            "error": null,
                            "id": "dmnd-client"
                        })),
                    )
                }
            }
            Some("prioritisetransaction") => {
                assert!(state.reject_submission);
                (
                    StatusCode::OK,
                    Json(json!({
                        "result": true,
                        "error": null,
                        "id": "dmnd-client"
                    })),
                )
            }
            _ => (
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "result": null,
                    "error": {
                        "code": -32601,
                        "message": "unknown method"
                    },
                    "id": "dmnd-client"
                })),
            ),
        }
    }

    async fn reconciliation_raw_transaction(
        State(state): State<ReconciliationServerState>,
        Path(txid): Path<Txid>,
    ) -> (StatusCode, String) {
        state
            .requests
            .send(json!({ "mempool_space_txid": txid }))
            .expect("test should receive mempool.space request");

        if txid == state.txid {
            (StatusCode::OK, state.transaction_hex)
        } else {
            (StatusCode::NOT_FOUND, String::new())
        }
    }

    // A large boost from bitcoin-cli can hide the hold in the node total of a held transaction,
    // so the store of its source keeps its own part.
    #[tokio::test]
    async fn reconciliation_does_not_copy_the_node_total_of_a_held_transaction() {
        let _held = crate::declaration_policy::clear_for_tests().await;
        let txid: Txid = "00000000000000000000000000000000000000000000000000000000000000b1"
            .parse()
            .expect("valid test txid");
        crate::declaration_policy::record_hold(txid);
        let manually_prioritized = crate::prioritized_transactions::TransactionStore::new();
        let mempool_space_accelerated = crate::prioritized_transactions::TransactionStore::new();
        manually_prioritized.record(txid, 7_000);
        let node = PrioTx {
            txid,
            fee_delta: -2_100_000_000_000_000 + 7_000 + 1_500_000_000_000_000,
            in_mempool: true,
            modified_fee: None,
        };

        copy_node_fee_delta([&manually_prioritized, &mempool_space_accelerated], &node);
        assert_eq!(manually_prioritized.get(&txid), Some(7_000));
    }

    #[tokio::test]
    async fn reconciliation_removes_stale_cache_entries_and_submits_a_positive_missing_transaction()
    {
        let transaction: Transaction = deserialize_hex(RAW_TX).expect("valid test transaction");
        let txid = transaction.compute_txid();
        let in_mempool_txid = "0000000000000000000000000000000000000000000000000000000000000001"
            .parse()
            .expect("valid test txid");
        let non_positive_txid = "0000000000000000000000000000000000000000000000000000000000000002"
            .parse()
            .expect("valid test txid");
        let stale_txid = "0000000000000000000000000000000000000000000000000000000000000003"
            .parse()
            .expect("valid test txid");
        let transaction_hex = serialize_hex(&transaction);
        let manually_prioritized = crate::prioritized_transactions::TransactionStore::new();
        let mempool_space_accelerated = crate::prioritized_transactions::TransactionStore::new();
        manually_prioritized.record(txid, 1);
        manually_prioritized.record(in_mempool_txid, 3);
        manually_prioritized.record(stale_txid, 5);
        mempool_space_accelerated.record(txid, 2);
        mempool_space_accelerated.record(non_positive_txid, 4);
        mempool_space_accelerated.record(stale_txid, 6);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("test server should bind");
        let address = listener.local_addr().expect("test server local address");
        let (requests, mut received_requests) = unbounded_channel();
        let state = ReconciliationServerState {
            txid,
            in_mempool_txid,
            non_positive_txid,
            transaction_hex,
            reject_submission: false,
            requests,
        };
        let app = Router::new()
            .route("/bitcoin", post(reconciliation_bitcoind))
            .route("/api/tx/{txid}/hex", get(reconciliation_raw_transaction))
            .with_state(state);
        let server = tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("test server should run");
        });
        let rpc = BitcoindRpc::new(
            format!("http://{address}/bitcoin"),
            "user".to_string(),
            "password".to_string(),
        );

        reconcile_node_prioritized_transactions(
            &rpc,
            &reqwest::Client::new(),
            &format!("http://{address}/api"),
            &manually_prioritized,
            &mempool_space_accelerated,
        )
        .await;

        // The node total is the part of one source only when no other part is in it: no part of
        // another source, and no hold.
        let manually_prioritized = manually_prioritized.snapshot();
        let mempool_space_accelerated = mempool_space_accelerated.snapshot();
        assert_eq!(manually_prioritized.get(&txid), Some(&1));
        assert_eq!(manually_prioritized.get(&in_mempool_txid), Some(&50_000));
        assert!(!manually_prioritized.contains_key(&non_positive_txid));
        assert!(!manually_prioritized.contains_key(&stale_txid));
        assert_eq!(mempool_space_accelerated.get(&txid), Some(&2));
        assert_eq!(mempool_space_accelerated.get(&non_positive_txid), Some(&4));
        assert!(!mempool_space_accelerated.contains_key(&in_mempool_txid));
        assert!(!mempool_space_accelerated.contains_key(&stale_txid));
        assert_eq!(
            received_requests
                .try_recv()
                .expect("getprioritisedtransactions request")["method"],
            "getprioritisedtransactions"
        );
        assert_eq!(
            received_requests
                .try_recv()
                .expect("mempool.space transaction request")["mempool_space_txid"],
            txid.to_string()
        );
        assert_eq!(
            received_requests
                .try_recv()
                .expect("sendrawtransaction request")["method"],
            "sendrawtransaction"
        );
        assert!(received_requests.try_recv().is_err());

        server.abort();
    }
}
