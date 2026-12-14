//! The task that keeps the node on the declaration policy.

use std::{
    collections::{HashMap, HashSet},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, LazyLock, Mutex,
    },
    time::{Duration, Instant},
};

use bitcoin::{Transaction, Txid};
use tokio::sync::Notify;
use tracing::{error, info};

use super::{declaration_policy, hold_back_fee_delta, Carries, DeclarationPolicy};
use crate::{
    api::bitcoin_rpc::{reset_adjustments, BitcoindRpc, BitcoindRpcError, PrioTx},
    prioritized_transactions::{
        TransactionStore, MEMPOOL_DOT_SPACE_ACCELERATED, PRIORITIZED_TRANSACTIONS,
    },
    Configuration,
};

/// This client's holds in the node. They are static, so they stay when the task starts again on a
/// pool reconnect.
struct Holds {
    /// The held transactions, with what each one carries. The client changes only these.
    record: TransactionStore<Carries>,
    /// Whether the reset at start saw every fee delta that an earlier run left in the node, or a
    /// later round finished that reset.
    leftovers_released: AtomicBool,
}

impl Holds {
    const fn new() -> Self {
        Self {
            record: TransactionStore::new(),
            leftovers_released: AtomicBool::new(false),
        }
    }
}

static HELD: Holds = Holds::new();
static WAKE: LazyLock<Notify> = LazyLock::new(Notify::new);
static NEW_TIP_AT: Mutex<Option<Instant>> = Mutex::new(None);

/// Wait after a round that changed the node. Bitcoin Core gives the same `getblocktemplate`
/// answer for 5 s.
const NEXT_ROUND_DELAY: Duration = Duration::from_secs(6);
/// Wait after a round with nothing to change.
const IDLE_DELAY: Duration = Duration::from_secs(30);
/// Quiet time after a new block, while the node builds the first template for it.
const NEW_TIP_PAUSE: Duration = Duration::from_secs(10);

/// Starts a round at once, for example after a policy change or a prioritisation.
pub(crate) fn wake() {
    WAKE.notify_one();
}

/// The node is on a new block. The next round waits a short time, so that it does not slow the
/// node while the node builds the first template for that block.
pub(crate) fn new_tip_seen() {
    if let Ok(mut at) = NEW_TIP_AT.lock() {
        *at = Some(Instant::now());
    }
}

/// The reset at start ran on a loaded node, so it saw every fee delta, and no fee delta of an
/// earlier run is left. A fee delta that comes later is not of an earlier run, so the policy must
/// not reset it.
pub(crate) fn startup_reset_saw_every_fee_delta() {
    HELD.leftovers_released.store(true, Ordering::Relaxed);
}

/// Whether this client holds the transaction back in the node.
pub(crate) fn is_held_back(txid: &Txid) -> bool {
    HELD.record.get(txid).is_some()
}

/// Lets the tests of other modules mark a transaction as held back.
#[cfg(test)]
pub(crate) fn record_hold(txid: Txid) {
    HELD.record.record(txid, Carries::Inscription);
}

/// Lets the tests of other modules see whether the reset at start still needs a later round.
#[cfg(test)]
pub(crate) fn leftovers_pending() -> bool {
    !HELD.leftovers_released.load(Ordering::Relaxed)
}

/// Lets the tests of other modules start with no hold and no reset at start. A test keeps the
/// guard to its end, so that no other test changes this state in the middle.
#[cfg(test)]
pub(crate) async fn clear_for_tests() -> tokio::sync::MutexGuard<'static, ()> {
    static LOCK: LazyLock<tokio::sync::Mutex<()>> = LazyLock::new(Default::default);
    let guard = LOCK.lock().await;
    HELD.record.clear();
    HELD.leftovers_released.store(false, Ordering::Relaxed);
    guard
}

/// Keeps the node on the policy. It runs beside the mining path and never delays a job.
pub(crate) async fn keep_node_on_policy(
    rpc: Arc<BitcoindRpc>,
    poll_lock: Arc<tokio::sync::Mutex<()>>,
) {
    let mut last_error = None;
    let mut changed = 0;
    loop {
        wait_after_new_tip().await;
        let policy = declaration_policy();
        changed = if round_needed(policy, &HELD, changed) {
            run_round(&rpc, &poll_lock, policy, &mut last_error).await
        } else {
            0
        };
        let pause = if changed > 0 {
            NEXT_ROUND_DELAY
        } else {
            IDLE_DELAY
        };
        tokio::select! {
            _ = tokio::time::sleep(pause) => {}
            _ = WAKE.notified() => {}
        }
    }
}

/// Whether the next round has work: a policy that changes the node, holds to check, the reset at
/// start to finish, or a change in the last round. The round after a change also takes out a
/// release that came after a block.
fn round_needed(policy: DeclarationPolicy, holds: &Holds, last_changed: usize) -> bool {
    let leftovers_pending = !holds.leftovers_released.load(Ordering::Relaxed);
    policy.changes_node() || !holds.record.is_empty() || leftovers_pending || last_changed > 0
}

/// Runs one round in a task of its own, which keeps the poll lock to the end. A stop of the policy
/// task, as on a pool reconnect or at shutdown, then cannot cut a round in the middle, and the
/// next user of the lock sees the node after the full round. An error shows in the log only when
/// it is not the error of the last round, as when bitcoind downloads blocks for a long time.
async fn run_round(
    rpc: &Arc<BitcoindRpc>,
    poll_lock: &Arc<tokio::sync::Mutex<()>>,
    policy: DeclarationPolicy,
    last_error: &mut Option<String>,
) -> usize {
    let poll_guard = Arc::clone(poll_lock).lock_owned().await;
    let rpc = Arc::clone(rpc);
    let round = tokio::spawn(async move {
        let _poll_guard = poll_guard;
        sync_round(&rpc, policy, &HELD, &prioritized_stores()).await
    });
    // A panic in the round shows in its own panic message.
    match round.await.unwrap_or(Ok(0)) {
        Ok(changed) => {
            *last_error = None;
            changed
        }
        Err(error) => {
            let error = error.to_string();
            if last_error.as_ref() != Some(&error) {
                error!(
                    %error,
                    policy = policy.as_str(),
                    "failed to apply the declaration policy in bitcoind; the task tries again and does not log the same error again"
                );
            }
            *last_error = Some(error);
            0
        }
    }
}

/// Takes this client's holds out of the node when the client stops. The next start resets every
/// fee delta in the node, so a failure here does not last.
pub(crate) async fn release_node_changes_at_shutdown() {
    // Wait for a round that is still in progress, so that the two do not release a hold twice.
    let _poll_guard = crate::api::PRIORITIZED_TRANSACTIONS_POLL_LOCK.lock().await;
    if HELD.record.is_empty() {
        return;
    }
    let Some(config) = Configuration::bitcoind_rpc_config() else {
        return;
    };
    let rpc = BitcoindRpc::new(config.url, config.user, config.pwd);
    let stores = prioritized_stores();
    match sync_round(&rpc, DeclarationPolicy::HighestFees, &HELD, &stores).await {
        // A round without an error leaves holds only when the node has not loaded its mempool.
        Ok(_) if !HELD.record.is_empty() => error!(
            "bitcoind has not loaded its mempool, so the declaration policy holds stay in it; the next start resets them"
        ),
        Ok(released) => info!(
            released,
            "released the declaration policy holds in bitcoind"
        ),
        Err(error) => error!(
            %error,
            "failed to release the declaration policy holds in bitcoind; the next start resets them"
        ),
    }
}

/// The stores of the other prioritisation sources. A policy never holds back their transactions.
fn prioritized_stores() -> [&'static TransactionStore<i64>; 2] {
    [&PRIORITIZED_TRANSACTIONS, &MEMPOOL_DOT_SPACE_ACCELERATED]
}

async fn wait_after_new_tip() {
    let since = NEW_TIP_AT
        .lock()
        .ok()
        .and_then(|at| *at)
        .map(|at| at.elapsed());
    if let Some(remaining) = since.and_then(|since| NEW_TIP_PAUSE.checked_sub(since)) {
        tokio::time::sleep(remaining).await;
    }
}

/// One pass: release the holds that the policy does not want, then hold back the transactions in
/// the node's next block that break the policy. Returns how many fee deltas it changed.
async fn sync_round(
    rpc: &BitcoindRpc,
    policy: DeclarationPolicy,
    holds: &Holds,
    stores: &[&TransactionStore<i64>],
) -> Result<usize, BitcoindRpcError> {
    // A node that starts loads `mempool.dat` in the background, and the fee deltas in it come back
    // during the load. Before the load ends, the node can show only a part of the holds.
    if !rpc.mempool_loaded().await? {
        return Ok(0);
    }
    let held = &holds.record;
    let mut node = rpc.get_prioritised_transactions().await?;
    let mut reset = 0;
    if !holds.leftovers_released.load(Ordering::Relaxed) {
        reset = finish_startup_reset(rpc, &mut node, held, stores).await?;
        holds.leftovers_released.store(true, Ordering::Relaxed);
    }
    reset += undo_late_releases(rpc, &mut node, held).await?;
    let prioritized = prioritized_txids(rpc, &node, held, stores).await?;
    let mut released = Vec::new();
    for (txid, carries) in held.snapshot() {
        // The record is the truth: other fee deltas, such as a large boost from bitcoin-cli, can
        // make the node total any value. The hold is gone when the node has only the parts of the
        // other sources, as after a mined block, a node restart, or a batch that failed after
        // bitcoind applied it.
        let parts = parts_of_sources(stores, &txid);
        let Some(in_node) = node.get(&txid).filter(|tx| tx.fee_delta != parts) else {
            held.remove(&txid);
            continue;
        };
        if !in_node.in_mempool || prioritized.contains(&txid) || !policy.holds_back(carries) {
            released.push(txid);
        }
    }
    release(rpc, held, &released).await?;

    let mut added = Vec::new();
    if policy.changes_node() {
        let template = rpc.get_block_template_transactions().await?;
        added = breaking_policy(template, policy).await;
        // A hold goes only where the node has no fee delta. A failed hold then leaves no fee
        // delta, so a later round sees that it is not in the node.
        added.retain(|(txid, _)| !prioritized.contains(txid) && !node.contains_key(txid));
    }
    hold(rpc, held, &added).await?;

    let changed = released.len() + added.len();
    if changed > 0 {
        info!(
            policy = policy.as_str(),
            held = added.len(),
            released = released.len(),
            "updated the declaration policy in bitcoind"
        );
    }
    Ok(reset + changed)
}

/// A crash leaves fee deltas in `mempool.dat`, and the reset at start can run before the node loads
/// that file. So the first round after the load finishes that reset: it sets each fee delta back
/// to the sum of the parts that the sources of this run applied. A reset at start on a loaded node
/// saw every fee delta, so this step is then done already. Returns how many fee deltas it changed.
async fn finish_startup_reset(
    rpc: &BitcoindRpc,
    node: &mut HashMap<Txid, PrioTx>,
    held: &TransactionStore<Carries>,
    stores: &[&TransactionStore<i64>],
) -> Result<usize, BitcoindRpcError> {
    let leftovers: Vec<(Txid, i64)> = node
        .iter()
        .filter(|(txid, _)| held.get(txid).is_none())
        .map(|(txid, tx)| {
            let parts = parts_of_sources(stores, txid);
            (*txid, tx.fee_delta.saturating_sub(parts))
        })
        .filter(|(_, leftover)| *leftover != 0)
        .collect();
    apply(rpc, &reset_adjustments(&leftovers)).await?;
    for (txid, leftover) in &leftovers {
        if let Some(tx) = node.get_mut(txid) {
            tx.fee_delta = tx.fee_delta.saturating_sub(*leftover);
        }
    }
    node.retain(|_, tx| tx.fee_delta != 0);
    info!(
        reset = leftovers.len(),
        "finished the reset at start of the bitcoind fee deltas"
    );
    Ok(leftovers.len())
}

/// A block can take a held transaction out of the mempool just before its release reaches the
/// node. The node then clears the hold first, and the release leaves +21,000,000 BTC on a confirmed
/// transaction. This takes these fee deltas out. Returns how many fee deltas it changed.
async fn undo_late_releases(
    rpc: &BitcoindRpc,
    node: &mut HashMap<Txid, PrioTx>,
    held: &TransactionStore<Carries>,
) -> Result<usize, BitcoindRpcError> {
    let late: Vec<(Txid, i64)> = node
        .values()
        .filter(|tx| !tx.in_mempool && tx.fee_delta == -hold_back_fee_delta())
        .filter(|tx| held.get(&tx.txid).is_none())
        .map(|tx| (tx.txid, hold_back_fee_delta()))
        .collect();
    apply(rpc, &late).await?;
    for (txid, _) in &late {
        node.remove(txid);
    }
    Ok(late.len())
}

/// The sum of the fee deltas that the other sources applied to a transaction in this run.
fn parts_of_sources(stores: &[&TransactionStore<i64>], txid: &Txid) -> i64 {
    let parts = stores.iter().filter_map(|store| store.get(txid));
    parts.fold(0, i64::saturating_add)
}

/// The transactions that break the policy, with what each one carries. The check reads every
/// witness, so it runs off the async runtime, as the check of a new template does.
async fn breaking_policy(
    transactions: Vec<Transaction>,
    policy: DeclarationPolicy,
) -> Vec<(Txid, Carries)> {
    let check = move || {
        transactions
            .iter()
            .map(|transaction| (transaction.compute_txid(), Carries::of(transaction)))
            .filter(|(_, carries)| policy.holds_back(*carries))
            .collect()
    };
    // A panic in the check shows in its own panic message.
    tokio::task::spawn_blocking(check).await.unwrap_or_default()
}

/// The transactions that a policy never holds back:
/// - the ones with a positive part in the stores of the other sources;
/// - the ones with a node fee delta above the part of this client, as from `bitcoin-cli`;
/// - the unconfirmed parents of these. The node puts a transaction in a block only with its
///   parents, so a hold on a parent also keeps the child out.
async fn prioritized_txids(
    rpc: &BitcoindRpc,
    node: &HashMap<Txid, PrioTx>,
    held: &TransactionStore<Carries>,
    stores: &[&TransactionStore<i64>],
) -> Result<HashSet<Txid>, BitcoindRpcError> {
    let own_fee_delta = |txid| match held.get(txid) {
        Some(_) => hold_back_fee_delta(),
        None => 0,
    };
    let boosted_in_node = node
        .iter()
        .filter(|(txid, tx)| tx.fee_delta > own_fee_delta(txid))
        .map(|(txid, _)| *txid);
    let mut prioritized: HashSet<Txid> = stores
        .iter()
        .flat_map(|store| store.snapshot())
        .filter(|(_, part)| *part > 0)
        .map(|(txid, _)| txid)
        .chain(boosted_in_node)
        .collect();
    let in_mempool: Vec<Txid> = prioritized
        .iter()
        .filter(|txid| node.get(*txid).is_some_and(|tx| tx.in_mempool))
        .copied()
        .collect();
    prioritized.extend(rpc.get_mempool_ancestors(&in_mempool).await?);
    Ok(prioritized)
}

/// Records the holds before it applies them, so that a stop in the middle cannot leave a hold in
/// the node that the client does not know about.
async fn hold(
    rpc: &BitcoindRpc,
    held: &TransactionStore<Carries>,
    transactions: &[(Txid, Carries)],
) -> Result<(), BitcoindRpcError> {
    for (txid, carries) in transactions {
        held.record(*txid, *carries);
    }
    let adjustments: Vec<(Txid, i64)> = transactions
        .iter()
        .map(|(txid, _)| (*txid, hold_back_fee_delta()))
        .collect();
    apply(rpc, &adjustments).await
}

/// Takes holds out of the node.
async fn release(
    rpc: &BitcoindRpc,
    held: &TransactionStore<Carries>,
    txids: &[Txid],
) -> Result<(), BitcoindRpcError> {
    let adjustments: Vec<(Txid, i64)> = txids
        .iter()
        .map(|txid| (*txid, -hold_back_fee_delta()))
        .collect();
    apply(rpc, &adjustments).await?;
    for txid in txids {
        held.remove(txid);
    }
    Ok(())
}

/// Applies fee deltas in the node. A batch can stop in the middle, so the cached view of the
/// node's fee deltas goes also after an error.
async fn apply(rpc: &BitcoindRpc, adjustments: &[(Txid, i64)]) -> Result<(), BitcoindRpcError> {
    if adjustments.is_empty() {
        return Ok(());
    }
    let result = rpc.prioritise_transactions(adjustments).await;
    crate::api::set_node_prioritized_view(None);
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::declaration_policy::{
        contains_hold,
        tests::{tx, with_inscription, with_op_return},
    };
    use axum::{extract::State, routing::post, Json, Router};
    use bitcoin::{consensus::encode::serialize_hex, OutPoint, Transaction};
    use serde_json::{json, Value};
    use std::collections::HashMap;

    type FeeDeltas = Arc<Mutex<HashMap<Txid, i64>>>;

    /// A signet bitcoind that keeps fee deltas and leaves a transaction with a hold in its fee
    /// delta out of its template.
    #[derive(Clone)]
    struct MockNode {
        fee_deltas: FeeDeltas,
        mempool: Arc<HashMap<Txid, Transaction>>,
        mempool_loaded: Arc<AtomicBool>,
    }

    impl MockNode {
        fn call(&self, request: &Value) -> Value {
            let mut fee_deltas = self.fee_deltas.lock().unwrap();
            let params = &request["params"];
            let result = match request["method"].as_str() {
                Some("getprioritisedtransactions") => json!(fee_deltas
                    .iter()
                    .map(|(txid, delta)| {
                        let in_mempool = self.mempool.contains_key(txid);
                        (
                            txid,
                            json!({ "fee_delta": delta, "in_mempool": in_mempool }),
                        )
                    })
                    .collect::<HashMap<_, _>>()),
                Some("prioritisetransaction") => {
                    let txid: Txid = params[0].as_str().unwrap().parse().unwrap();
                    *fee_deltas.entry(txid).or_default() += params[2].as_i64().unwrap();
                    fee_deltas.retain(|_, delta| *delta != 0);
                    json!(true)
                }
                Some("getblocktemplate") => {
                    let rules = params[0]["rules"].as_array().unwrap();
                    if !rules.contains(&json!("signet")) {
                        let error = json!({ "code": -8, "message": "the signet rule is missing" });
                        return json!({ "result": null, "error": error, "id": request["id"] });
                    }
                    json!({ "transactions": self.mempool.iter()
                        .filter(|(txid, _)| fee_deltas.get(*txid).is_none_or(|d| !contains_hold(*d)))
                        .map(|(_, tx)| json!({ "data": serialize_hex(tx) }))
                        .collect::<Vec<_>>() })
                }
                Some("getmempoolinfo") => {
                    json!({ "loaded": self.mempool_loaded.load(Ordering::Relaxed) })
                }
                Some("getmempoolancestors") => {
                    json!(self.ancestors(params[0].as_str().unwrap().parse().unwrap()))
                }
                method => panic!("unexpected bitcoind method {method:?}"),
            };
            json!({ "result": result, "error": null, "id": request["id"] })
        }
    }

    impl MockNode {
        /// The mempool transactions that `txid` spends, also through other mempool transactions.
        fn ancestors(&self, txid: Txid) -> HashSet<Txid> {
            let (mut ancestors, mut next) = (HashSet::new(), vec![txid]);
            while let Some(txid) = next.pop() {
                for input in self.mempool.get(&txid).map_or(&[][..], |tx| &tx.input) {
                    let parent = input.previous_output.txid;
                    if self.mempool.contains_key(&parent) && ancestors.insert(parent) {
                        next.push(parent);
                    }
                }
            }
            ancestors
        }
    }

    async fn bitcoind(State(node): State<MockNode>, Json(body): Json<Value>) -> Json<Value> {
        Json(match body {
            Value::Array(calls) => calls.iter().map(|call| node.call(call)).collect(),
            call => node.call(&call),
        })
    }

    async fn spawn_node(
        mempool: Vec<Transaction>,
        fee_deltas: &FeeDeltas,
    ) -> (BitcoindRpc, tokio::task::JoinHandle<()>, Arc<AtomicBool>) {
        let mempool_loaded = Arc::new(AtomicBool::new(true));
        let node = MockNode {
            fee_deltas: Arc::clone(fee_deltas),
            mempool: Arc::new(
                mempool
                    .into_iter()
                    .map(|tx| (tx.compute_txid(), tx))
                    .collect(),
            ),
            mempool_loaded: Arc::clone(&mempool_loaded),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rpc = BitcoindRpc::new(
            format!("http://{}", listener.local_addr().unwrap()),
            "user".to_string(),
            "password".to_string(),
        );
        let app = Router::new().route("/", post(bitcoind)).with_state(node);
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (rpc, server, mempool_loaded)
    }

    // With Highest fees and no holds, a round runs only after a change, to take out a release that
    // came after a block.
    #[test]
    fn a_round_runs_after_every_change() {
        let holds = Holds::new();
        holds.leftovers_released.store(true, Ordering::Relaxed);
        let highest_fees = DeclarationPolicy::HighestFees;
        assert!(round_needed(highest_fees, &holds, 1));
        assert!(!round_needed(highest_fees, &holds, 0));
        assert!(round_needed(DeclarationPolicy::NoData, &holds, 0));
    }

    // One node and one record for the whole sequence, so each step starts from the last.
    #[tokio::test]
    async fn rounds_follow_the_policy_and_never_keep_prioritised_transactions() {
        let mempool = vec![with_inscription(1), with_op_return(2), with_inscription(3)];
        let [inscription, op_return, prioritized] = [0, 1, 2].map(|i| mempool[i].compute_txid());
        let fee_deltas = Arc::new(Mutex::new(HashMap::from([(prioritized, 10_000)])));
        let (rpc, server, _) = spawn_node(mempool, &fee_deltas).await;
        let (held, manual) = (Holds::new(), TransactionStore::new());
        manual.record(prioritized, 10_000);
        let (rpc, held, stores) = (&rpc, &held, &[&manual]);
        let round = |policy| async move { sync_round(rpc, policy, held, stores).await.unwrap() };
        let node = |txid| fee_deltas.lock().unwrap().get(&txid).copied();
        let hold = hold_back_fee_delta();
        use DeclarationPolicy::*;

        // The prioritised inscription stays in. The next round has nothing to do, also when the
        // task starts again after a pool reconnect.
        assert_eq!(round(NoInscriptions).await, 1);
        assert_eq!(
            (node(inscription), node(prioritized)),
            (Some(hold), Some(10_000))
        );
        assert_eq!(round(NoInscriptions).await, 0);

        // No data keeps the inscription hold and adds the OP_RETURN one.
        assert_eq!(round(NoData).await, 1);
        assert_eq!(node(op_return), Some(hold));

        // The user prioritises a held transaction.
        fee_deltas.lock().unwrap().insert(op_return, hold + 7_000);
        manual.record(op_return, 7_000);
        assert_eq!(round(NoData).await, 1);
        assert_eq!(
            (node(op_return), manual.get(&op_return)),
            (Some(7_000), Some(7_000))
        );

        // Back to the default: the node has only the other sources' fee deltas.
        assert_eq!(round(HighestFees).await, 1);
        let expected = HashMap::from([(op_return, 7_000), (prioritized, 10_000)]);
        assert_eq!(*fee_deltas.lock().unwrap(), expected);
        assert!(held.record.is_empty());
        server.abort();
    }

    // bitcoin-cli can set any fee delta, also a block. The policy changes none of them, and it does
    // not add a hold to them.
    #[tokio::test]
    async fn fee_deltas_of_others_stay_untouched() {
        let (blocked, boosted, lowered) = (tx(6), tx(7), with_inscription(20));
        let [blocked_txid, boosted_txid, lowered_txid] =
            [&blocked, &boosted, &lowered].map(|t| t.compute_txid());
        let others = HashMap::from([
            (blocked_txid, hold_back_fee_delta()),
            (boosted_txid, 15 * 100_000_000_000_000),
            (lowered_txid, -5_000),
        ]);
        let fee_deltas = Arc::new(Mutex::new(others.clone()));
        let (rpc, server, _) = spawn_node(vec![blocked, boosted, lowered], &fee_deltas).await;
        let held = Holds::new();
        // The release of crash leftovers at start is done; these fee deltas come later.
        held.leftovers_released.store(true, Ordering::Relaxed);

        for policy in [DeclarationPolicy::NoData, DeclarationPolicy::HighestFees] {
            sync_round(&rpc, policy, &held, &[]).await.unwrap();
            assert_eq!(*fee_deltas.lock().unwrap(), others, "{policy:?}");
        }
        server.abort();
    }

    // A crash leaves fee deltas in mempool.dat, and the reset at start can run before the node
    // loads that file. Once the node has loaded it, the client finishes the reset, one time only.
    // A release of a hold must not turn a block of bitcoin-cli into a prioritisation.
    #[tokio::test]
    async fn the_first_round_after_the_load_finishes_the_reset_at_start() {
        let [leftover, blocked, boosted, accelerated, later, accelerated_block] =
            [8, 9, 16, 17, 18, 19].map(|nonce| tx(nonce).compute_txid());
        let hold = hold_back_fee_delta();
        let block = -15 * 100_000_000_000_000;
        let fee_deltas = Arc::new(Mutex::new(HashMap::from([
            (leftover, hold + 5_000),
            (blocked, block),
            (boosted, 50_000),
            (accelerated, hold + 7_000),
            (accelerated_block, block + 7_000),
        ])));
        let (rpc, server, mempool_loaded) = spawn_node(vec![], &fee_deltas).await;
        let (held, mempool_space) = (Holds::new(), TransactionStore::new());
        mempool_space.record(accelerated, 7_000);
        mempool_space.record(accelerated_block, 7_000);
        let stores = [&mempool_space];
        let round = || sync_round(&rpc, DeclarationPolicy::HighestFees, &held, &stores);
        let node = |txid| fee_deltas.lock().unwrap().get(&txid).copied();

        mempool_loaded.store(false, Ordering::Relaxed);
        round().await.unwrap();
        assert_eq!(node(leftover), Some(hold + 5_000));

        // The client knows only the accelerations of this run, so it resets the other fee deltas.
        mempool_loaded.store(true, Ordering::Relaxed);
        round().await.unwrap();
        let after = [leftover, blocked, boosted, accelerated, accelerated_block].map(node);
        assert_eq!(after, [None, None, None, Some(7_000), Some(7_000)]);

        // A fee delta that bitcoin-cli sets later stays.
        fee_deltas.lock().unwrap().insert(later, hold);
        round().await.unwrap();
        assert_eq!(node(later), Some(hold));
        server.abort();
    }

    // bitcoind restarts while the client runs, and it loads mempool.dat again in the background.
    #[tokio::test]
    async fn a_node_restart_keeps_the_record_and_the_blocks_of_others() {
        let [held, blocked] = [tx(10), tx(11)].map(|t| t.compute_txid());
        let hold = hold_back_fee_delta();
        let fee_deltas = Arc::new(Mutex::new(HashMap::new()));
        let (rpc, server, mempool_loaded) = spawn_node(vec![], &fee_deltas).await;
        let holds = Holds::new();
        holds.record.record(held, Carries::Inscription);
        holds.leftovers_released.store(true, Ordering::Relaxed);
        let round = |policy| sync_round(&rpc, policy, &holds, &[]);
        let node = |txid| fee_deltas.lock().unwrap().get(&txid).copied();

        // The node is loading, so its fee deltas are not back yet.
        mempool_loaded.store(false, Ordering::Relaxed);
        round(DeclarationPolicy::NoInscriptions).await.unwrap();
        assert!(holds.record.get(&held).is_some());

        // The load brings back the hold, and a block that the user set with bitcoin-cli.
        fee_deltas
            .lock()
            .unwrap()
            .extend([(held, hold), (blocked, hold)]);
        mempool_loaded.store(true, Ordering::Relaxed);
        round(DeclarationPolicy::HighestFees).await.unwrap();
        assert_eq!((node(held), node(blocked)), (None, Some(hold)));
        server.abort();
    }

    // A batch can fail after bitcoind applied it, as on a timeout. The node then has only the part
    // of the other source, so the next round does not release the hold again.
    #[tokio::test]
    async fn a_release_that_failed_after_bitcoind_applied_it_does_not_run_again() {
        let txid = tx(21).compute_txid();
        let fee_deltas = Arc::new(Mutex::new(HashMap::from([(txid, 7_000)])));
        let (rpc, server, _) = spawn_node(vec![], &fee_deltas).await;
        let (holds, manual) = (Holds::new(), TransactionStore::new());
        holds.record.record(txid, Carries::Inscription);
        holds.leftovers_released.store(true, Ordering::Relaxed);
        manual.record(txid, 7_000);

        let policy = DeclarationPolicy::NoInscriptions;
        sync_round(&rpc, policy, &holds, &[&manual]).await.unwrap();
        assert_eq!(fee_deltas.lock().unwrap().get(&txid), Some(&7_000));
        assert!(holds.record.is_empty());
        server.abort();
    }

    // A block can take a held transaction out just before its release reaches bitcoind. bitcoind
    // then clears the hold first, and the release leaves +21,000,000 BTC on a confirmed
    // transaction. The next round takes it out.
    #[tokio::test]
    async fn a_release_that_came_after_a_block_is_undone() {
        let txid = tx(22).compute_txid();
        let late_release = -hold_back_fee_delta();
        let fee_deltas = Arc::new(Mutex::new(HashMap::from([(txid, late_release)])));
        let (rpc, server, _) = spawn_node(vec![], &fee_deltas).await;
        let holds = Holds::new();
        holds.leftovers_released.store(true, Ordering::Relaxed);

        let policy = DeclarationPolicy::HighestFees;
        let changed = sync_round(&rpc, policy, &holds, &[]).await.unwrap();
        assert_eq!((changed, fee_deltas.lock().unwrap().get(&txid)), (1, None));
        server.abort();
    }

    // A user can lower a held transaction through the API. That is not a prioritisation, so the
    // hold stays.
    #[tokio::test]
    async fn a_negative_part_of_another_source_keeps_the_hold() {
        let inscription = with_inscription(23);
        let txid = inscription.compute_txid();
        let lowered_hold = hold_back_fee_delta() - 1_000;
        let fee_deltas = Arc::new(Mutex::new(HashMap::from([(txid, lowered_hold)])));
        let (rpc, server, _) = spawn_node(vec![inscription], &fee_deltas).await;
        let (holds, manual) = (Holds::new(), TransactionStore::new());
        holds.record.record(txid, Carries::Inscription);
        holds.leftovers_released.store(true, Ordering::Relaxed);
        manual.record(txid, -1_000);

        let policy = DeclarationPolicy::NoInscriptions;
        sync_round(&rpc, policy, &holds, &[&manual]).await.unwrap();
        assert_eq!(fee_deltas.lock().unwrap().get(&txid), Some(&lowered_hold));
        assert!(holds.record.get(&txid).is_some());
        server.abort();
    }

    // A positive fee delta from bitcoin-cli is a prioritisation too.
    #[tokio::test]
    async fn positive_fee_deltas_from_bitcoin_cli_count_as_prioritised() {
        let (boosted, held) = (with_inscription(12), with_inscription(13));
        let [boosted, held] = [boosted, held].map(|t| (t.compute_txid(), t));
        let fee_deltas = Arc::new(Mutex::new(HashMap::from([(boosted.0, 5_000)])));
        let (rpc, server, _) = spawn_node(vec![boosted.1, held.1], &fee_deltas).await;
        let holds = Holds::new();
        holds.leftovers_released.store(true, Ordering::Relaxed);
        let round = || sync_round(&rpc, DeclarationPolicy::NoInscriptions, &holds, &[]);
        let node = |txid| fee_deltas.lock().unwrap().get(&txid).copied();
        let hold = hold_back_fee_delta();

        round().await.unwrap();
        assert_eq!((node(boosted.0), node(held.0)), (Some(5_000), Some(hold)));

        // bitcoin-cli adds a fee delta to the held transaction. It is so large that the node
        // total no longer looks like a hold, but the hold is still in it.
        let boost = 15 * 100_000_000_000_000;
        *fee_deltas.lock().unwrap().get_mut(&held.0).unwrap() += boost;
        round().await.unwrap();
        assert_eq!(node(held.0), Some(boost));
        assert!(holds.record.is_empty());
        server.abort();
    }

    // A node puts a transaction in a block only with its unconfirmed parents (CPFP: child pays for
    // parent). So a hold on a parent also keeps a prioritised child out.
    #[tokio::test]
    async fn parents_of_prioritised_transactions_are_not_held_back() {
        let parent = with_op_return(14);
        let mut child = tx(15);
        child.input[0].previous_output = OutPoint::new(parent.compute_txid(), 0);
        let [parent_txid, child_txid] = [&parent, &child].map(|t| t.compute_txid());
        let fee_deltas = Arc::new(Mutex::new(HashMap::new()));
        let (rpc, server, _) = spawn_node(vec![parent, child], &fee_deltas).await;
        let (holds, accelerated) = (Holds::new(), TransactionStore::new());
        holds.leftovers_released.store(true, Ordering::Relaxed);
        let stores = [&accelerated];
        let round = || sync_round(&rpc, DeclarationPolicy::NoData, &holds, &stores);
        let node = |txid| fee_deltas.lock().unwrap().get(&txid).copied();

        round().await.unwrap();
        assert_eq!(node(parent_txid), Some(hold_back_fee_delta()));

        // mempool.space accelerates the child.
        fee_deltas.lock().unwrap().insert(child_txid, 5_000);
        accelerated.record(child_txid, 5_000);
        assert_eq!(round().await.unwrap(), 1);
        assert_eq!((node(parent_txid), node(child_txid)), (None, Some(5_000)));
        assert_eq!(round().await.unwrap(), 0);
        server.abort();
    }
}
