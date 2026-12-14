//! The Auto declare policy: which transactions the node puts in its block templates.
//!
//! sv2-tp builds every template from the node's mempool, and the client cannot edit a template.
//! So a policy holds a transaction back with `prioritisetransaction` and a very large negative fee
//! delta. Only this node sees the fee delta, and no funds move. In the same block, sv2-tp sends a
//! new template only when the real fees go up, so a policy shows from the next block. A policy
//! checks only the node's next block, so the first template of a block can still break it.

mod node_sync;

use std::sync::{LazyLock, RwLock};

use bitcoin::{opcodes::all::OP_IF, script::Instruction, Script, SignedAmount, Transaction, Txid};
pub(crate) use node_sync::{
    is_held_back, keep_node_on_policy, new_tip_seen, release_node_changes_at_shutdown,
    startup_reset_saw_every_fee_delta, wake,
};

#[cfg(test)]
pub(crate) use node_sync::{clear_for_tests, leftovers_pending, record_hold};

/// Which transactions the node puts in its block templates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DeclarationPolicy {
    /// Bitcoin Core's own choice: the highest fee rate first.
    #[default]
    HighestFees,
    /// Hold back transactions with an ordinals inscription.
    NoInscriptions,
    /// Hold back transactions that carry data: inscriptions, OP_RETURN and bare multisig outputs.
    NoData,
}

impl DeclarationPolicy {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "highest_fees" => Some(Self::HighestFees),
            "no_inscriptions" => Some(Self::NoInscriptions),
            "no_data" => Some(Self::NoData),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::HighestFees => "highest_fees",
            Self::NoInscriptions => "no_inscriptions",
            Self::NoData => "no_data",
        }
    }

    /// Whether the policy needs fee deltas in the node, and so the bitcoind RPC.
    pub fn changes_node(self) -> bool {
        self != Self::HighestFees
    }

    /// The strictest policy that all the transactions follow, for the dashboard.
    pub(crate) fn strictest_followed_by(transactions: &[Transaction]) -> Self {
        match transactions.iter().map(Carries::of).max() {
            Some(Carries::Inscription) => Self::HighestFees,
            Some(Carries::Data) => Self::NoInscriptions,
            _ => Self::NoData,
        }
    }

    fn holds_back(self, carries: Carries) -> bool {
        matches!(
            (self, carries),
            (Self::NoInscriptions, Carries::Inscription)
                | (Self::NoData, Carries::Inscription | Carries::Data)
        )
    }
}

/// What a transaction carries, as far as the policies care, from the least to the most. The
/// client records it with each hold, so that a policy change keeps the holds that the new policy
/// also wants.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Carries {
    Nothing,
    /// An OP_RETURN or a bare multisig output.
    Data,
    Inscription,
}

impl Carries {
    // ord reads an envelope with `tapscript`, with no check of the leaf version.
    #[allow(deprecated)]
    fn of(transaction: &Transaction) -> Self {
        let data_output = transaction.output.iter().any(|output| {
            output.script_pubkey.is_op_return() || output.script_pubkey.is_multisig()
        });
        if transaction.input.iter().any(|input| {
            input
                .witness
                .tapscript()
                .is_some_and(has_inscription_envelope)
        }) {
            Self::Inscription
        } else if data_output {
            Self::Data
        } else {
            Self::Nothing
        }
    }
}

/// An ordinals envelope in a tapscript: an empty push, OP_IF, then a push of "ord". The OP_IF
/// branch never runs, so its pushes can use any push opcode; matching instructions, not bytes,
/// finds them all.
fn has_inscription_envelope(tapscript: &Script) -> bool {
    let instructions: Vec<Instruction> = tapscript.instructions().map_while(Result::ok).collect();
    instructions.windows(3).any(|window| {
        matches!(window, [Instruction::PushBytes(empty), Instruction::Op(op), Instruction::PushBytes(id)]
            if empty.is_empty() && *op == OP_IF && id.as_bytes() == b"ord")
    })
}

/// The fee delta that holds a transaction back: minus all the money that can exist, so more than
/// the fee of any transaction.
fn hold_back_fee_delta() -> i64 {
    -SignedAmount::MAX_MONEY.to_sat()
}

/// Whether a node fee delta contains a hold. The API keeps manual fee deltas below half of a hold,
/// so they cannot hide it. A larger fee delta from `bitcoin-cli` can hide it.
fn contains_hold(fee_delta: i64) -> bool {
    fee_delta <= hold_back_fee_delta() / 2
}

/// Whether the node fee delta of a transaction can have a hold in it: a hold of this run, or one
/// that `mempool.dat` brought back before the reset at start was done.
pub(crate) fn may_contain_hold(txid: &Txid, fee_delta: i64) -> bool {
    is_held_back(txid) || contains_hold(fee_delta)
}

/// Whether a manual fee delta stays below half of a hold, so that a hold beside it stays visible.
pub(crate) fn fits_beside_a_hold(fee_delta: i64) -> bool {
    fee_delta.unsigned_abs() < hold_back_fee_delta().unsigned_abs() / 2
}

/// The policy in use. It starts at the default; only the dashboard or the API changes it.
static POLICY: LazyLock<RwLock<DeclarationPolicy>> = LazyLock::new(RwLock::default);

pub fn declaration_policy() -> DeclarationPolicy {
    *POLICY
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Sets the policy and starts a node update at once.
pub fn set_declaration_policy(policy: DeclarationPolicy) {
    *POLICY
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) = policy;
    wake();
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use bitcoin::{
        absolute::LockTime, hashes::Hash, opcodes::all::OP_CHECKMULTISIG, script::Builder,
        transaction::Version, Amount, OutPoint, PublicKey, ScriptBuf, Sequence, TxIn, TxOut, Txid,
        Witness,
    };

    /// A one-input, one-output transaction; `nonce` makes its txid unique.
    pub(in crate::declaration_policy) fn tx(nonce: u32) -> Transaction {
        Transaction {
            version: Version::TWO,
            lock_time: LockTime::ZERO,
            input: vec![TxIn {
                previous_output: OutPoint::new(Txid::all_zeros(), nonce),
                script_sig: ScriptBuf::new(),
                sequence: Sequence::MAX,
                witness: Witness::new(),
            }],
            output: vec![TxOut {
                value: Amount::from_sat(1_000),
                script_pubkey: ScriptBuf::new_p2wpkh(&bitcoin::WPubkeyHash::all_zeros()),
            }],
        }
    }

    /// OP_CHECKSIG, OP_FALSE OP_IF "ord", the content type, then OP_ENDIF.
    const ENVELOPE_SCRIPT: &[u8] = b"\xac\x00\x63\x03ord\x01\x01\x0atext/plain\x68";
    /// The control block of a script path spend: the leaf version of tapscript, then the
    /// internal key.
    const CONTROL_BLOCK: [u8; 33] = [0xc0; 33];

    pub(in crate::declaration_policy) fn with_inscription(nonce: u32) -> Transaction {
        let mut transaction = tx(nonce);
        transaction.input[0].witness.push([1u8; 64]);
        transaction.input[0].witness.push(ENVELOPE_SCRIPT);
        transaction.input[0].witness.push(CONTROL_BLOCK);
        transaction
    }

    pub(in crate::declaration_policy) fn with_op_return(nonce: u32) -> Transaction {
        let mut transaction = tx(nonce);
        transaction.output[0].script_pubkey = ScriptBuf::new_op_return([0x52, 0x55, 0x4e, 0x45]);
        transaction
    }

    #[test]
    fn policies_hold_back_what_they_name() {
        let key: PublicKey = "0279be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798"
            .parse()
            .expect("valid test public key");
        let mut multisig = tx(4);
        multisig.output[0].script_pubkey = Builder::new()
            .push_int(1)
            .push_key(&key)
            .push_int(1)
            .push_opcode(OP_CHECKMULTISIG)
            .into_script();
        // The envelope bytes split over two witness items are not an inscription.
        let mut split = tx(5);
        split.input[0].witness.push([0x00, 0x63, 0x03]);
        split.input[0].witness.push(*b"ord");
        // "ord" pushed with OP_PUSHDATA1: the script is valid, because the OP_IF branch never runs.
        let mut long_push = tx(6);
        long_push.input[0]
            .witness
            .push([0xac, 0x00, 0x63, 0x4c, 0x03, b'o', b'r', b'd', 0x68]);
        long_push.input[0].witness.push(CONTROL_BLOCK);
        // The envelope in a P2WSH witness script: ord reads only a tapscript.
        let mut p2wsh = tx(7);
        p2wsh.input[0].witness.push([1u8; 64]);
        p2wsh.input[0].witness.push(ENVELOPE_SCRIPT);

        let held = |policy: DeclarationPolicy| {
            [
                tx(1),
                with_inscription(2),
                with_op_return(3),
                multisig.clone(),
                split.clone(),
                long_push.clone(),
                p2wsh.clone(),
            ]
            .map(|transaction| policy.holds_back(Carries::of(&transaction)))
        };
        use DeclarationPolicy::*;
        assert_eq!(
            held(NoInscriptions),
            [false, true, false, false, false, true, false]
        );
        assert_eq!(held(NoData), [false, true, true, true, false, true, false]);
        assert_eq!(held(HighestFees), [false; 7]);
    }

    #[test]
    fn templates_follow_the_strictest_policy_that_none_of_their_transactions_break() {
        let followed = DeclarationPolicy::strictest_followed_by;
        assert_eq!(followed(&[tx(1)]), DeclarationPolicy::NoData);
        let with_data = [tx(1), with_op_return(2)];
        assert_eq!(followed(&with_data), DeclarationPolicy::NoInscriptions);
        let with_both = [with_op_return(2), with_inscription(3)];
        assert_eq!(followed(&with_both), DeclarationPolicy::HighestFees);
    }

    #[test]
    fn policy_names_round_trip() {
        use DeclarationPolicy::*;
        for policy in [HighestFees, NoInscriptions, NoData] {
            assert_eq!(DeclarationPolicy::parse(policy.as_str()), Some(policy));
        }
        assert_eq!(DeclarationPolicy::parse("oldest_first"), None);
    }
}
