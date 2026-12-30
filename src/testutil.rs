//! Test-only helpers and fixtures shared across the module unit tests.

use std::collections::HashMap;
use std::sync::Mutex;

use async_trait::async_trait;
use zcash_address::unified::{Address, Encoding, Receiver, Revision, Uitem};
use zcash_address::{ToAddress, ZcashAddress};
use zcash_protocol::consensus::NetworkType;

use crate::cache::Cache;
use crate::node::{
    AddressUtxo, GetAddressBalance, GetBlockVerbose, GetBlockchainInfo, GetInfo, GetRawTransaction,
    GetSubtrees, GetTreeState, NodeError, NodeRpc,
};

/// A fresh, empty [`Cache`] in a throwaway temp dir. The returned `TempDir` must be kept alive for
/// the cache file to outlive the test.
pub fn temp_cache() -> (tempfile::TempDir, Cache) {
    let dir = tempfile::tempdir().unwrap();
    let cache = Cache::open(&dir.path().join("blocks.redb")).unwrap();
    (dir, cache)
}

/// A deterministic, synthetic mainnet transparent address, derived through `zcash_address` (hash160
/// of all zeros) so tests embed no real address.
pub fn example_taddress() -> String {
    ZcashAddress::from_transparent_p2pkh(NetworkType::Main, [0; 20]).encode()
}

/// A deterministic, synthetic mainnet unified address, derived through `zcash_address` (a single
/// zeroed Orchard receiver) so tests embed no real address.
pub fn example_unified_address() -> String {
    Address::try_from_items(Revision::R0, vec![Uitem::Data(Receiver::Orchard([0; 43]))])
        .expect("a single Orchard receiver is a valid unified address")
        .encode(&NetworkType::Main)
}

/// The consecutive raw blocks in `testdata/blocks` (heights 380640..=380643).
pub fn testdata_blocks() -> Vec<Vec<u8>> {
    std::fs::read_to_string("testdata/blocks")
        .unwrap()
        .lines()
        .filter(|line| !line.is_empty())
        .map(|line| hex::decode(line).unwrap())
        .collect()
}

/// The `getblock` verbose response a node would return for the raw block `raw`: its real hash (which
/// the fetch path verifies against the bytes) and zeroed note-commitment tree sizes.
pub fn verbose_for_raw_block(raw: &[u8]) -> (String, GetBlockVerbose) {
    let hash =
        crate::encoding::wire_to_display_hex(&crate::compact::to_compact_block(raw).unwrap().hash);
    let verbose = serde_json::from_value(serde_json::json!({
        "hash": hash,
        "trees": { "sapling": { "size": 0 }, "orchard": { "size": 0 } },
    }))
    .unwrap();
    (hash, verbose)
}

/// A [`FakeNode`] serving each of `raws` at its real height, the way the fetch path asks for a block:
/// the verbose response by height, then the raw bytes by the hash it carries.
pub fn fake_node_serving(raws: &[Vec<u8>]) -> FakeNode {
    let mut verbose_by_height = HashMap::new();
    let mut raw_by_hash = HashMap::new();
    for raw in raws {
        let height = crate::compact::to_compact_block(raw).unwrap().height;
        let (hash, verbose) = verbose_for_raw_block(raw);
        verbose_by_height.insert(height, verbose);
        raw_by_hash.insert(hash, raw.clone());
    }
    FakeNode {
        verbose_by_height,
        raw_by_hash,
        ..Default::default()
    }
}

/// Every v5 transaction vector in `testdata/tx_v5.json` (skipping its two header rows), each as
/// `(raw_tx, sapling_outputs, orchard_actions)`. The consensus branch id (bytes 8..12) is patched to
/// NU5 so the parser accepts these synthetic vectors.
pub fn shielded_v5_txs() -> Vec<(Vec<u8>, u32, u32)> {
    let json = std::fs::read_to_string("testdata/tx_v5.json").unwrap();
    let rows: Vec<Vec<serde_json::Value>> = serde_json::from_str(&json).unwrap();
    rows.iter()
        .skip(2)
        .map(|row| {
            let mut raw = hex::decode(row[0].as_str().unwrap()).unwrap();
            raw[8..12].copy_from_slice(&0xc2d6_d0b4u32.to_le_bytes());
            (
                raw,
                row[10].as_u64().unwrap() as u32,
                row[14].as_u64().unwrap() as u32,
            )
        })
        .collect()
}

/// The real testnet v6 coinbase transactions in `testdata/tx_v6/`, each as
/// `(raw_tx, height, display_txid)`: block 4,134,000 (NU6.3 activation, no shielded components)
/// and block 4,134,683 (the first Ironwood action).
pub fn v6_coinbase_txs() -> Vec<(Vec<u8>, u64, &'static str)> {
    [
        (
            "testdata/tx_v6/cb_4134000.hex",
            4_134_000,
            "75603877d537d293ce68f97993d787e017919d7830f4069ebc00a9f83daf9f5d",
        ),
        (
            "testdata/tx_v6/cb_4134683.hex",
            4_134_683,
            "e8c35c23638e432a2e5f0b351cbc916bb36f0ad637454b1eabe9507ac8fdb5f6",
        ),
    ]
    .into_iter()
    .map(|(path, height, txid)| {
        let hex = std::fs::read_to_string(path).unwrap();
        (hex::decode(hex.trim()).unwrap(), height, txid)
    })
    .collect()
}

/// A representative v5 transaction carrying both Sapling outputs and Orchard actions (the vector with
/// `nOutputsSapling = 2` and `nActionsOrchard = 4`).
pub fn shielded_v5_tx() -> (Vec<u8>, u32, u32) {
    shielded_v5_txs()
        .into_iter()
        .find(|(_, sapling, orchard)| *sapling == 2 && *orchard == 4)
        .expect("a v5 vector with 2 sapling outputs and 4 orchard actions")
}

/// A configurable [`NodeRpc`] fake. Each field holds the canned response for one RPC; a method whose
/// field is unset panics, so a test only configures the calls it exercises.
#[derive(Default)]
pub struct FakeNode {
    pub info: Option<GetInfo>,
    pub blockchain_info: Option<GetBlockchainInfo>,
    /// Number of leading `get_blockchain_info` calls that fail before the configured response is
    /// returned, used to exercise startup retry/backoff.
    pub blockchain_info_failures: Mutex<u32>,
    pub block_verbose: Option<GetBlockVerbose>,
    pub block_verbose_err: Option<(i64, String)>,
    pub block_count: Option<u64>,
    pub block_raw: Option<Vec<u8>>,
    /// Per-height `get_block_hash` responses, in display order. A height that is absent yields the
    /// same "not found" RPC error the node returns past its tip.
    pub hash_by_height: HashMap<u64, String>,
    /// Per-height `get_block_verbose` responses; used when non-empty (a missing height then yields
    /// an RPC error instead of falling back to `block_verbose`). Lets a test serve a whole chain.
    pub verbose_by_height: HashMap<u64, GetBlockVerbose>,
    /// How many times `get_block_verbose` was called, so a test can assert what a request cost the
    /// node, not just what it returned to the client.
    pub block_verbose_calls: Mutex<u32>,
    /// Per-hash `get_block_raw` responses; used when non-empty, analogous to `verbose_by_height`.
    pub raw_by_hash: HashMap<String, Vec<u8>>,
    pub raw_transaction: Option<GetRawTransaction>,
    pub raw_transaction_err: Option<(i64, String)>,
    pub send_ok: Option<String>,
    pub send_err: Option<(i64, String)>,
    pub treestate: Option<GetTreeState>,
    pub address_balance: Option<GetAddressBalance>,
    pub address_balance_err: Option<(i64, String)>,
    pub address_utxos: Option<Vec<AddressUtxo>>,
    pub address_utxos_err: Option<(i64, String)>,
    pub address_txids: Option<Vec<String>>,
    pub address_txids_err: Option<(i64, String)>,
    pub subtrees: Option<GetSubtrees>,
    pub subtrees_err: Option<(i64, String)>,
    /// Captures the `(protocol, start_index, max_entries)` the service passed to `get_subtrees`.
    /// Stays `None` when the service answers without consulting the node.
    pub requested_subtree_params: Mutex<Option<(String, u32, u32)>>,
    /// How long `get_subtrees` waits before answering, so a test can drive a request deadline.
    pub subtrees_delay: Option<std::time::Duration>,
    /// How long `get_block_hash` waits before answering, so a test can drive a request deadline
    /// through a height lookup rather than through the call that precedes it.
    pub block_hash_delay: Option<std::time::Duration>,
    /// How many times `get_block_hash` was called, so a test can assert a height came from the
    /// cache and never reached the node.
    pub block_hash_calls: Mutex<u32>,
    pub raw_mempool: Option<Vec<String>>,
    /// Captures the txid string the service passed to `get_raw_transaction`.
    pub requested_txid: Mutex<Option<String>>,
    /// Captures the `(start, end)` heights the service passed to `get_address_txids`.
    pub requested_txid_range: Mutex<Option<(u64, u64)>>,
    /// Captures the id string (height or display-order hex hash) the service passed to
    /// `get_treestate`.
    pub requested_treestate_id: Mutex<Option<String>>,
    pub treestate_err: Option<(i64, String)>,
}

#[async_trait]
impl NodeRpc for FakeNode {
    async fn get_info(&self) -> Result<GetInfo, NodeError> {
        Ok(self
            .info
            .clone()
            .expect("FakeNode: get_info not configured"))
    }

    async fn get_blockchain_info(&self) -> Result<GetBlockchainInfo, NodeError> {
        {
            let mut remaining = self.blockchain_info_failures.lock().unwrap();
            if *remaining > 0 {
                *remaining -= 1;
                return Err(NodeError::EmptyResult);
            }
        }
        Ok(self
            .blockchain_info
            .clone()
            .expect("FakeNode: get_blockchain_info not configured"))
    }

    async fn get_block_verbose(&self, height: u64) -> Result<GetBlockVerbose, NodeError> {
        *self.block_verbose_calls.lock().unwrap() += 1;
        if let Some((code, message)) = self.block_verbose_err.clone() {
            return Err(NodeError::Rpc { code, message });
        }
        if !self.verbose_by_height.is_empty() {
            return self
                .verbose_by_height
                .get(&height)
                .cloned()
                .ok_or(NodeError::Rpc {
                    code: -8,
                    message: format!("Block not found: {height}"),
                });
        }
        Ok(self
            .block_verbose
            .clone()
            .expect("FakeNode: get_block_verbose not configured"))
    }

    async fn get_block_count(&self) -> Result<u64, NodeError> {
        Ok(self
            .block_count
            .expect("FakeNode: get_block_count not configured"))
    }

    async fn get_block_hash(&self, height: u64) -> Result<String, NodeError> {
        *self.block_hash_calls.lock().unwrap() += 1;
        if let Some(delay) = self.block_hash_delay {
            tokio::time::sleep(delay).await;
        }
        self.hash_by_height
            .get(&height)
            .cloned()
            .ok_or(NodeError::Rpc {
                code: -1,
                message: "Provided index is greater than the current tip".to_string(),
            })
    }

    async fn get_block_raw(&self, hash: &str) -> Result<Vec<u8>, NodeError> {
        if !self.raw_by_hash.is_empty() {
            return self.raw_by_hash.get(hash).cloned().ok_or(NodeError::Rpc {
                code: -8,
                message: format!("Block not found: {hash}"),
            });
        }
        Ok(self
            .block_raw
            .clone()
            .expect("FakeNode: get_block_raw not configured"))
    }

    async fn get_raw_transaction(&self, txid: &str) -> Result<GetRawTransaction, NodeError> {
        *self.requested_txid.lock().unwrap() = Some(txid.to_string());
        if let Some((code, message)) = self.raw_transaction_err.clone() {
            return Err(NodeError::Rpc { code, message });
        }
        Ok(self
            .raw_transaction
            .clone()
            .expect("FakeNode: get_raw_transaction not configured"))
    }

    async fn send_raw_transaction(&self, _hex: &str) -> Result<String, NodeError> {
        if let Some((code, message)) = self.send_err.clone() {
            return Err(NodeError::Rpc { code, message });
        }
        Ok(self
            .send_ok
            .clone()
            .expect("FakeNode: send_raw_transaction not configured"))
    }

    async fn get_treestate(&self, id: &str) -> Result<GetTreeState, NodeError> {
        *self.requested_treestate_id.lock().unwrap() = Some(id.to_string());
        if let Some((code, message)) = self.treestate_err.clone() {
            return Err(NodeError::Rpc { code, message });
        }
        Ok(self
            .treestate
            .clone()
            .expect("FakeNode: get_treestate not configured"))
    }

    async fn get_address_balance(
        &self,
        _addresses: &[String],
    ) -> Result<GetAddressBalance, NodeError> {
        if let Some((code, message)) = self.address_balance_err.clone() {
            return Err(NodeError::Rpc { code, message });
        }
        Ok(self
            .address_balance
            .clone()
            .expect("FakeNode: get_address_balance not configured"))
    }

    async fn get_address_utxos(
        &self,
        _addresses: &[String],
    ) -> Result<Vec<AddressUtxo>, NodeError> {
        if let Some((code, message)) = self.address_utxos_err.clone() {
            return Err(NodeError::Rpc { code, message });
        }
        Ok(self
            .address_utxos
            .clone()
            .expect("FakeNode: get_address_utxos not configured"))
    }

    async fn get_address_txids(
        &self,
        _addresses: &[String],
        start: u64,
        end: u64,
    ) -> Result<Vec<String>, NodeError> {
        *self.requested_txid_range.lock().unwrap() = Some((start, end));
        if let Some((code, message)) = self.address_txids_err.clone() {
            return Err(NodeError::Rpc { code, message });
        }
        Ok(self
            .address_txids
            .clone()
            .expect("FakeNode: get_address_txids not configured"))
    }

    async fn get_subtrees(
        &self,
        protocol: &str,
        start_index: u32,
        max_entries: u32,
    ) -> Result<GetSubtrees, NodeError> {
        *self.requested_subtree_params.lock().unwrap() =
            Some((protocol.to_string(), start_index, max_entries));
        if let Some(delay) = self.subtrees_delay {
            tokio::time::sleep(delay).await;
        }
        if let Some((code, message)) = self.subtrees_err.clone() {
            return Err(NodeError::Rpc { code, message });
        }
        Ok(self
            .subtrees
            .clone()
            .expect("FakeNode: get_subtrees not configured"))
    }

    async fn get_raw_mempool(&self) -> Result<Vec<String>, NodeError> {
        Ok(self
            .raw_mempool
            .clone()
            .expect("FakeNode: get_raw_mempool not configured"))
    }
}
