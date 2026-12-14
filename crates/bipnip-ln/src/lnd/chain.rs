//! Where the chain has a channel's funding transaction, for a channel whose funding transaction the
//! node's wallet has no record of: a channel the node did not fund, or funded from another wallet (#106).
//!
//! LND keeps a channel's short channel id when a reorganisation moves its funding transaction (#104),
//! so the id's height is a hint, not an answer. [`Funding::height`] reads blocks through LND's chain
//! RPC (`chainrpc.ChainKit`): first the block at the id's height, then the blocks around it, nearest
//! first. It keeps what it found with the block's hash, so while the chain keeps that block a look
//! costs one `GetBlockHash`. A funding transaction in none of the blocks searched is out of the chain
//! for now: no height, so no confirmations.
//!
//! A look reads at most [`BLOCKS_PER_LOOK`] blocks, so a long search never holds up the caller: the
//! next look goes on where it stopped, and until the search finds the funding transaction it has no
//! height. Every block a search reads must be in one chain, the one whose last block in the search's
//! range has the hash read before the search began, and read again before a look keeps or gives an
//! answer, found or not. A reorganisation during the search changes that hash; the look then fails
//! and keeps nothing, and the search starts again. A block found is also read again after that, so a
//! height is given only for a block the best chain holds at the end of the look, even if the chain
//! left for another branch and came back during it. Two such reorganisations within one look can
//! still hide a block read on the other branch from a search that finds nothing; that answer, no
//! height, is the safe one.
//!
//! `fedimint-tonic-lnd` does not carry `chainrpc`, so [`ChainKit`] is our own small client for its two
//! calls. It holds to the same TLS rule as that crate (the server's certificate chain must be the one
//! in the certificate file, byte for byte; no name or CA check) and sends the macaroon the same way.
//! The macaroon needs `onchain:read`; LND's release builds carry `chainrpc`.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use fedimint_tonic_lnd::tonic::client::Grpc;
use fedimint_tonic_lnd::tonic::codec::ProstCodec;
use fedimint_tonic_lnd::tonic::codegen::StdError;
use fedimint_tonic_lnd::tonic::codegen::http::uri::{PathAndQuery, Uri};
use fedimint_tonic_lnd::tonic::metadata::{Ascii, MetadataValue};
use fedimint_tonic_lnd::tonic::{self, Status};

use super::status_error;
use crate::BackendError;

/// How far from the height in a channel's id its funding transaction is looked for: a reorganisation
/// deeper than a day of blocks is out of scope, as for the wallet's windows.
pub const SEARCH_BLOCKS: u32 = super::REORG_WINDOW_BLOCKS;

/// A node's view of its best chain, as far as finding a transaction needs.
#[async_trait]
pub trait Chain: Send + Sync {
    /// The hash of the block at `height` in the best chain (`height` is at most the tip).
    async fn block_hash(&self, height: u32) -> Result<Vec<u8>, BackendError>;
    /// The ids (display order, as in a channel point) of the transactions in the block `hash`.
    async fn txids(&self, hash: &[u8]) -> Result<Vec<String>, BackendError>;
}

/// Blocks one look reads at most; a longer search goes on at the next look.
pub const BLOCKS_PER_LOOK: usize = 12;

/// Where a funding transaction was last seen.
#[derive(Clone, Debug, PartialEq)]
enum Seen {
    /// In the block `hash` at `height`.
    At { height: u32, hash: Vec<u8> },
    /// A search under way: the heights in `left` are still to be read. The blocks it has read were
    /// in the chain whose block `to` is `hash`, the last height in its range.
    Searching {
        left: Vec<u32>,
        to: u32,
        hash: Vec<u8>,
    },
    /// In none of the blocks searched, which ran up to `to`, the block `hash`.
    Absent { to: u32, hash: Vec<u8> },
}

/// Most funding transactions remembered; past this the memory starts again (one lookup each).
const MAX_SEEN: usize = 4096;

/// Where funding transactions are, per channel point, shared by clones of one backend.
#[derive(Clone, Default)]
pub struct Funding {
    seen: Arc<Mutex<HashMap<String, Seen>>>,
}

impl Funding {
    fn get(&self, point: &str) -> Option<Seen> {
        self.seen.lock().ok()?.get(point).cloned()
    }

    fn put(&self, point: &str, seen: Seen) {
        if let Ok(mut map) = self.seen.lock() {
            if map.len() >= MAX_SEEN && !map.contains_key(point) {
                map.clear();
            }
            map.insert(point.to_string(), seen);
        }
    }

    /// The height of the block in `chain` that holds the funding transaction `txid` of the channel
    /// at `point`, whose short channel id names `id_height`; `None` when no block within
    /// [`SEARCH_BLOCKS`] of that height, up to `tip`, holds it, or while the search for it goes on.
    pub async fn height(
        &self,
        chain: &dyn Chain,
        point: &str,
        txid: &str,
        id_height: u32,
        tip: u32,
    ) -> Result<Option<u32>, BackendError> {
        let lowest = id_height.saturating_sub(SEARCH_BLOCKS).max(1);
        let highest = id_height.saturating_add(SEARCH_BLOCKS).min(tip);
        let cached = self.get(point);
        if let Some(Seen::At { height, hash }) = &cached
            && *height <= tip
            && chain.block_hash(*height).await? == *hash
        {
            return Ok(Some(*height));
        }
        if highest == 0 {
            return Ok(None); // nothing above the genesis block to search
        }
        // The heights to read, and the block that anchors them: the block at `to`, whose hash is
        // read before any block of the search and again before an answer is kept or given.
        let (mut left, to, anchor) = match cached {
            Some(Seen::Searching { left, to, hash })
                if to <= tip && chain.block_hash(to).await? == hash =>
            {
                (left, to, hash)
            }
            Some(Seen::Absent { to, hash }) if to <= highest => {
                let anchor = chain.block_hash(highest).await?;
                let kept = if to == highest {
                    anchor == hash
                } else {
                    chain.block_hash(to).await? == hash
                };
                if kept && to == highest {
                    return Ok(None); // no block since the search ended
                }
                let left = if kept {
                    ((to + 1).max(lowest)..=highest).collect() // only the blocks that came since
                } else {
                    nearest_first(id_height, lowest, highest)
                };
                (left, highest, anchor)
            }
            _ => {
                let anchor = chain.block_hash(highest).await?;
                (nearest_first(id_height, lowest, highest), highest, anchor)
            }
        };
        let now: Vec<u32> = left.drain(..left.len().min(BLOCKS_PER_LOOK)).collect();
        let mut found = None;
        for height in now {
            let hash = chain.block_hash(height).await?;
            if chain.txids(&hash).await?.iter().any(|t| t == txid) {
                found = Some((height, hash));
                break;
            }
        }
        // Every height read is at most `to`: an unchanged anchor means the blocks read are still in
        // the chain, unless it left for another branch and came back during the look.
        if chain.block_hash(to).await? != anchor {
            return Err(chain_changed());
        }
        if let Some((height, hash)) = found {
            // The block found must itself be in the best chain now, whatever happened in between.
            if chain.block_hash(height).await? != hash {
                return Err(chain_changed());
            }
            self.put(point, Seen::At { height, hash });
            return Ok(Some(height));
        }
        let seen = if left.is_empty() {
            Seen::Absent { to, hash: anchor }
        } else {
            Seen::Searching {
                left,
                to,
                hash: anchor,
            }
        };
        self.put(point, seen);
        Ok(None)
    }
}

/// A look that saw the chain change under it: it keeps nothing, and the next look searches again.
fn chain_changed() -> BackendError {
    BackendError::Unavailable(
        "the chain changed while LND's blocks were searched for a funding transaction; \
         the search starts again at the next look"
            .into(),
    )
}

/// The heights from `lowest` to `highest`, `start` first, then outwards from it: one above, one
/// below, two above, ...
fn nearest_first(start: u32, lowest: u32, highest: u32) -> Vec<u32> {
    let mut out = Vec::new();
    if (lowest..=highest).contains(&start) {
        out.push(start);
    }
    for d in 1..=SEARCH_BLOCKS {
        for h in [start.checked_add(d), start.checked_sub(d)]
            .into_iter()
            .flatten()
        {
            if (lowest..=highest).contains(&h) {
                out.push(h);
            }
        }
    }
    // A start above the tip (the chain got shorter): every height in range, highest first.
    if start > highest {
        out = (lowest..=highest).rev().collect();
    }
    out
}

/// The transaction ids in a raw block, as `chainrpc.ChainKit.GetBlock` returns it.
pub fn block_txids(raw: &[u8]) -> Result<Vec<String>, BackendError> {
    let block: bitcoin::Block = bitcoin::consensus::deserialize(raw).map_err(|e| {
        BackendError::Rejected(format!("LND sent a block that does not parse: {e}"))
    })?;
    Ok(block
        .txdata
        .iter()
        .map(|tx| tx.compute_txid().to_string())
        .collect())
}

#[derive(Clone, PartialEq, prost::Message)]
struct GetBlockHashRequest {
    #[prost(int64, tag = "1")]
    block_height: i64,
}

#[derive(Clone, PartialEq, prost::Message)]
struct GetBlockHashResponse {
    #[prost(bytes = "vec", tag = "1")]
    block_hash: Vec<u8>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct GetBlockRequest {
    #[prost(bytes = "vec", tag = "1")]
    block_hash: Vec<u8>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct GetBlockResponse {
    #[prost(bytes = "vec", tag = "1")]
    raw_block: Vec<u8>,
}

type Connection = hyper_util::client::legacy::Client<
    hyper_rustls::HttpsConnector<hyper_util::client::legacy::connect::HttpConnector>,
    tonic::body::Body,
>;

/// The largest block LND may send: a block's weight limit allows 4 MB of serialised block.
const MAX_BLOCK_BYTES: usize = 8 * 1024 * 1024;

/// A client for LND's `chainrpc.ChainKit` (the two calls [`Chain`] needs).
#[derive(Clone)]
pub struct ChainKit {
    grpc: Grpc<Connection>,
    macaroon: MetadataValue<Ascii>,
    limit: Duration,
}

impl ChainKit {
    /// A client for the LND at `address` (`https://host:port`), with its TLS certificate and a
    /// macaroon file, as `fedimint_tonic_lnd::connect` takes them. Lazy: nothing is dialled here.
    pub async fn connect(
        address: &str,
        tls_cert: &Path,
        macaroon: &Path,
        limit: Duration,
    ) -> Result<Self, BackendError> {
        let setup = |what: &str, e: &dyn std::fmt::Display| {
            BackendError::Unavailable(format!("LND chain RPC setup: {what}: {e}"))
        };
        let pem = tokio::fs::read(tls_cert)
            .await
            .map_err(|e| setup("reading the TLS certificate", &e))?;
        let tls = tls::config(&pem).map_err(|e| setup("the TLS certificate", &e))?;
        let mac = tokio::fs::read(macaroon)
            .await
            .map_err(|e| setup("reading the macaroon", &e))?;
        let macaroon = MetadataValue::try_from(crate::hexutil::encode(&mac))
            .map_err(|e| setup("the macaroon", &e))?;
        let uri: Uri = address.parse().map_err(|e| setup("the address", &e))?;
        let connector = hyper_rustls::HttpsConnectorBuilder::new()
            .with_tls_config(tls)
            .https_or_http()
            .enable_http2()
            .build();
        let connection =
            hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new())
                .build(connector);
        let grpc = Grpc::with_origin(connection, uri).max_decoding_message_size(MAX_BLOCK_BYTES);
        Ok(ChainKit {
            grpc,
            macaroon,
            limit,
        })
    }

    async fn unary<Req, Resp>(&self, path: &'static str, req: Req) -> Result<Resp, BackendError>
    where
        Req: prost::Message + Send + Sync + 'static,
        Resp: prost::Message + Default + Send + Sync + 'static,
    {
        let mut grpc = self.grpc.clone();
        let mut request = tonic::Request::new(req);
        request
            .metadata_mut()
            .insert("macaroon", self.macaroon.clone());
        let call = async move {
            grpc.ready().await.map_err(|e| {
                Status::unavailable(format!("LND chain RPC: {}", Into::<StdError>::into(e)))
            })?;
            let codec: ProstCodec<Req, Resp> = ProstCodec::default();
            grpc.unary(request, PathAndQuery::from_static(path), codec)
                .await
        };
        match tokio::time::timeout(self.limit, call).await {
            Ok(Ok(resp)) => Ok(resp.into_inner()),
            Ok(Err(status)) => Err(status_error(status)),
            Err(_) => Err(BackendError::Unavailable(
                "LND did not answer in time".into(),
            )),
        }
    }
}

#[async_trait]
impl Chain for ChainKit {
    async fn block_hash(&self, height: u32) -> Result<Vec<u8>, BackendError> {
        let resp: GetBlockHashResponse = self
            .unary(
                "/chainrpc.ChainKit/GetBlockHash",
                GetBlockHashRequest {
                    block_height: i64::from(height),
                },
            )
            .await?;
        Ok(resp.block_hash)
    }

    async fn txids(&self, hash: &[u8]) -> Result<Vec<String>, BackendError> {
        let resp: GetBlockResponse = self
            .unary(
                "/chainrpc.ChainKit/GetBlock",
                GetBlockRequest {
                    block_hash: hash.to_vec(),
                },
            )
            .await?;
        block_txids(&resp.raw_block)
    }
}

/// The TLS rule of `fedimint-tonic-lnd` (MIT), kept the same: LND's certificate is self-signed, so
/// the chain the server presents must equal the certificates in the file, byte for byte.
mod tls {
    use std::sync::Arc;

    use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
    use rustls::crypto::{CryptoProvider, WebPkiSupportedAlgorithms};
    use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
    use rustls::{ClientConfig, DigitallySignedStruct, Error, SignatureScheme};

    pub(super) fn config(pem: &[u8]) -> Result<ClientConfig, String> {
        let mut reader = pem;
        let mut certs = rustls_pemfile::certs(&mut reader).map_err(|e| e.to_string())?;
        if certs.is_empty() {
            return Err("no certificate in the file".into());
        }
        certs.sort();
        let provider = CryptoProvider::get_default()
            .ok_or_else(|| "no TLS crypto provider is installed".to_string())?;
        let verifier = Pinned {
            certs,
            algs: provider.signature_verification_algorithms,
        };
        Ok(ClientConfig::builder()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(verifier))
            .with_no_client_auth())
    }

    #[derive(Debug)]
    struct Pinned {
        /// The DER certificates from the file, sorted.
        certs: Vec<Vec<u8>>,
        algs: WebPkiSupportedAlgorithms,
    }

    impl ServerCertVerifier for Pinned {
        fn verify_server_cert(
            &self,
            end_entity: &CertificateDer<'_>,
            intermediates: &[CertificateDer<'_>],
            _server_name: &ServerName<'_>,
            _ocsp_response: &[u8],
            _now: UnixTime,
        ) -> Result<ServerCertVerified, Error> {
            let mut presented: Vec<Vec<u8>> =
                intermediates.iter().map(|c| c.as_ref().to_vec()).collect();
            presented.push(end_entity.as_ref().to_vec());
            presented.sort();
            if presented == self.certs {
                Ok(ServerCertVerified::assertion())
            } else {
                Err(Error::General(
                    "LND's certificate is not the one in the certificate file".into(),
                ))
            }
        }

        fn verify_tls12_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, Error> {
            rustls::crypto::verify_tls12_signature(message, cert, dss, &self.algs)
        }

        fn verify_tls13_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, Error> {
            rustls::crypto::verify_tls13_signature(message, cert, dss, &self.algs)
        }

        fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
            self.algs.supported_schemes()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Blocks by height: a version (a replaced block has a new one) and the txids in it.
    type Blocks = Vec<(u8, Vec<String>)>;

    /// A chain of blocks, each a list of txids; a block's hash is its height and a version byte, so a
    /// replaced block has a new hash.
    #[derive(Default)]
    struct FakeChain {
        blocks: Mutex<Blocks>,
        reads: AtomicUsize,
        /// A reorganisation right after the given block read: (read, from, count, txid for `from`).
        then: Mutex<Option<(usize, u32, u32, String)>>,
        /// Calls of either kind so far, and whole chains to switch to as a call starts: (call, blocks).
        calls: AtomicUsize,
        switch: Mutex<Vec<(usize, Blocks)>>,
    }

    /// Replaces the blocks from `from` with `n` empty ones of a new version (a reorganisation).
    fn replace(blocks: &mut Blocks, from: u32, n: u32) {
        let version = blocks.iter().map(|b| b.0).max().unwrap_or(0) + 1;
        blocks.truncate(from as usize);
        blocks.extend((0..n).map(|_| (version, Vec::new())));
    }

    impl FakeChain {
        fn with(n: u32) -> Self {
            let chain = FakeChain::default();
            chain
                .blocks
                .lock()
                .unwrap()
                .extend((0..=n).map(|_| (0, Vec::new())));
            chain
        }
        fn put(&self, height: u32, txid: &str) {
            self.blocks.lock().unwrap()[height as usize]
                .1
                .push(txid.into());
        }
        /// Replaces the blocks from `from` with `n` empty ones (a reorganisation).
        fn reorg(&self, from: u32, n: u32) {
            replace(&mut self.blocks.lock().unwrap(), from, n);
        }
        fn tip(&self) -> u32 {
            (self.blocks.lock().unwrap().len() - 1) as u32
        }
        fn reads(&self) -> usize {
            self.reads.load(Ordering::SeqCst)
        }
        /// Counts a call, first switching to the chain scheduled for it, if any.
        fn call(&self) {
            let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            let mut switch = self.switch.lock().unwrap();
            if let Some(i) = switch.iter().position(|(at, _)| *at == call) {
                *self.blocks.lock().unwrap() = switch.remove(i).1;
            }
        }
    }

    #[async_trait]
    impl Chain for FakeChain {
        async fn block_hash(&self, height: u32) -> Result<Vec<u8>, BackendError> {
            self.call();
            let blocks = self.blocks.lock().unwrap();
            let (version, _) = blocks
                .get(height as usize)
                .ok_or_else(|| BackendError::Rejected("above the tip".into()))?;
            let mut hash = height.to_be_bytes().to_vec();
            hash.push(*version);
            Ok(hash)
        }
        async fn txids(&self, hash: &[u8]) -> Result<Vec<String>, BackendError> {
            self.call();
            let read = self.reads.fetch_add(1, Ordering::SeqCst) + 1;
            let height = u32::from_be_bytes(hash[..4].try_into().unwrap());
            let mut blocks = self.blocks.lock().unwrap();
            let out = match blocks.get(height as usize) {
                Some((version, txs)) if *version == hash[4] => Ok(txs.clone()),
                _ => Err(BackendError::Rejected("no such block".into())),
            };
            let mut then = self.then.lock().unwrap();
            if then.as_ref().is_some_and(|t| t.0 == read) {
                let (_, from, count, txid) = then.take().unwrap();
                replace(&mut blocks, from, count);
                blocks[from as usize].1.push(txid);
            }
            out
        }
    }

    const POINT: &str = "aa:0";
    const TX: &str = "aa";

    /// Looks until the search ends (found, or every block searched) and gives the last answer.
    async fn settle(funding: &Funding, chain: &FakeChain, id: u32, tip: u32) -> Option<u32> {
        for _ in 0..100 {
            let h = funding.height(chain, POINT, TX, id, tip).await.unwrap();
            if h.is_some() || matches!(funding.get(POINT), Some(Seen::Absent { .. })) {
                return h;
            }
        }
        panic!("the search never ended");
    }

    #[tokio::test]
    async fn the_block_the_id_names_is_read_once_while_the_chain_keeps_it() {
        let chain = FakeChain::with(110);
        chain.put(100, "other");
        chain.put(100, TX);
        let funding = Funding::default();
        let h = funding.height(&chain, POINT, TX, 100, 110).await.unwrap();
        assert_eq!(h, Some(100));
        assert_eq!(chain.reads(), 1, "only the id's block");
        let h = funding.height(&chain, POINT, TX, 100, 110).await.unwrap();
        assert_eq!(h, Some(100));
        assert_eq!(chain.reads(), 1, "the next look reads no block");
    }

    #[tokio::test]
    async fn a_funding_tx_a_reorganisation_moved_is_found_where_it_is_not_where_the_id_says() {
        // The soak's reorganisation: blocks 100-102 replaced by empty ones, the funding tx again in 103.
        let chain = FakeChain::with(102);
        chain.put(100, TX);
        let funding = Funding::default();
        assert_eq!(
            funding.height(&chain, POINT, TX, 100, 102).await.unwrap(),
            Some(100)
        );
        chain.reorg(100, 4);
        chain.put(103, TX);
        assert_eq!(chain.tip(), 103);
        let h = funding.height(&chain, POINT, TX, 100, 103).await.unwrap();
        assert_eq!(h, Some(103), "the id still names 100");
        assert_eq!(super::super::confirmations_at(103, 106), 4);
    }

    #[tokio::test]
    async fn a_funding_tx_out_of_the_chain_has_no_height_until_a_block_holds_it_again() {
        let chain = FakeChain::with(102);
        chain.put(100, TX);
        let funding = Funding::default();
        funding.height(&chain, POINT, TX, 100, 102).await.unwrap();
        chain.reorg(100, 3); // the funding tx is back in the mempool
        assert_eq!(
            settle(&funding, &chain, 100, 102).await,
            None,
            "not confirmed: never counted"
        );
        let searched = chain.reads();
        // A new block, still without it: only that block is read.
        chain.reorg(103, 1);
        assert_eq!(
            funding.height(&chain, POINT, TX, 100, 103).await.unwrap(),
            None
        );
        assert_eq!(chain.reads(), searched + 1, "only the new block");
        // Then a block holds it.
        chain.reorg(104, 1);
        chain.put(104, TX);
        assert_eq!(
            funding.height(&chain, POINT, TX, 100, 104).await.unwrap(),
            Some(104)
        );
    }

    #[tokio::test]
    async fn a_search_that_found_nothing_starts_again_when_its_last_block_is_replaced() {
        let chain = FakeChain::with(102);
        let funding = Funding::default();
        assert_eq!(settle(&funding, &chain, 100, 102).await, None);
        // A reorganisation puts the funding tx in 101, below the block the search ended at.
        chain.reorg(101, 2);
        chain.put(101, TX);
        assert_eq!(
            funding.height(&chain, POINT, TX, 100, 102).await.unwrap(),
            Some(101)
        );
    }

    #[tokio::test]
    async fn a_chain_shorter_than_the_id_is_searched_from_its_tip_down() {
        let chain = FakeChain::with(97);
        chain.put(96, TX);
        let funding = Funding::default();
        assert_eq!(
            funding.height(&chain, POINT, TX, 100, 97).await.unwrap(),
            Some(96)
        );
    }

    #[tokio::test]
    async fn a_reorganisation_during_a_search_leaves_no_false_absence() {
        // The id names 100 and no block holds the funding tx. Right after the search reads block 100,
        // a reorganisation replaces blocks 100-110 and puts the funding tx in the new block 100.
        let chain = FakeChain::with(110);
        *chain.then.lock().unwrap() = Some((1, 100, 11, TX.into()));
        let funding = Funding::default();
        let mut found = None;
        for _ in 0..30 {
            if let Ok(Some(h)) = funding.height(&chain, POINT, TX, 100, 110).await {
                found = Some(h);
                break;
            }
        }
        assert_eq!(found, Some(100), "the new block 100 is read");
    }

    #[tokio::test]
    async fn a_reorganisation_right_after_the_funding_tx_is_found_gives_no_height() {
        // The funding tx is in block 100. Right after the search reads that block, a reorganisation
        // replaces blocks 100-110, and the new block 100 holds another transaction.
        let chain = FakeChain::with(110);
        chain.put(100, TX);
        *chain.then.lock().unwrap() = Some((1, 100, 11, "other".into()));
        let funding = Funding::default();
        assert!(
            funding.height(&chain, POINT, TX, 100, 110).await.is_err(),
            "the chain changed during the look: no answer"
        );
        assert_eq!(
            settle(&funding, &chain, 100, 110).await,
            None,
            "out of the chain: no height"
        );
    }

    #[tokio::test]
    async fn a_block_read_on_a_branch_the_chain_left_again_gives_no_height() {
        // No block of the chain holds the funding tx. During one look the chain switches to a branch
        // whose block 100 holds it, long enough for the search to read that block, and back again
        // before the look checks its anchor: the anchor is unchanged, the block found is not.
        let chain = FakeChain::with(110);
        let main = chain.blocks.lock().unwrap().clone();
        let mut branch = main.clone();
        replace(&mut branch, 100, 11);
        branch[100].1.push(TX.into());
        // Call 1 reads the anchor, 2 and 3 read block 100, 4 reads the anchor again.
        *chain.switch.lock().unwrap() = vec![(2, branch), (4, main)];
        let funding = Funding::default();
        assert!(
            funding.height(&chain, POINT, TX, 100, 110).await.is_err(),
            "the block found left the chain during the look: no answer"
        );
        assert_eq!(
            settle(&funding, &chain, 100, 110).await,
            None,
            "no block of the chain holds it"
        );
    }

    #[tokio::test]
    async fn a_look_reads_a_few_blocks_and_the_next_goes_on_where_it_stopped() {
        // A funding tx 40 blocks below the block its id names: the 81st block the search reads.
        let chain = FakeChain::with(200);
        chain.put(60, TX);
        let funding = Funding::default();
        let mut found = None;
        for _ in 0..20 {
            let before = chain.reads();
            found = funding.height(&chain, POINT, TX, 100, 200).await.unwrap();
            assert!(
                chain.reads() - before <= BLOCKS_PER_LOOK,
                "a look reads at most {BLOCKS_PER_LOOK} blocks"
            );
            if found.is_some() {
                break;
            }
        }
        assert_eq!(found, Some(60));
        assert_eq!(chain.reads(), 81, "no block is read twice");
    }

    #[tokio::test]
    async fn a_search_under_way_starts_again_when_a_block_it_read_is_replaced() {
        let chain = FakeChain::with(200);
        let funding = Funding::default();
        assert_eq!(
            funding.height(&chain, POINT, TX, 100, 200).await.unwrap(),
            None
        );
        // That look read block 101; a reorganisation replaces it with one holding the funding tx.
        chain.reorg(101, 100);
        chain.put(101, TX);
        assert_eq!(settle(&funding, &chain, 100, 200).await, Some(101));
    }

    #[test]
    fn heights_are_searched_outwards_from_the_id() {
        assert_eq!(nearest_first(100, 98, 103)[..5], [100, 101, 99, 102, 98]);
        assert_eq!(nearest_first(100, 98, 103).len(), 6);
        assert_eq!(nearest_first(10, 1, 7), [7, 6, 5, 4, 3, 2, 1]);
    }

    #[test]
    fn a_raw_block_gives_its_transaction_ids_in_order() {
        use bitcoin::blockdata::block::{Header, Version};
        use bitcoin::hashes::Hash;
        use bitcoin::{Amount, Block, BlockHash, CompactTarget, Transaction, TxMerkleNode, TxOut};
        let tx = |value: u64| Transaction {
            version: bitcoin::transaction::Version::TWO,
            lock_time: bitcoin::absolute::LockTime::ZERO,
            input: Vec::new(),
            output: vec![TxOut {
                value: Amount::from_sat(value),
                script_pubkey: bitcoin::ScriptBuf::new(),
            }],
        };
        let block = Block {
            header: Header {
                version: Version::TWO,
                prev_blockhash: BlockHash::all_zeros(),
                merkle_root: TxMerkleNode::all_zeros(),
                time: 0,
                bits: CompactTarget::from_consensus(0x207f_ffff),
                nonce: 0,
            },
            txdata: vec![tx(1), tx(2)],
        };
        let raw = bitcoin::consensus::serialize(&block);
        let ids = block_txids(&raw).unwrap();
        assert_eq!(
            ids,
            vec![
                tx(1).compute_txid().to_string(),
                tx(2).compute_txid().to_string()
            ]
        );
        assert!(block_txids(&raw[..40]).is_err());
    }
}
