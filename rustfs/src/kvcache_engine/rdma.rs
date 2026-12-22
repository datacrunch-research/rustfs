// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Moving entry data over RDMA (NIXL) between the owner and the client.
//!
//! The owner always initiates: it pushes a read entry into the client's
//! buffer with RDMA writes, several staging chunks at a time, and pulls a
//! written value from the client's buffer with RDMA reads, in staging-chunk
//! pieces at increasing offsets, so data crosses the network once even when
//! another node received the request. A batch moves each key at its own
//! offset of the one buffer the client registered for the request.
//!
//! A whole stored value is read from its segment file with io_uring straight
//! into the staging chunks the RDMA writes send from, so the value is never
//! copied and the disk reads, checksums and RDMA writes of its chunks
//! overlap. Without io_uring (refused by the kernel or turned off with
//! `RUSTFS_KV_CACHE_URING_READ=false`) values are read through the store.

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use crc_fast::CrcAlgorithm;
use futures::StreamExt;
use rustfs_bucket_engine::{EngineError, EngineResult, RdmaTransfer};
use rustfs_kvcache::{BLOCK_SIZE, KvStore, ValueLocation};
use rustfs_nixl::{ChunkReadTarget, NixlServer, RdmaToken, StagingChunk};
use rustfs_uring::UringDriver;
use tracing::warn;

use super::{LOG_COMPONENT_APP, LOG_SUBSYSTEM_KV_CACHE};
use crate::bucket_engine::rdma::{server, token};

/// Turns the io_uring read path off (`false`); on by default.
const ENV_KV_CACHE_URING_READ: &str = "RUSTFS_KV_CACHE_URING_READ";
const EVENT_KV_CACHE_URING: &str = "kv_cache_uring";

/// Submission queue depth of the kv-cache read driver.
const URING_ENTRIES: u32 = 256;

/// The io_uring driver kv-cache reads use, started on first use. `None` when
/// it is turned off or the kernel refuses io_uring; values are then read
/// through the store.
fn uring() -> Option<&'static UringDriver> {
    static DRIVER: OnceLock<Option<UringDriver>> = OnceLock::new();
    DRIVER
        .get_or_init(|| {
            if !rustfs_utils::get_env_bool(ENV_KV_CACHE_URING_READ, true) {
                return None;
            }
            match UringDriver::probe_and_start(URING_ENTRIES) {
                Ok(driver) => Some(driver),
                Err(err) => {
                    warn!(
                        event = EVENT_KV_CACHE_URING,
                        component = LOG_COMPONENT_APP,
                        subsystem = LOG_SUBSYSTEM_KV_CACHE,
                        result = "unavailable",
                        error = %err,
                        "KV cache reads fall back to the blocking store path"
                    );
                    None
                }
            }
        })
        .as_ref()
}

/// How long to wait for a free staging chunk before giving up.
const STAGING_TIMEOUT: Duration = Duration::from_secs(30);

/// Staging chunks one read keeps in flight, so copying the next chunk and
/// the RDMA writes of earlier ones overlap instead of running one by one.
const PUSH_CHUNKS_IN_FLIGHT: usize = 4;

/// RDMA reads one write keeps in flight while it pulls a value from the
/// client into its reserved staging chunks.
const PULL_CHUNKS_IN_FLIGHT: usize = 4;

fn transport_error(err: impl std::fmt::Display) -> EngineError {
    EngineError::Unavailable(format!("RDMA transfer failed: {err}"))
}

/// The client side of one request: the server's NIXL service and the
/// client's parsed buffer token.
pub(super) struct Client {
    server: Arc<NixlServer>,
    token: RdmaToken,
}

impl Client {
    pub(super) fn new(transfer: &RdmaTransfer) -> EngineResult<Self> {
        Ok(Self {
            server: server().ok_or_else(|| EngineError::Unavailable("RDMA is not running".to_owned()))?,
            token: token(transfer).map_err(EngineError::InvalidRequest)?,
        })
    }

    /// Size of the client's registered buffer.
    pub(super) fn buffer_len(&self) -> u64 {
        self.token.buffer_len
    }

    /// Refuses `[offset, offset + len)` unless it lies inside the client's buffer.
    fn check_window(&self, offset: u64, len: u64) -> EngineResult<()> {
        match offset.checked_add(len) {
            Some(end) if end <= self.token.buffer_len => Ok(()),
            _ => Err(EngineError::InvalidRequest(format!(
                "{len} bytes at offset {offset} do not fit the client buffer of {} bytes",
                self.token.buffer_len
            ))),
        }
    }

    /// Writes `value` at `offset` of the client's buffer; returns the bytes moved.
    pub(super) async fn push(&self, key: &str, offset: u64, value: &[u8]) -> EngineResult<u64> {
        self.check_window(offset, value.len() as u64)?;
        let chunk_bytes = self.server.chunk_bytes().max(1);
        let (server, token) = (&self.server, &self.token);
        // Each write holds one staging chunk and never waits for another, so
        // reads that compete for the pool cannot deadlock each other.
        // The stream yields chunk offsets, not slices: a closure taking a borrowed
        // slice makes the future fail the `Send` check of the engine trait.
        let mut writes = futures::stream::iter((0..value.len()).step_by(chunk_bytes).map(|start| async move {
            let piece = &value[start..value.len().min(start + chunk_bytes)];
            let mut chunk = server.reserve(STAGING_TIMEOUT).await.map_err(transport_error)?;
            chunk.append(piece).map_err(transport_error)?;
            let (written, _chunk) = server
                .write_to_client_owned(key, token, offset + start as u64, chunk)
                .await
                .map_err(transport_error)?;
            Ok::<u64, EngineError>(written)
        }))
        .buffer_unordered(PUSH_CHUNKS_IN_FLIGHT);
        let mut moved = 0u64;
        while let Some(written) = writes.next().await {
            moved += written?;
        }
        Ok(moved)
    }

    /// Reads a stored value from its segment file with io_uring straight into
    /// staging chunks and writes each chunk to `offset` of the client's
    /// buffer as soon as it is read, several chunks in flight. Every chunk is
    /// checksummed as it arrives and the checksums are combined at the end:
    /// a value that fails its checksum is discarded from the store and
    /// reported as missing, and the client must ignore what landed in its
    /// buffer. `Ok(None)` when io_uring is not available; the caller then
    /// reads through the store.
    pub(super) async fn push_stored(
        &self,
        store: &KvStore,
        key: &str,
        offset: u64,
        location: &ValueLocation,
        direct_io: bool,
    ) -> EngineResult<Option<u64>> {
        let chunk_bytes = self.server.chunk_bytes().max(1);
        // O_DIRECT reads need block-aligned chunks; any other chunk size reads
        // through the store.
        let Some(driver) = uring().filter(|_| !direct_io || chunk_bytes.is_multiple_of(BLOCK_SIZE)) else {
            return Ok(None);
        };
        self.check_window(offset, location.info.value_len)?;
        let len = usize::try_from(location.info.value_len).map_err(|_| EngineError::InvalidRequest("value length".to_owned()))?;
        let align = if direct_io { BLOCK_SIZE } else { 1 };
        let (server, token, file, value_offset) = (&self.server, &self.token, location.file(), location.value_offset());
        let mut pieces = futures::stream::iter((0..len).step_by(chunk_bytes).map(|start| async move {
            let piece = chunk_bytes.min(len - start);
            let chunk = server.reserve(STAGING_TIMEOUT).await.map_err(transport_error)?;
            let (ChunkReadTarget(mut chunk), read) = driver
                .read_at_into(Arc::clone(file), value_offset + start as u64, piece, align, ChunkReadTarget(chunk))
                .await
                .map_err(|err| {
                    // A failed drive goes down and the key reads as a miss.
                    if store.drive_failed(location.info.drive, &err, super::now_ms()) {
                        EngineError::NotFound
                    } else {
                        EngineError::Unavailable(format!("kv-cache read failed: {err}"))
                    }
                })?;
            if read < piece {
                return Err(EngineError::Unavailable("kv-cache segment ends before the value it indexes".to_owned()));
            }
            // A direct read fills the block padding after the value too; only
            // the value's bytes are staged.
            chunk.advance(piece).map_err(transport_error)?;
            let crc = crc_fast::checksum(CrcAlgorithm::Crc32Iscsi, chunk.staged().map_err(transport_error)?);
            let (written, _chunk) = server
                .write_to_client_owned(key, token, offset + start as u64, chunk)
                .await
                .map_err(transport_error)?;
            Ok::<_, EngineError>((start, piece, crc, written))
        }))
        .buffer_unordered(PUSH_CHUNKS_IN_FLIGHT);
        let mut done = Vec::with_capacity(len.div_ceil(chunk_bytes));
        while let Some(piece) = pieces.next().await {
            done.push(piece?);
        }
        done.sort_unstable_by_key(|(start, ..)| *start);
        let mut crc = crc_fast::checksum(CrcAlgorithm::Crc32Iscsi, &[]);
        let mut moved = 0u64;
        for (_, piece, piece_crc, written) in done {
            crc = crc_fast::checksum_combine(CrcAlgorithm::Crc32Iscsi, crc, piece_crc, piece as u64);
            moved += written;
        }
        if crc as u32 != location.info.value_crc {
            store.discard_corrupt(key, location);
            return Err(EngineError::NotFound);
        }
        Ok(Some(moved))
    }

    /// Reads `len` bytes at `offset` of the client's buffer (a value to
    /// store) into staging chunks, several RDMA reads in flight, and
    /// zero-pads the last chunk to the next block, so the chunks can be
    /// written to a segment as they are (`EntryValue::Pieces`) instead of
    /// being copied into one buffer. Returns the chunks in order and the
    /// value's CRC32C. All the chunks are reserved at once, so writes that
    /// compete for the pool never hold some while waiting for the rest.
    /// `Ok(None)` when the chunks cannot be written as they are (a chunk
    /// size that is not a multiple of the block, or a value larger than the
    /// pool); the caller then pulls into one buffer.
    pub(super) async fn pull_chunks(&self, key: &str, offset: u64, len: u64) -> EngineResult<Option<(Vec<StagingChunk>, u32)>> {
        let chunk_bytes = self.server.chunk_bytes().max(1);
        let value_len = usize::try_from(len).map_err(|_| EngineError::InvalidRequest("value length".to_owned()))?;
        let count = value_len.div_ceil(chunk_bytes);
        if !chunk_bytes.is_multiple_of(BLOCK_SIZE) || count > self.server.total_chunks() {
            return Ok(None);
        }
        self.check_window(offset, len)?;
        let chunks = self
            .server
            .reserve_many(count, STAGING_TIMEOUT)
            .await
            .map_err(transport_error)?;
        let (server, token) = (&self.server, &self.token);
        let mut reads = futures::stream::iter(chunks.into_iter().enumerate().map(|(index, chunk)| async move {
            let start = index * chunk_bytes;
            let piece = chunk_bytes.min(value_len - start);
            let mut chunk = server
                .read_from_client_owned(key, token, offset + start as u64, piece, chunk)
                .await
                .map_err(transport_error)?;
            let crc = crc_fast::checksum(CrcAlgorithm::Crc32Iscsi, chunk.staged().map_err(transport_error)?);
            // The block padding after the value must be zeros on disk.
            let padding = piece.next_multiple_of(BLOCK_SIZE) - piece;
            if padding > 0 {
                chunk.spare_mut().map_err(transport_error)?[..padding].fill(0);
                chunk.advance(padding).map_err(transport_error)?;
            }
            Ok::<_, EngineError>((start, piece, crc, chunk))
        }))
        .buffer_unordered(PULL_CHUNKS_IN_FLIGHT);
        let mut done = Vec::with_capacity(count);
        while let Some(read) = reads.next().await {
            done.push(read?);
        }
        done.sort_unstable_by_key(|(start, ..)| *start);
        let mut crc = crc_fast::checksum(CrcAlgorithm::Crc32Iscsi, &[]);
        let mut chunks = Vec::with_capacity(count);
        for (_, piece, piece_crc, chunk) in done {
            crc = crc_fast::checksum_combine(CrcAlgorithm::Crc32Iscsi, crc, piece_crc, piece as u64);
            chunks.push(chunk);
        }
        Ok(Some((chunks, crc as u32)))
    }

    /// Reads `len` bytes at `offset` of the client's buffer (a value to store).
    pub(super) async fn pull(&self, key: &str, offset: u64, len: u64) -> EngineResult<Vec<u8>> {
        self.check_window(offset, len)?;
        let len = usize::try_from(len).map_err(|_| EngineError::InvalidRequest("value length".to_owned()))?;
        let chunk_bytes = self.server.chunk_bytes().max(1);
        let mut value = Vec::with_capacity(len);
        while value.len() < len {
            let piece = chunk_bytes.min(len - value.len());
            let chunk = self.server.reserve(STAGING_TIMEOUT).await.map_err(transport_error)?;
            let chunk = self
                .server
                .read_from_client_owned(key, &self.token, offset + value.len() as u64, piece, chunk)
                .await
                .map_err(transport_error)?;
            value.extend_from_slice(chunk.staged().map_err(transport_error)?);
        }
        Ok(value)
    }
}

/// Writes `value` into the client's buffer; returns the bytes moved.
pub(super) async fn push(key: &str, transfer: &RdmaTransfer, value: &[u8]) -> EngineResult<u64> {
    Client::new(transfer)?.push(key, 0, value).await
}
