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

//! Batch operations of the `kv-cache` engine: the client-facing custom
//! operations (`prefix-query`, `batch-read`, `batch-write`) and the
//! per-owner messages they fan out as. Keys of one request are grouped by
//! owner and every owner is asked once, in parallel.
//!
//! Values travel inline in the request and response bodies, or, when the
//! request carries NIXL headers, over RDMA: the client registers one buffer
//! for the request and gives every key its place in it (a [`Slot`] for a
//! read, an `offset` for a written item). Each owner then moves its keys'
//! values directly to or from that buffer, also for keys a peer forwarded.

use bytes::{Bytes, BytesMut};
use rustfs_bucket_engine::{EngineError, EngineResult};
use serde::{Deserialize, Serialize};

pub(crate) const PREFIX_QUERY: &str = "prefix-query";
pub(crate) const BATCH_READ: &str = "batch-read";
pub(crate) const BATCH_WRITE: &str = "batch-write";
pub(crate) const PLACEMENT_VIEW: &str = "placement-view";

/// How owners are chosen, so clients can route keys to owners themselves:
/// xxh3-64 rendezvous hashing over every (node, drive) target of the view
/// (`rustfs_bucket_engine::TargetId::score`).
pub(crate) const PLACEMENT_HASH: &str = "xxh3-64-rendezvous-v1";

pub(crate) const PEER_CONTAINS: &str = "peer-contains";
pub(crate) const PEER_GET_BATCH: &str = "peer-get-batch";
pub(crate) const PEER_PUT_BATCH: &str = "peer-put-batch";
#[cfg(all(feature = "nixl", target_os = "linux"))]
pub(crate) const PEER_GET_BATCH_RDMA: &str = "peer-get-batch-rdma";
#[cfg(all(feature = "nixl", target_os = "linux"))]
pub(crate) const PEER_PUT_BATCH_RDMA: &str = "peer-put-batch-rdma";

/// Most keys in one query or read request.
pub(crate) const MAX_BATCH_KEYS: usize = 4096;
/// Request body limits the framework enforces before the engine runs.
pub(crate) const MAX_KEYS_REQUEST_BYTES: u64 = 1 << 20;
/// Inline batch writes are for small entries: the S3 layer caps every
/// custom-route request body at 1 MiB (shared with admin routes). Bulk
/// writes use single-key PUT or, with NIXL, carry buffer descriptors only.
pub(crate) const MAX_WRITE_REQUEST_BYTES: u64 = 1 << 20;
pub(crate) const MAX_VIEW_REQUEST_BYTES: u64 = 1024;
/// Largest batch-read response; a client asks for more in several requests.
pub(crate) const MAX_READ_RESPONSE_BYTES: u64 = 1 << 30;

/// Where one key's value lands in the client's registered buffer, for a
/// `batch-read` over RDMA: `capacity` bytes from `offset`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Slot {
    pub offset: u64,
    pub capacity: u64,
}

/// `prefix-query` and `batch-read` request: keys in prefix order.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct KeysRequest {
    pub keys: Vec<String>,
    /// Placement view version the client routed with; a request with an
    /// older view is refused so the client refreshes it.
    #[serde(default)]
    pub view: Option<u64>,
    /// One slot per key when a `batch-read` moves values over RDMA.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub slots: Vec<Slot>,
}

impl KeysRequest {
    pub(crate) fn validate(&self) -> EngineResult<()> {
        if self.keys.len() > MAX_BATCH_KEYS {
            return Err(EngineError::InvalidRequest(format!(
                "{} keys in one request; the limit is {MAX_BATCH_KEYS}",
                self.keys.len()
            )));
        }
        Ok(())
    }
}

/// Checks the slots of an RDMA `batch-read`: one per key, each inside the
/// client's buffer of `buffer_len` bytes.
#[cfg_attr(not(all(feature = "nixl", target_os = "linux")), cfg(test))]
pub(crate) fn check_slots(keys: usize, slots: &[Slot], buffer_len: u64) -> EngineResult<()> {
    if slots.len() != keys {
        return Err(EngineError::InvalidRequest(format!(
            "an RDMA batch-read needs one slot per key: {keys} keys, {} slots",
            slots.len()
        )));
    }
    for (index, slot) in slots.iter().enumerate() {
        if slot.offset.checked_add(slot.capacity).is_none_or(|end| end > buffer_len) {
            return Err(EngineError::InvalidRequest(format!(
                "slot {index} ({} bytes at offset {}) does not fit the client buffer of {buffer_len} bytes",
                slot.capacity, slot.offset
            )));
        }
    }
    Ok(())
}

/// Checks the items of an RDMA `batch-write`: each has an offset, a size of
/// at most `max_value` bytes, and lies inside the client's buffer.
#[cfg_attr(not(all(feature = "nixl", target_os = "linux")), cfg(test))]
pub(crate) fn check_write_offsets(items: &[WriteItem], buffer_len: u64, max_value: u64) -> EngineResult<()> {
    if items.len() > MAX_BATCH_KEYS {
        return Err(EngineError::InvalidRequest(format!(
            "{} items in one request; the limit is {MAX_BATCH_KEYS}",
            items.len()
        )));
    }
    for item in items {
        let Some(offset) = item.offset else {
            return Err(EngineError::InvalidRequest(format!(
                "item {} has no offset in the client buffer",
                item.key
            )));
        };
        if item.size > max_value {
            return Err(EngineError::InvalidRequest(format!(
                "item {} of {} bytes exceeds the {max_value}-byte limit",
                item.key, item.size
            )));
        }
        if offset.checked_add(item.size).is_none_or(|end| end > buffer_len) {
            return Err(EngineError::InvalidRequest(format!(
                "item {} ({} bytes at offset {offset}) does not fit the client buffer of {buffer_len} bytes",
                item.key, item.size
            )));
        }
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PrefixQueryReply {
    /// Number of leading keys stored.
    pub hits: usize,
    /// Whether each requested key is stored, in request order, so a client
    /// can also check keys that do not form one prefix (group ends, sidecar
    /// state) in a single request.
    pub present: Vec<bool>,
}

/// `batch-read` response header (followed by the values of the hits,
/// concatenated in key order) and owner reply to `peer-get-batch`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ValuesHeader {
    /// Size of each requested key's value, or `null` for a miss.
    pub sizes: Vec<Option<u64>>,
    /// Over RDMA: an RDMA write of some missed key may still land in the
    /// client's buffer (it timed out, or its owner did not answer), so the
    /// client must not reuse that buffer until the transfer is known to have
    /// ended. The hits are complete. Sent only when set.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub pending: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WriteItem {
    pub key: String,
    pub size: u64,
    /// Where the value starts in the client's registered buffer, when the
    /// `batch-write` moves values over RDMA.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offset: Option<u64>,
}

/// `batch-write` request header (followed by the values, concatenated in
/// item order) and the owner message `peer-put-batch`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WriteHeader {
    pub items: Vec<WriteItem>,
    #[serde(default)]
    pub view: Option<u64>,
}

/// `placement-view` reply: everything a client needs to route keys.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PlacementReply {
    pub version: u64,
    pub hash: String,
    pub replicas: u8,
    pub nodes: Vec<rustfs_bucket_engine::NodeTargets>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", tag = "result", content = "message")]
pub(crate) enum WriteResult {
    Written,
    /// Already stored; nothing was written.
    Exists,
    /// The owner's drive is full; the client skips this entry.
    CacheFull,
    /// The owner could not be reached or failed; the entry is not stored.
    Error(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WriteReply {
    pub results: Vec<WriteResult>,
}

/// Per-owner key lookups: keys and the placement view they were routed by.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PeerKeys {
    pub keys: Vec<String>,
    pub view: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ContainsReply {
    pub present: Vec<bool>,
}

/// Per-owner batch write: items, values and the routing view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PeerWrite {
    pub items: Vec<WriteItem>,
    pub view: u64,
}

/// Per-owner RDMA batch read: the owner pushes each key's value into its
/// slot of the client's buffer.
#[cfg(all(feature = "nixl", target_os = "linux"))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PeerRdmaKeys {
    pub keys: Vec<String>,
    pub slots: Vec<Slot>,
    pub view: u64,
    pub agent: String,
    pub metadata: String,
    pub buffer: String,
}

/// Per-owner RDMA batch write: the owner pulls each item from its offset
/// of the client's buffer.
#[cfg(all(feature = "nixl", target_os = "linux"))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PeerRdmaWrite {
    pub items: Vec<WriteItem>,
    pub view: u64,
    pub agent: String,
    pub metadata: String,
    pub buffer: String,
}

/// Splits concatenated values into one slice per item (zero copy),
/// checking that the sizes cover the payload exactly.
pub(crate) fn split_values(items: &[WriteItem], payload: &Bytes) -> EngineResult<Vec<Bytes>> {
    let mut values = Vec::with_capacity(items.len());
    let mut at = 0usize;
    for item in items {
        let size = usize::try_from(item.size).map_err(|_| EngineError::InvalidRequest("value size".to_owned()))?;
        let end = at
            .checked_add(size)
            .filter(|end| *end <= payload.len())
            .ok_or_else(|| EngineError::InvalidRequest(format!("value of {} is shorter than its size", item.key)))?;
        values.push(payload.slice(at..end));
        at = end;
    }
    if at != payload.len() {
        return Err(EngineError::InvalidRequest(format!("{} bytes after the last value", payload.len() - at)));
    }
    Ok(values)
}

/// Joins read values into a header of sizes and the concatenated payload.
pub(crate) fn join_values(values: &[Option<Bytes>]) -> (ValuesHeader, Bytes) {
    let total: usize = values.iter().flatten().map(Bytes::len).sum();
    let mut payload = BytesMut::with_capacity(total);
    for value in values.iter().flatten() {
        payload.extend_from_slice(value);
    }
    let header = ValuesHeader {
        sizes: values
            .iter()
            .map(|value| value.as_ref().map(|value| value.len() as u64))
            .collect(),
        pending: false,
    };
    (header, payload.freeze())
}

/// Splits a values payload back into one optional value per key.
pub(crate) fn unjoin_values(header: &ValuesHeader, payload: &Bytes) -> EngineResult<Vec<Option<Bytes>>> {
    let mut values = Vec::with_capacity(header.sizes.len());
    let mut at = 0usize;
    for size in &header.sizes {
        match size {
            None => values.push(None),
            Some(size) => {
                let size = usize::try_from(*size).map_err(|_| EngineError::InvalidRequest("value size".to_owned()))?;
                let end = at
                    .checked_add(size)
                    .filter(|end| *end <= payload.len())
                    .ok_or_else(|| EngineError::InvalidRequest("values are shorter than their sizes".to_owned()))?;
                values.push(Some(payload.slice(at..end)));
                at = end;
            }
        }
    }
    if at != payload.len() {
        return Err(EngineError::InvalidRequest("bytes after the last value".to_owned()));
    }
    Ok(values)
}

/// Number of leading `true`s.
pub(crate) fn longest_prefix(present: &[bool]) -> usize {
    present.iter().take_while(|present| **present).count()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(key: &str, size: u64) -> WriteItem {
        WriteItem {
            key: key.to_owned(),
            size,
            offset: None,
        }
    }

    #[test]
    fn values_split_exactly_by_their_sizes() {
        let payload = Bytes::from_static(b"aaabbbbc");
        let values = split_values(&[item("a", 3), item("b", 4), item("c", 1)], &payload).expect("split");
        assert_eq!(values, [&b"aaa"[..], &b"bbbb"[..], &b"c"[..]]);

        assert!(split_values(&[item("a", 3), item("b", 9)], &payload).is_err(), "short payload");
        assert!(split_values(&[item("a", 3)], &payload).is_err(), "trailing bytes");
        assert!(split_values(&[item("a", u64::MAX)], &payload).is_err());
    }

    #[test]
    fn read_values_round_trip_with_misses() {
        let values = vec![
            Some(Bytes::from_static(b"one")),
            None,
            Some(Bytes::new()),
            Some(Bytes::from_static(b"3")),
        ];
        let (header, payload) = join_values(&values);
        assert_eq!(header.sizes, [Some(3), None, Some(0), Some(1)]);
        assert_eq!(unjoin_values(&header, &payload).expect("unjoin"), values);

        let short = ValuesHeader {
            sizes: vec![Some(10)],
            pending: false,
        };
        assert!(unjoin_values(&short, &payload).is_err());
    }

    #[test]
    fn values_header_sends_pending_only_when_set() {
        let settled = ValuesHeader {
            sizes: vec![Some(3), None],
            pending: false,
        };
        // Replies without a pending transfer stay what older clients parse.
        assert_eq!(serde_json::to_string(&settled).expect("encode"), r#"{"sizes":[3,null]}"#);
        let pending = ValuesHeader {
            pending: true,
            ..settled.clone()
        };
        let encoded = serde_json::to_string(&pending).expect("encode");
        assert_eq!(encoded, r#"{"sizes":[3,null],"pending":true}"#);
        assert_eq!(serde_json::from_str::<ValuesHeader>(&encoded).expect("decode"), pending);
        assert_eq!(serde_json::from_str::<ValuesHeader>(r#"{"sizes":[3,null]}"#).expect("decode"), settled);
    }

    #[test]
    fn rdma_read_slots_must_match_the_keys_and_fit_the_client_buffer() {
        let slot = |offset, capacity| Slot { offset, capacity };
        assert!(check_slots(2, &[slot(0, 10), slot(10, 6)], 16).is_ok());
        assert!(check_slots(2, &[slot(0, 10)], 16).is_err(), "one slot per key");
        assert!(check_slots(1, &[slot(10, 7)], 16).is_err(), "past the end of the buffer");
        assert!(check_slots(1, &[slot(u64::MAX, 2)], u64::MAX).is_err(), "offset overflow");
        assert!(check_slots(0, &[], 16).is_ok());
    }

    #[test]
    fn rdma_write_items_need_an_offset_inside_the_client_buffer() {
        let at = |key: &str, size, offset| WriteItem {
            key: key.to_owned(),
            size,
            offset: Some(offset),
        };
        assert!(check_write_offsets(&[at("a", 10, 0), at("b", 6, 10)], 16, 64).is_ok());
        assert!(check_write_offsets(&[item("a", 10)], 16, 64).is_err(), "no offset");
        assert!(check_write_offsets(&[at("a", 10, 7)], 16, 64).is_err(), "past the end of the buffer");
        assert!(check_write_offsets(&[at("a", 10, 0)], 16, 8).is_err(), "over the value limit");
        assert!(check_write_offsets(&[at("a", 2, u64::MAX)], u64::MAX, 64).is_err(), "offset overflow");
        let too_many: Vec<WriteItem> = (0..=MAX_BATCH_KEYS).map(|i| at(&i.to_string(), 0, 0)).collect();
        assert!(check_write_offsets(&too_many, 16, 64).is_err());
    }

    #[test]
    fn rdma_fields_are_optional_on_the_wire() {
        let inline: KeysRequest = serde_json::from_value(serde_json::json!({"keys": ["a"]})).expect("json");
        assert!(inline.slots.is_empty());
        let rdma: KeysRequest = serde_json::from_value(serde_json::json!({
            "keys": ["a"],
            "slots": [{"offset": 4096, "capacity": 28311552}],
        }))
        .expect("json");
        assert_eq!(
            rdma.slots,
            [Slot {
                offset: 4096,
                capacity: 28_311_552
            }]
        );
        assert!(serde_json::from_value::<Slot>(serde_json::json!({"offset": 0, "capacity": 1, "x": 2})).is_err());
        // Inline items keep their old wire shape.
        assert_eq!(
            serde_json::to_value(item("a", 3)).expect("json"),
            serde_json::json!({"key": "a", "size": 3})
        );
    }

    #[test]
    fn prefix_stops_at_the_first_miss_and_requests_are_bounded() {
        assert_eq!(longest_prefix(&[true, true, false, true]), 2);
        assert_eq!(longest_prefix(&[]), 0);
        let too_many = KeysRequest {
            keys: vec!["k".to_owned(); MAX_BATCH_KEYS + 1],
            view: None,
            slots: Vec::new(),
        };
        assert!(too_many.validate().is_err());
        assert_eq!(
            serde_json::to_value(WriteResult::Error("down".to_owned())).expect("json"),
            serde_json::json!({"result": "error", "message": "down"})
        );
        assert_eq!(
            serde_json::to_value(WriteResult::CacheFull).expect("json"),
            serde_json::json!({"result": "cache-full"})
        );
    }
}
