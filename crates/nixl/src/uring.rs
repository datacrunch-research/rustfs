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

//! Staging chunks as io_uring read targets, so a storage reader can read
//! from disk straight into the registered memory an RDMA write sends from.
//! The unsafe trait impl lives here, next to the staging buffer whose
//! ownership it relies on.

#![allow(unsafe_code)]

use rustfs_uring::ReadTarget;

use crate::StagingChunk;

/// A staging chunk as the destination of an io_uring read
/// (`rustfs_uring::OwnedUringDriver::read_at_into`): the read fills the
/// chunk's unused region from its start. The driver hands the chunk back
/// after the read's final completion; call [`StagingChunk::advance`] with
/// the bytes that belong to the chunk's content.
pub struct ChunkReadTarget(pub StagingChunk);

// SAFETY: a staging chunk is one fixed slice of the server's registered
// staging buffer, owned by the chunk alone from `reserve` until it is
// dropped (which hands it back to the pool). The buffer is an anonymous
// mapping that lives as long as the server, which the chunk keeps alive, so
// the memory stays valid and never moves; and nothing else reads or writes
// the slice while the driver holds the chunk inside this target.
unsafe impl ReadTarget for ChunkReadTarget {
    fn as_mut_ptr(&mut self) -> *mut u8 {
        // The spare region always lies inside the buffer; an empty one has
        // capacity 0, which the driver refuses before any read.
        self.0.spare_mut().map_or(std::ptr::null_mut(), <[u8]>::as_mut_ptr)
    }

    fn capacity(&self) -> usize {
        self.0.capacity() - self.0.len()
    }
}
