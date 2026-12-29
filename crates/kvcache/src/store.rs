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

//! The per-node store: one writer per drive, an in-memory index of every
//! entry this node holds, rebuilt from segment files at open.

use std::cmp::Ordering as CmpOrdering;
use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use parking_lot::{Mutex, RwLock};

use crate::aligned::AlignedBuf;
use crate::capacity::{CapacityPolicy, FsStats};
use crate::error::{KvError, KvResult};
use crate::format::{check_key, entry_footprint};
use crate::segment::{EntryValue, SegmentFile, SegmentId, SegmentWriter, WriterOptions, scan_segment, segment_file_name};

const INDEX_SHARDS: usize = 64;
const SEGMENT_SUFFIX: &str = ".seg";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoreOptions {
    pub segment_bytes: u64,
    pub direct_io: bool,
    pub sync_on_seal: bool,
}

impl StoreOptions {
    fn writer(&self) -> WriterOptions {
        WriterOptions {
            segment_bytes: self.segment_bytes,
            direct_io: self.direct_io,
            sync_on_seal: self.sync_on_seal,
        }
    }
}

struct LruCandidate {
    order: (u64, SegmentId, u64),
    key: String,
    location: Location,
}

impl PartialEq for LruCandidate {
    fn eq(&self, other: &Self) -> bool {
        self.order == other.order
    }
}

impl Eq for LruCandidate {}

impl PartialOrd for LruCandidate {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

impl Ord for LruCandidate {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        self.order.cmp(&other.order)
    }
}

/// Where an entry lives. Holding it keeps the segment file open.
#[derive(Debug, Clone)]
struct Location {
    drive: u16,
    segment: Arc<SegmentFile>,
    offset: u64,
    value_len: u64,
    value_crc: u32,
    write_time_ms: u64,
    /// When the value was last read (unix ms), shared by every copy of this
    /// location; seeded with the write time. Only reads of the value move
    /// it, so eviction follows reads rather than existence checks.
    last_access_ms: Arc<AtomicU64>,
}

/// Reads refresh an entry's last access at most this often, so a hot entry
/// costs one atomic load per read and one store per interval.
const ACCESS_REFRESH_MS: u64 = 1_000;

/// Entries one eviction pass evicts at most per drive, which bounds the hole
/// punches (and their short exclusive holds on segment files) per pass.
pub const MAX_EVICTIONS_PER_DRIVE_PASS: usize = 256;

/// A segment written or read this recently is hot: punching it can stall
/// its readers (a punch waits for the reads in flight on the file, and new
/// reads of the file wait for the punch), so its punches are paced.
const HOT_SEGMENT_MS: u64 = 5_000;

/// Punches one pass makes at most in a hot segment, unless the drive is
/// above its emergency watermark; the rest of its ranges wait for later
/// passes. Measured harmless: 16 punches a second into the files 16 readers
/// of 27 MiB entries were using left read latency unchanged.
const MAX_PUNCHES_PER_HOT_SEGMENT: usize = 8;

/// Written and removed by a drive probe.
const PROBE_FILE: &str = ".probe";

/// Prefix of the marker a down drive leaves on the node's other drives
/// (`.drive-down-<drive>`): if the drive comes back after a restart, its
/// entries are discarded at open, since deletes and writes made while it
/// was down never reached it.
const DOWN_MARKER_PREFIX: &str = ".drive-down-";

fn down_marker(drive: u16) -> String {
    format!("{DOWN_MARKER_PREFIX}{drive}")
}

/// Removes the segment files in `dir`; returns the highest id removed. A
/// missing directory (a new drive) holds none.
fn remove_segment_files(dir: &Path) -> std::io::Result<Option<SegmentId>> {
    let mut highest = None;
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err),
    };
    for entry in entries {
        let entry = entry?;
        if let Some(id) = parse_segment_id(&entry.file_name().to_string_lossy()) {
            std::fs::remove_file(entry.path())?;
            highest = highest.max(Some(id));
        }
    }
    Ok(highest)
}

/// How long a down drive waits before the next probe (see
/// [`KvStore::reprobe_down_drives`]).
pub const DRIVE_REPROBE_MS: u64 = 30_000;

/// Whether an I/O error means the drive itself failed (the device is gone or
/// erroring, or its filesystem shut down or went read-only), rather than
/// something about one file or request.
pub fn is_drive_failure(err: &std::io::Error) -> bool {
    let Some(code) = err.raw_os_error() else {
        return false;
    };
    // ext4 and XFS report on-disk corruption as EUCLEAN.
    #[cfg(target_os = "linux")]
    if code == libc::EUCLEAN {
        return true;
    }
    matches!(code, libc::EIO | libc::ENXIO | libc::ENODEV | libc::EROFS)
}

fn kv_is_drive_failure(err: &KvError) -> bool {
    matches!(err, KvError::Io(err) if is_drive_failure(err))
}

/// A range to free: `(offset, len, deletes)`, where `deletes` counts the
/// deleted (rather than evicted) entries in it.
type FreeRange = (u64, u64, u32);

/// Sorts ranges and joins the ones that touch, so neighbouring entries are
/// freed with one punch.
fn merge_ranges(mut ranges: Vec<FreeRange>) -> Vec<FreeRange> {
    ranges.sort_unstable();
    let mut merged: Vec<FreeRange> = Vec::with_capacity(ranges.len());
    for (offset, len, deletes) in ranges {
        match merged.last_mut() {
            Some((start, run, count)) if *start + *run == offset => {
                *run += len;
                *count += deletes;
            }
            _ => merged.push((offset, len, deletes)),
        }
    }
    merged
}

impl Location {
    fn new(drive: u16, segment: Arc<SegmentFile>, offset: u64, value_len: u64, value_crc: u32, write_time_ms: u64) -> Self {
        Self {
            drive,
            segment,
            offset,
            value_len,
            value_crc,
            write_time_ms,
            last_access_ms: Arc::new(AtomicU64::new(write_time_ms)),
        }
    }

    /// Records a read of the value at `now_ms`.
    fn touch(&self, now_ms: u64) {
        if now_ms >= self.last_access_ms.load(Ordering::Relaxed).saturating_add(ACCESS_REFRESH_MS) {
            self.last_access_ms.fetch_max(now_ms, Ordering::Relaxed);
        }
    }

    fn last_access_ms(&self) -> u64 {
        self.last_access_ms.load(Ordering::Relaxed)
    }
}

/// What a lookup reports about an entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EntryInfo {
    pub drive: u16,
    pub segment: SegmentId,
    pub value_len: u64,
    pub value_crc: u32,
    pub write_time_ms: u64,
}

/// One name of a listing: a stored key, or a common prefix of keys.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ListItem {
    Entry(String, EntryInfo),
    Prefix(String),
}

/// A value read from a segment: an aligned buffer and the value's length.
pub struct Value {
    buf: AlignedBuf,
    len: usize,
}

impl Value {
    pub fn as_slice(&self) -> &[u8] {
        &self.buf[..self.len]
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

/// Where a stored value is, for a reader that reads it itself (for example
/// straight into memory registered for RDMA) instead of through
/// [`KvStore::get`]. Holding it keeps the segment file open, as a read in
/// progress does, even if eviction drops the segment meanwhile. The reader
/// must check the bytes against `crc` and report a mismatch with
/// [`KvStore::discard_corrupt`], so a damaged value becomes a miss.
#[derive(Debug, Clone)]
pub struct ValueLocation {
    segment: Arc<SegmentFile>,
    entry_offset: u64,
    pub info: EntryInfo,
}

impl ValueLocation {
    /// The segment file, opened with `O_DIRECT` when the store uses direct I/O.
    pub fn file(&self) -> &Arc<std::fs::File> {
        self.segment.file()
    }

    /// Byte offset of the value in [`Self::file`]: block-aligned, and the
    /// value is followed by padding up to the next block.
    pub fn value_offset(&self) -> u64 {
        SegmentFile::value_offset(self.entry_offset)
    }
}

/// Lets a reader hand the read buffer on (for example as `Bytes`) without
/// copying it.
impl AsRef<[u8]> for Value {
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PutOutcome {
    Written,
    /// The key was already stored; nothing was written.
    Exists,
}

/// Where an append landed.
struct Appended {
    id: SegmentId,
    file: Arc<SegmentFile>,
    offset: u64,
    value_crc: u32,
}

/// A segment as the evictor sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentStat {
    pub drive: u16,
    pub id: SegmentId,
    pub sealed: bool,
    /// Write time of the segment's newest entry (unix ms), or its creation.
    pub newest_write_ms: u64,
    pub entries: usize,
    /// Bytes of entries still in the index.
    pub live_bytes: u64,
}

#[derive(Debug)]
struct SegmentInfo {
    file: Arc<SegmentFile>,
    sealed: bool,
    newest_write_ms: u64,
    keys: Vec<String>,
    live_bytes: u64,
}

#[derive(Debug)]
struct DriveState {
    dir: PathBuf,
    writer: Mutex<Option<SegmentWriter>>,
    /// Preallocated empty segments, so a rotation never waits on the
    /// filesystem.
    spares: Mutex<Vec<SegmentWriter>>,
    segments: RwLock<BTreeMap<SegmentId, SegmentInfo>>,
    next_id: Mutex<SegmentId>,
    /// Above the emergency watermark: new entries are refused.
    full: AtomicBool,
    /// Failed: nothing of it is in the index, it holds no open segment or
    /// spares, and writes to it are refused until a probe recovers it.
    down: AtomicBool,
    /// When it was last marked down or probed.
    down_since_ms: AtomicU64,
    /// Ranges of entries already gone from the index whose blocks are still
    /// to be freed: deleted entries (freed by the next eviction pass, so a
    /// delete never waits for a punch; those in the open segment wait for
    /// its seal) and evictions deferred from a hot segment.
    pending_frees: Mutex<Vec<(SegmentId, FreeRange)>>,
}

/// What open found on disk.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RecoveryReport {
    pub segments: usize,
    /// Unsealed segments found (and sealed) at open.
    pub resealed: usize,
    /// Segment files that could not be read and were removed.
    pub removed: usize,
    pub entries: usize,
    /// Entries skipped because an older segment already held the key.
    pub duplicates: usize,
    /// Empty unsealed segments (unused spares, or a crash before the first
    /// entry) that were removed.
    pub empty_removed: usize,
    /// Tombstones replayed (persisted deletes).
    pub tombstones: usize,
    /// Footer entries skipped because eviction punched them out.
    pub punched: usize,
    /// Drives that failed while they were read; they start down.
    pub down_drives: Vec<u16>,
    /// Drives found working again after they were marked down; their
    /// entries were discarded.
    pub wiped_drives: Vec<u16>,
}

/// What one eviction pass did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct EvictionReport {
    /// Entries evicted for being unused longer than the maximum age.
    pub aged_entries: usize,
    /// Entries evicted to bring a drive under its low watermark.
    pub capacity_entries: usize,
    /// Segments unlinked because none of their entries was left.
    pub dropped_segments: usize,
    /// Bytes freed by punching evicted and deleted entries out of live
    /// segments.
    pub punched_bytes: u64,
    /// Deleted entries whose space this pass freed.
    pub deleted_freed: usize,
    /// Ranges left for a later pass because their segment is hot.
    pub deferred_punches: usize,
    pub keys_removed: usize,
    /// Drives left above the emergency watermark, refusing new entries.
    pub full_drives: Vec<u16>,
    /// Drives that failed during this pass and are now down.
    pub down_drives: Vec<u16>,
}

pub struct KvStore {
    options: StoreOptions,
    drives: Vec<DriveState>,
    index: Vec<RwLock<HashMap<String, Location>>>,
}

fn entry_info(location: &Location) -> EntryInfo {
    EntryInfo {
        drive: location.drive,
        segment: location.segment.id(),
        value_len: location.value_len,
        value_crc: location.value_crc,
        write_time_ms: location.write_time_ms,
    }
}

fn shard_of(key: &str) -> usize {
    crate::format::crc32c(key.as_bytes()) as usize % INDEX_SHARDS
}

fn parse_segment_id(name: &str) -> Option<SegmentId> {
    let hex = name.strip_suffix(SEGMENT_SUFFIX)?;
    if hex.len() != 16 {
        return None;
    }
    SegmentId::from_str_radix(hex, 16).ok()
}

impl KvStore {
    /// Opens the store over `drive_dirs` (index = drive number), creating the
    /// directories, and rebuilds the index from their segment files.
    /// Unsealed segments are cut at their first torn entry and sealed; older
    /// segments win when two hold the same key. A drive that fails while it
    /// is read starts down ([`RecoveryReport::down_drives`]) instead of
    /// failing the open.
    pub fn open(options: StoreOptions, drive_dirs: Vec<PathBuf>, now_ms: u64) -> KvResult<(Self, RecoveryReport)> {
        if drive_dirs.len() > usize::from(u16::MAX) {
            return Err(KvError::Corrupt("too many drives".into()));
        }
        let store = Self {
            options,
            drives: drive_dirs
                .into_iter()
                .map(|dir| DriveState {
                    dir,
                    writer: Mutex::new(None),
                    spares: Mutex::new(Vec::new()),
                    segments: RwLock::new(BTreeMap::new()),
                    next_id: Mutex::new(1),
                    full: AtomicBool::new(false),
                    down: AtomicBool::new(false),
                    down_since_ms: AtomicU64::new(0),
                    pending_frees: Mutex::new(Vec::new()),
                })
                .collect(),
            index: (0..INDEX_SHARDS).map(|_| RwLock::new(HashMap::new())).collect(),
        };
        let marked = store.marked_down();
        let mut report = RecoveryReport::default();
        for drive in 0..store.drives.len() {
            let drive = drive as u16;
            let wipe = marked.contains(&drive);
            let recovered = if wipe {
                remove_segment_files(&store.drives[usize::from(drive)].dir)
                    .map_err(KvError::from)
                    .and_then(|_| store.recover_drive(drive, now_ms, &mut report))
            } else {
                store.recover_drive(drive, now_ms, &mut report)
            };
            match recovered {
                Ok(()) if wipe => {
                    store.clear_down_markers(drive);
                    report.wiped_drives.push(drive);
                }
                Ok(()) => {}
                // Any I/O error: one drive that cannot be read must not keep
                // the others out of service.
                Err(KvError::Io(_)) => {
                    store.mark_down(drive, now_ms);
                    report.down_drives.push(drive);
                }
                Err(err) => return Err(err),
            }
        }
        // Drives recovered after a down one may not have had a directory
        // for its marker yet.
        for drive in &report.down_drives {
            store.write_down_markers(*drive);
        }
        Ok((store, report))
    }

    /// Drives named by a down marker on any drive.
    fn marked_down(&self) -> HashSet<u16> {
        let mut marked = HashSet::new();
        for state in &self.drives {
            let Ok(entries) = std::fs::read_dir(&state.dir) else {
                continue;
            };
            for entry in entries.filter_map(|entry| entry.ok()) {
                if let Some(drive) = entry
                    .file_name()
                    .to_string_lossy()
                    .strip_prefix(DOWN_MARKER_PREFIX)
                    .and_then(|drive| drive.parse::<u16>().ok())
                {
                    marked.insert(drive);
                }
            }
        }
        marked
    }

    /// Leaves a synced down marker for `drive` on every other drive that is
    /// up. Best effort: a drive that cannot take it is skipped.
    fn write_down_markers(&self, drive: u16) {
        for (other, state) in self.drives.iter().enumerate() {
            if other == usize::from(drive) || state.down.load(Ordering::Acquire) {
                continue;
            }
            let _ = std::fs::File::create(state.dir.join(down_marker(drive))).and_then(|file| file.sync_all());
        }
    }

    /// Removes `drive`'s down markers from every drive. Best effort.
    fn clear_down_markers(&self, drive: u16) {
        for state in &self.drives {
            let _ = std::fs::remove_file(state.dir.join(down_marker(drive)));
        }
    }

    /// Takes `drive` out of service after it failed: its keys leave the
    /// index (they read as misses), its open segment and spares are
    /// dropped without writing to them, and writes to it are refused with
    /// [`KvError::DriveDown`]. Returns whether it was up before.
    pub fn mark_down(&self, drive: u16, now_ms: u64) -> bool {
        let Some(state) = self.drives.get(usize::from(drive)) else {
            return false;
        };
        state.down_since_ms.store(now_ms, Ordering::Release);
        if state.down.swap(true, Ordering::AcqRel) {
            return false;
        }
        self.clear_drive(drive);
        self.write_down_markers(drive);
        true
    }

    /// Forgets everything held for `drive`. Callers must not hold its
    /// writer lock.
    fn clear_drive(&self, drive: u16) {
        let state = &self.drives[usize::from(drive)];
        drop(state.writer.lock().take());
        state.spares.lock().clear();
        state.segments.write().clear();
        state.pending_frees.lock().clear();
        for shard in &self.index {
            shard.write().retain(|_, location| location.drive != drive);
        }
    }

    /// Marks the drive of a failed read or write down if `err` is a drive
    /// failure ([`is_drive_failure`]). Returns whether it is.
    pub fn drive_failed(&self, drive: u16, err: &std::io::Error, now_ms: u64) -> bool {
        if !is_drive_failure(err) {
            return false;
        }
        self.mark_down(drive, now_ms);
        true
    }

    /// `err` from an operation on `drive`, with a drive failure turned into
    /// [`KvError::DriveDown`] after marking the drive down.
    fn on_drive_error(&self, drive: u16, err: KvError, now_ms: u64) -> KvError {
        if kv_is_drive_failure(&err) {
            self.mark_down(drive, now_ms);
            KvError::DriveDown { drive }
        } else {
            err
        }
    }

    /// Whether `drive` is down.
    pub fn is_down(&self, drive: u16) -> bool {
        self.drives
            .get(usize::from(drive))
            .is_some_and(|state| state.down.load(Ordering::Acquire))
    }

    /// Every drive that is down.
    pub fn down_drives(&self) -> Vec<u16> {
        (0..self.drives.len() as u16).filter(|drive| self.is_down(*drive)).collect()
    }

    /// Probes each down drive whose last probe is at least
    /// [`DRIVE_REPROBE_MS`] old: a block is written, synced and removed. A
    /// drive that passes is back in service, empty: its segment files are
    /// removed, since deletes and overwrites made while it was down never
    /// reached it. Returns the drives that came back.
    pub fn reprobe_down_drives(&self, now_ms: u64) -> Vec<u16> {
        let mut recovered = Vec::new();
        for (drive, state) in self.drives.iter().enumerate() {
            if !state.down.load(Ordering::Acquire)
                || state.down_since_ms.load(Ordering::Acquire).saturating_add(DRIVE_REPROBE_MS) > now_ms
            {
                continue;
            }
            state.down_since_ms.store(now_ms, Ordering::Release);
            if Self::reset_drive_dir(state).is_ok() {
                state.full.store(false, Ordering::Release);
                state.down.store(false, Ordering::Release);
                self.clear_down_markers(drive as u16);
                recovered.push(drive as u16);
            }
        }
        recovered
    }

    /// Checks that a down drive's directory takes a synced write, then
    /// removes its segment files.
    fn reset_drive_dir(state: &DriveState) -> std::io::Result<()> {
        use std::io::Write as _;
        std::fs::create_dir_all(&state.dir)?;
        let probe = state.dir.join(PROBE_FILE);
        {
            let mut file = std::fs::File::create(&probe)?;
            file.write_all(&[0u8; crate::BLOCK_SIZE])?;
            file.sync_all()?;
        }
        std::fs::remove_file(&probe)?;
        if let Some(highest) = remove_segment_files(&state.dir)? {
            // Ids keep growing, so no new segment reuses a removed one's name.
            let mut next_id = state.next_id.lock();
            *next_id = (*next_id).max(highest + 1);
        }
        Ok(())
    }

    fn recover_drive(&self, drive: u16, now_ms: u64, report: &mut RecoveryReport) -> KvResult<()> {
        let state = &self.drives[usize::from(drive)];
        std::fs::create_dir_all(&state.dir)?;
        let mut ids: Vec<SegmentId> = std::fs::read_dir(&state.dir)?
            .filter_map(|entry| entry.ok())
            .filter_map(|entry| parse_segment_id(&entry.file_name().to_string_lossy()))
            .collect();
        ids.sort_unstable();
        *state.next_id.lock() = ids.last().map_or(1, |id| id + 1);

        for id in ids {
            let path = state.dir.join(segment_file_name(id));
            let scanned = match scan_segment(&path, id, self.options.direct_io) {
                Ok(scanned) => scanned,
                Err(KvError::Corrupt(_)) => {
                    std::fs::remove_file(&path)?;
                    report.removed += 1;
                    continue;
                }
                Err(err) => return Err(err),
            };
            if !scanned.sealed && scanned.entries.is_empty() {
                std::fs::remove_file(&path)?;
                report.empty_removed += 1;
                continue;
            }
            if !scanned.sealed {
                let mut writer = SegmentWriter::resume(&scanned, &path, self.options.writer())?;
                writer.seal(now_ms)?;
                report.resealed += 1;
            }
            let file = Arc::new(SegmentFile::open(&path, id, self.options.direct_io)?);
            let mut info = SegmentInfo {
                file: Arc::clone(&file),
                sealed: true,
                newest_write_ms: 0,
                keys: Vec::with_capacity(scanned.entries.len()),
                live_bytes: 0,
            };
            for (offset, meta) in scanned.entries {
                info.newest_write_ms = info.newest_write_ms.max(meta.write_time_ms);
                if meta.tombstone {
                    // A delete replayed in write order: drop the key if a
                    // segment replayed before this one (or this one) holds it.
                    let removed = self.index[shard_of(&meta.key)].write().remove(&meta.key);
                    if let Some(removed) = removed {
                        let footprint = entry_footprint(removed.value_len);
                        if removed.segment.id() == id && usize::from(removed.drive) == usize::from(drive) {
                            info.live_bytes = info.live_bytes.saturating_sub(footprint);
                        } else if let Some(owner) = self.drives[usize::from(removed.drive)]
                            .segments
                            .write()
                            .get_mut(&removed.segment.id())
                        {
                            owner.live_bytes = owner.live_bytes.saturating_sub(footprint);
                        }
                        report.entries = report.entries.saturating_sub(1);
                    }
                    report.tombstones += 1;
                    continue;
                }
                if !file.holds_data(offset) {
                    // Evicted and punched out; the footer still lists it.
                    report.punched += 1;
                    continue;
                }
                let location =
                    Location::new(drive, Arc::clone(&file), offset, meta.value_len, meta.value_crc, meta.write_time_ms);
                if self.insert_if_absent(&meta.key, location) {
                    info.live_bytes += entry_footprint(meta.value_len);
                    info.keys.push(meta.key);
                    report.entries += 1;
                } else {
                    report.duplicates += 1;
                }
            }
            if info.newest_write_ms == 0 {
                // An empty segment ages from when it was sealed.
                info.newest_write_ms = scanned.sealed_time_ms.unwrap_or(now_ms);
            }
            state.segments.write().insert(id, info);
            report.segments += 1;
        }
        Ok(())
    }

    fn create_segment(&self, state: &DriveState) -> KvResult<SegmentWriter> {
        let id = {
            let mut next = state.next_id.lock();
            let id = *next;
            *next += 1;
            id
        };
        SegmentWriter::create(&state.dir, id, self.options.writer())
    }

    /// Tops every drive that is not full up to `per_drive` preallocated
    /// spare segments. Returns the number created.
    pub fn replenish_spares(&self, per_drive: usize, now_ms: u64) -> KvResult<usize> {
        let mut created = 0;
        for (drive, state) in self.drives.iter().enumerate() {
            if state.full.load(Ordering::Acquire) || state.down.load(Ordering::Acquire) {
                continue;
            }
            while state.spares.lock().len() < per_drive {
                let spare = match self.create_segment(state) {
                    Ok(spare) => spare,
                    Err(err) if kv_is_drive_failure(&err) => {
                        self.mark_down(drive as u16, now_ms);
                        break;
                    }
                    Err(err) => return Err(err),
                };
                state.spares.lock().push(spare);
                created += 1;
            }
        }
        Ok(created)
    }

    /// Whether `drive` refuses new entries.
    pub fn is_full(&self, drive: u16) -> bool {
        self.drives
            .get(usize::from(drive))
            .is_some_and(|state| state.full.load(Ordering::Acquire))
    }

    /// One capacity pass over every drive. Entries are evicted one by one,
    /// least recently used first: those unused for longer than the maximum
    /// age, then, above the high watermark, more until the drive's estimated
    /// usage is below the low watermark (at most
    /// [`MAX_EVICTIONS_PER_DRIVE_PASS`] per drive and pass). An entry is used
    /// when it is written and when its value is read ([`Self::get`],
    /// [`Self::locate_value`]); lookups that do not read the value (`head`,
    /// `contains`, `list`) do not count. Only sealed segments are evicted
    /// from (an idle open segment is sealed first). An evicted entry leaves
    /// the index at once; its blocks are then freed by punching a hole, or
    /// with its whole segment once nothing in the segment is live. Entries
    /// deleted since the last pass are freed the same way, whatever the
    /// usage. A drive
    /// still at or above the emergency watermark refuses new entries until a
    /// later pass finds it below.
    pub fn evict(&self, fs: &dyn FsStats, policy: &CapacityPolicy, now_ms: u64) -> KvResult<EvictionReport> {
        let mut report = EvictionReport::default();
        // Computed on first need: one scan of the index for all drives.
        let mut recency: Option<HashMap<(u16, SegmentId), u64>> = None;
        for (drive, state) in self.drives.iter().enumerate() {
            let drive = drive as u16;
            if state.down.load(Ordering::Acquire) {
                continue;
            }
            match self.evict_drive(drive, fs, policy, now_ms, &mut recency, &mut report) {
                Ok(()) => {}
                // A failed drive does not stop the pass for the others.
                Err(err) if kv_is_drive_failure(&err) => {
                    self.mark_down(drive, now_ms);
                    report.down_drives.push(drive);
                }
                Err(err) => return Err(err),
            }
        }
        Ok(report)
    }

    /// [`Self::evict`] for one drive.
    fn evict_drive(
        &self,
        drive: u16,
        fs: &dyn FsStats,
        policy: &CapacityPolicy,
        now_ms: u64,
        recency: &mut Option<HashMap<(u16, SegmentId), u64>>,
        report: &mut EvictionReport,
    ) -> KvResult<()> {
        let state = &self.drives[usize::from(drive)];
        if let Some(max_age_ms) = policy.max_age_ms {
            // Seal an idle open segment so its entries can age out too.
            let recency = recency.get_or_insert_with(|| self.segment_recency());
            let mut writer_slot = state.writer.lock();
            let idle = writer_slot.as_ref().is_some_and(|writer| {
                recency
                    .get(&(drive, writer.id()))
                    .copied()
                    .unwrap_or(0)
                    .saturating_add(max_age_ms)
                    <= now_ms
            });
            if idle && let Some(mut writer) = writer_slot.take() {
                writer.seal(now_ms)?;
                if let Some(info) = state.segments.write().get_mut(&writer.id()) {
                    info.sealed = true;
                }
            }
        }

        let usage = fs.usage(&state.dir)?;
        let total = usage.total_bytes.max(1) as f64;
        let mut used = usage.total_bytes.saturating_sub(usage.available_bytes) as f64;
        let over = used / total >= policy.watermarks.high;
        // Above the emergency watermark, space comes first: no pacing.
        let urgent = used / total >= policy.watermarks.emergency;
        // Ranges to free per segment: evicted entries, and pending ones.
        let mut evicted: BTreeMap<SegmentId, Vec<FreeRange>> = BTreeMap::new();
        if over || policy.max_age_ms.is_some() {
            let idle_until = policy.max_age_ms.map(|max_age_ms| now_ms.saturating_sub(max_age_ms));
            let mut count = 0usize;
            for (last_access_ms, key, location) in self.lru_entries(drive, MAX_EVICTIONS_PER_DRIVE_PASS) {
                let idle = idle_until.is_some_and(|until| last_access_ms <= until);
                let pressed = over && used / total >= policy.watermarks.low;
                if (!idle && !pressed) || count >= MAX_EVICTIONS_PER_DRIVE_PASS {
                    // Sorted by last access: nothing later is idle either.
                    break;
                }
                if self.forget(&key, &location) {
                    let footprint = entry_footprint(location.value_len);
                    evicted
                        .entry(location.segment.id())
                        .or_default()
                        .push((location.offset, footprint, 0));
                    used -= footprint as f64;
                    count += 1;
                    report.keys_removed += 1;
                    if idle {
                        report.aged_entries += 1;
                    } else {
                        report.capacity_entries += 1;
                    }
                }
            }
        }
        {
            let mut pending = state.pending_frees.lock();
            let segments = state.segments.read();
            pending.retain(|(id, range)| match segments.get(id) {
                // The open segment is never punched: wait for its seal.
                Some(info) if !info.sealed => true,
                Some(_) => {
                    evicted.entry(*id).or_default().push(*range);
                    false
                }
                // Already dropped with its segment.
                None => false,
            });
        }
        let mut deferred: Vec<(SegmentId, FreeRange)> = Vec::new();
        for (id, ranges) in evicted {
            let segment = {
                let segments = state.segments.read();
                segments.get(&id).map(|info| (info.live_bytes == 0, Arc::clone(&info.file)))
            };
            let Some((empty, file)) = segment else {
                continue;
            };
            let deletes: u32 = ranges.iter().map(|(_, _, deletes)| deletes).sum();
            if empty {
                self.drop_segment(drive, id)?;
                report.dropped_segments += 1;
                report.deleted_freed += deletes as usize;
                continue;
            }
            let hot = !urgent && {
                let recency = recency.get_or_insert_with(|| self.segment_recency());
                recency
                    .get(&(drive, id))
                    .is_some_and(|last_used| last_used.saturating_add(HOT_SEGMENT_MS) > now_ms)
            };
            for (index, range) in merge_ranges(ranges).into_iter().enumerate() {
                if hot && index >= MAX_PUNCHES_PER_HOT_SEGMENT {
                    deferred.push((id, range));
                    report.deferred_punches += 1;
                    continue;
                }
                let (offset, len, deletes) = range;
                if file.punch(offset, len)? {
                    report.punched_bytes += len;
                }
                report.deleted_freed += deletes as usize;
            }
        }
        state.pending_frees.lock().extend(deferred);
        let full = used / total >= policy.watermarks.emergency;
        state.full.store(full, Ordering::Release);
        if full {
            // Spares hold space a full drive needs; release them.
            for spare in state.spares.lock().drain(..) {
                let _ = std::fs::remove_file(spare.path());
            }
            report.full_drives.push(drive);
        }
        Ok(())
    }

    /// Up to `limit` live entries of `drive`'s sealed segments, least recently
    /// used first (ties in write order). Bounded with a max-heap so eviction
    /// passes allocate O(`limit`) memory instead of cloning every key on the
    /// drive.
    fn lru_entries(&self, drive: u16, limit: usize) -> Vec<(u64, String, Location)> {
        if limit == 0 {
            return Vec::new();
        }
        let state = &self.drives[usize::from(drive)];
        let sealed: HashSet<SegmentId> = state
            .segments
            .read()
            .iter()
            .filter(|(_, info)| info.sealed)
            .map(|(id, _)| *id)
            .collect();
        if sealed.is_empty() {
            return Vec::new();
        }
        let mut heap: BinaryHeap<LruCandidate> = BinaryHeap::with_capacity(limit);
        for shard in &self.index {
            for (key, location) in shard.read().iter() {
                if location.drive != drive {
                    continue;
                }
                let segment_id = location.segment.id();
                if !sealed.contains(&segment_id) {
                    continue;
                }
                let order = (location.last_access_ms(), segment_id, location.offset);
                if heap.len() == limit {
                    if let Some(newest) = heap.peek()
                        && order >= newest.order
                    {
                        continue;
                    }
                    heap.pop();
                }
                heap.push(LruCandidate {
                    order,
                    key: key.clone(),
                    location: location.clone(),
                });
            }
        }
        heap.into_sorted_vec()
            .into_iter()
            .map(|candidate| (candidate.order.0, candidate.key, candidate.location))
            .collect()
    }

    /// When each segment was last used: the latest of its newest write and
    /// the last reads of the entries it still holds in the index.
    fn segment_recency(&self) -> HashMap<(u16, SegmentId), u64> {
        let mut recency: HashMap<(u16, SegmentId), u64> = HashMap::new();
        for (drive, state) in self.drives.iter().enumerate() {
            for (id, info) in state.segments.read().iter() {
                recency.insert((drive as u16, *id), info.newest_write_ms);
            }
        }
        for shard in &self.index {
            for location in shard.read().values() {
                if let Some(last_used) = recency.get_mut(&(location.drive, location.segment.id())) {
                    *last_used = (*last_used).max(location.last_access_ms());
                }
            }
        }
        recency
    }

    fn insert_if_absent(&self, key: &str, location: Location) -> bool {
        let mut shard = self.index[shard_of(key)].write();
        if shard.contains_key(key) {
            return false;
        }
        shard.insert(key.to_owned(), location);
        true
    }

    fn locate(&self, key: &str) -> Option<Location> {
        self.index[shard_of(key)].read().get(key).cloned()
    }

    pub fn drive_count(&self) -> usize {
        self.drives.len()
    }

    pub fn contains(&self, key: &str) -> bool {
        self.index[shard_of(key)].read().contains_key(key)
    }

    /// Stores `value` under `key` on `drive` unless the key is already stored.
    pub fn put(&self, drive: u16, key: &str, value: &[u8], now_ms: u64) -> KvResult<PutOutcome> {
        self.put_value(drive, key, EntryValue::Bytes(value), now_ms)
    }

    /// [`Self::put`] for a value given as an [`EntryValue`], so a caller
    /// holding the value in block-aligned pieces (for example RDMA staging
    /// memory) writes it without copying it into one buffer first.
    ///
    /// A key goes to `drive`, its owner. When the owner is down (or fails
    /// during the write), it goes to the first of the other drives, in an
    /// order fixed per key, that is up and not full; reads find it there
    /// through the index whatever the drive. A full owner refuses the write
    /// ([`KvError::CacheFull`]); [`KvError::DriveDown`] means no drive was
    /// left to take it.
    pub fn put_value(&self, drive: u16, key: &str, value: EntryValue<'_>, now_ms: u64) -> KvResult<PutOutcome> {
        check_key(key)?;
        if usize::from(drive) >= self.drives.len() {
            return Err(KvError::Corrupt(format!("no drive {drive}")));
        }
        if self.contains(key) {
            return Ok(PutOutcome::Exists);
        }
        if !SegmentWriter::fits_empty(key, value.len(), self.options.segment_bytes) {
            return Err(KvError::ValueTooLarge {
                len: value.len(),
                segment_bytes: self.options.segment_bytes,
            });
        }
        match self.put_on(drive, key, value, now_ms) {
            Err(KvError::DriveDown { .. }) => {}
            outcome => return outcome,
        }
        let mut full = None;
        for fallback in self.fallback_drives(key, drive) {
            match self.put_on(fallback, key, value, now_ms) {
                Err(KvError::DriveDown { .. }) => {}
                Err(KvError::CacheFull { drive }) => {
                    full.get_or_insert(drive);
                }
                outcome => return outcome,
            }
        }
        Err(full.map_or(KvError::DriveDown { drive }, |drive| KvError::CacheFull { drive }))
    }

    /// The drives other than `owner`, in the order `key` falls back to them:
    /// a rendezvous ranking, so the keys of a down drive spread over the
    /// others and each key always picks the same one.
    fn fallback_drives(&self, key: &str, owner: u16) -> Vec<u16> {
        let mut ranked: Vec<(u32, u16)> = (0..self.drives.len() as u16)
            .filter(|drive| *drive != owner)
            .map(|drive| {
                let mut seed = Vec::with_capacity(key.len() + 2);
                seed.extend_from_slice(key.as_bytes());
                seed.extend_from_slice(&drive.to_le_bytes());
                (crate::format::crc32c(&seed), drive)
            })
            .collect();
        ranked.sort_unstable_by(|left, right| right.cmp(left));
        ranked.into_iter().map(|(_, drive)| drive).collect()
    }

    /// Writes `key` on `drive`; a drive failure marks it down and returns
    /// [`KvError::DriveDown`].
    fn put_on(&self, drive: u16, key: &str, value: EntryValue<'_>, now_ms: u64) -> KvResult<PutOutcome> {
        let state = &self.drives[usize::from(drive)];
        if state.down.load(Ordering::Acquire) {
            return Err(KvError::DriveDown { drive });
        }
        if state.full.load(Ordering::Acquire) {
            return Err(KvError::CacheFull { drive });
        }
        let mut writer_slot = state.writer.lock();
        // Re-check under the drive's writer lock: a concurrent put of the
        // same key on this drive may have finished meanwhile.
        if self.contains(key) {
            return Ok(PutOutcome::Exists);
        }
        // Re-check under the lock too: a drive marked down meanwhile has no
        // writer, and appending would open a new segment on it.
        if state.down.load(Ordering::Acquire) {
            return Err(KvError::DriveDown { drive });
        }
        let appended = match self.append_locked(state, &mut writer_slot, key, value, now_ms, false) {
            Ok(appended) => appended,
            Err(err) => {
                drop(writer_slot);
                return Err(self.on_drive_error(drive, err, now_ms));
            }
        };
        let location = Location::new(
            drive,
            Arc::clone(&appended.file),
            appended.offset,
            value.len(),
            appended.value_crc,
            now_ms,
        );
        let inserted = self.insert_if_absent(key, location);
        if inserted && let Some(info) = state.segments.write().get_mut(&appended.id) {
            info.keys.push(key.to_owned());
            info.live_bytes += entry_footprint(value.len());
        }
        Ok(if inserted { PutOutcome::Written } else { PutOutcome::Exists })
    }

    /// Appends an entry (or a tombstone) to the drive's open segment under
    /// its writer lock, opening a segment (a spare when one is ready) and
    /// rotating full ones as needed.
    fn append_locked(
        &self,
        state: &DriveState,
        writer_slot: &mut Option<SegmentWriter>,
        key: &str,
        value: EntryValue<'_>,
        now_ms: u64,
        tombstone: bool,
    ) -> KvResult<Appended> {
        loop {
            if writer_slot.is_none() {
                let writer = match state.spares.lock().pop() {
                    Some(spare) => spare,
                    None => self.create_segment(state)?,
                };
                let id = writer.id();
                let file = Arc::new(SegmentFile::open(writer.path(), id, self.options.direct_io)?);
                state.segments.write().insert(
                    id,
                    SegmentInfo {
                        file,
                        sealed: false,
                        newest_write_ms: now_ms,
                        keys: Vec::new(),
                        live_bytes: 0,
                    },
                );
                *writer_slot = Some(writer);
            }
            let writer = writer_slot.as_mut().expect("writer was just installed");
            let offset = if tombstone {
                writer.append_tombstone(key, now_ms)?
            } else {
                writer.append_value(key, value, now_ms)?
            };
            match offset {
                Some(offset) => {
                    let id = writer.id();
                    let value_crc = writer.entries().last().expect("entry was just appended").1.value_crc;
                    let mut segments = state.segments.write();
                    let info = segments.get_mut(&id).expect("open segment is registered");
                    info.newest_write_ms = info.newest_write_ms.max(now_ms);
                    return Ok(Appended {
                        id,
                        file: Arc::clone(&info.file),
                        offset,
                        value_crc,
                    });
                }
                None => {
                    // Full: seal it and start the next segment.
                    let mut full = writer_slot.take().expect("writer is present");
                    full.seal(now_ms)?;
                    if let Some(info) = state.segments.write().get_mut(&full.id()) {
                        info.sealed = true;
                    }
                }
            }
        }
    }

    /// Reads `key` at `now_ms`, which counts as an access for eviction. A
    /// value that fails its checksum is removed from the index and reported
    /// as a miss.
    pub fn get(&self, key: &str, now_ms: u64) -> KvResult<Option<Value>> {
        let Some(location) = self.locate(key) else {
            return Ok(None);
        };
        location.touch(now_ms);
        match location
            .segment
            .read_value(location.offset, location.value_len, location.value_crc)
        {
            Ok(buf) => Ok(Some(Value {
                buf,
                len: location.value_len as usize,
            })),
            Err(KvError::ChecksumMismatch) => {
                self.forget(key, &location);
                Ok(None)
            }
            // The drive failed: it goes down and the key reads as a miss.
            Err(err) if kv_is_drive_failure(&err) => {
                self.mark_down(location.drive, now_ms);
                Ok(None)
            }
            Err(err) => Err(err),
        }
    }

    /// Removes `key` from the index if it still points at `location`;
    /// returns whether it did.
    fn forget(&self, key: &str, location: &Location) -> bool {
        let mut shard = self.index[shard_of(key)].write();
        if !shard
            .get(key)
            .is_some_and(|current| Arc::ptr_eq(&current.segment, &location.segment) && current.offset == location.offset)
        {
            return false;
        }
        shard.remove(key);
        drop(shard);
        if let Some(info) = self.drives[usize::from(location.drive)]
            .segments
            .write()
            .get_mut(&location.segment.id())
        {
            info.live_bytes = info.live_bytes.saturating_sub(entry_footprint(location.value_len));
        }
        true
    }

    /// Where `key`'s value is, for a reader that reads it itself at
    /// `now_ms`; counts as an access for eviction, like [`Self::get`].
    pub fn locate_value(&self, key: &str, now_ms: u64) -> Option<ValueLocation> {
        self.locate(key)
            .inspect(|location| location.touch(now_ms))
            .map(|location| ValueLocation {
                info: entry_info(&location),
                entry_offset: location.offset,
                segment: location.segment,
            })
    }

    /// Drops `key` from the index after a reader found that its value at
    /// `location` fails its checksum, unless the key has moved since.
    pub fn discard_corrupt(&self, key: &str, location: &ValueLocation) {
        let location = Location::new(
            location.info.drive,
            Arc::clone(&location.segment),
            location.entry_offset,
            location.info.value_len,
            location.info.value_crc,
            location.info.write_time_ms,
        );
        self.forget(key, &location);
    }

    /// Looks `key` up without touching the segment's reference count, so
    /// concurrent lookups of entries in the same segment do not contend.
    pub fn head(&self, key: &str) -> Option<EntryInfo> {
        self.index[shard_of(key)].read().get(key).map(entry_info)
    }

    /// Deletes `key`: a tombstone is appended to its drive so the delete
    /// survives a restart, then the key leaves the index; its bytes are
    /// reclaimed with its segment. Allowed on a full drive (a tombstone is
    /// one block). Returns whether the key was stored.
    pub fn delete(&self, key: &str, now_ms: u64) -> KvResult<bool> {
        let Some(location) = self.locate(key) else {
            return Ok(false);
        };
        let state = &self.drives[usize::from(location.drive)];
        {
            let mut writer_slot = state.writer.lock();
            if state.down.load(Ordering::Acquire) {
                // Marked down since the lookup: the key is already gone.
                return Ok(true);
            }
            if let Err(err) = self.append_locked(state, &mut writer_slot, key, EntryValue::Bytes(&[]), now_ms, true) {
                drop(writer_slot);
                return match self.on_drive_error(location.drive, err, now_ms) {
                    // Down: its keys, this one too, left the index.
                    KvError::DriveDown { .. } => Ok(true),
                    err => Err(err),
                };
            }
        }
        if self.forget(key, &location) {
            state
                .pending_frees
                .lock()
                .push((location.segment.id(), (location.offset, entry_footprint(location.value_len), 1)));
        }
        Ok(true)
    }

    /// How many leading `keys` are stored.
    pub fn prefix_query<'a>(&self, keys: impl IntoIterator<Item = &'a str>) -> usize {
        keys.into_iter().take_while(|key| self.contains(key)).count()
    }

    /// Up to `max` stored keys with `prefix`, after `start_after`, sorted.
    /// Best effort: concurrent writes may or may not appear.
    /// The first `max` names after `start_after` under `prefix`, in key
    /// order. With a delimiter, keys that contain it after the prefix are
    /// listed once as their common prefix (S3 ListObjects rules), so a page
    /// of a few common prefixes costs one pass over the index however many
    /// keys they hold. Only the names kept are copied.
    pub fn list(&self, prefix: &str, delimiter: Option<&str>, start_after: Option<&str>, max: usize) -> Vec<ListItem> {
        let delimiter = delimiter.filter(|delimiter| !delimiter.is_empty());
        let mut names: BTreeMap<String, Option<EntryInfo>> = BTreeMap::new();
        if max == 0 {
            return Vec::new();
        }
        for shard in &self.index {
            for (key, location) in shard.read().iter() {
                let Some(rest) = key.strip_prefix(prefix) else {
                    continue;
                };
                let common = delimiter.and_then(|delimiter| rest.find(delimiter).map(|at| prefix.len() + at + delimiter.len()));
                let name = common.map_or(key.as_str(), |end| &key[..end]);
                if start_after.is_some_and(|after| name <= after)
                    || (names.len() == max && names.last_key_value().is_some_and(|(last, _)| name >= last.as_str()))
                    || names.contains_key(name)
                {
                    continue;
                }
                names.insert(name.to_owned(), common.is_none().then(|| entry_info(location)));
                if names.len() > max {
                    names.pop_last();
                }
            }
        }
        names
            .into_iter()
            .map(|(name, info)| match info {
                Some(info) => ListItem::Entry(name, info),
                None => ListItem::Prefix(name),
            })
            .collect()
    }

    /// Number of keys in the index.
    pub fn len(&self) -> usize {
        self.index.iter().map(|shard| shard.read().len()).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Seals every drive's open segment (shutdown, or ageing out the open
    /// segment so it can be evicted).
    pub fn seal_open_segments(&self, now_ms: u64) -> KvResult<()> {
        for (drive, state) in self.drives.iter().enumerate() {
            let mut writer_slot = state.writer.lock();
            if let Some(mut writer) = writer_slot.take() {
                if let Err(err) = writer.seal(now_ms) {
                    drop(writer_slot);
                    if kv_is_drive_failure(&err) {
                        self.mark_down(drive as u16, now_ms);
                        continue;
                    }
                    return Err(err);
                }
                if let Some(info) = state.segments.write().get_mut(&writer.id()) {
                    info.sealed = true;
                }
            }
        }
        Ok(())
    }

    /// Every segment on `drive`, oldest id first.
    pub fn segments(&self, drive: u16) -> Vec<SegmentStat> {
        self.drives
            .get(usize::from(drive))
            .map(|state| {
                state
                    .segments
                    .read()
                    .iter()
                    .map(|(id, info)| SegmentStat {
                        drive,
                        id: *id,
                        sealed: info.sealed,
                        newest_write_ms: info.newest_write_ms,
                        entries: info.keys.len(),
                        live_bytes: info.live_bytes,
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Drops a sealed segment: its keys leave the index and its file is
    /// unlinked. Reads already holding the segment finish normally; the
    /// space is returned when the last of them ends. Returns the number of
    /// keys removed.
    pub fn drop_segment(&self, drive: u16, id: SegmentId) -> KvResult<usize> {
        let state = self
            .drives
            .get(usize::from(drive))
            .ok_or_else(|| KvError::Corrupt(format!("no drive {drive}")))?;
        let Some(info) = state.segments.write().remove(&id) else {
            return Ok(0);
        };
        if !info.sealed {
            // The open segment is sealed (and dropped) only by its writer.
            state.segments.write().insert(id, info);
            return Err(KvError::Corrupt(format!("segment {id} is still open")));
        }
        let mut removed = 0;
        for key in &info.keys {
            let mut shard = self.index[shard_of(key)].write();
            if shard
                .get(key)
                .is_some_and(|location| Arc::ptr_eq(&location.segment, &info.file))
            {
                shard.remove(key);
                removed += 1;
            }
        }
        match std::fs::remove_file(info.file.path()) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(err.into()),
        }
        Ok(removed)
    }

    /// The directory of `drive`.
    pub fn drive_dir(&self, drive: u16) -> Option<&Path> {
        self.drives.get(usize::from(drive)).map(|state| state.dir.as_path())
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::capacity::DiskUsage;

    const SEGMENT: u64 = 256 * 1024;

    fn options() -> StoreOptions {
        StoreOptions {
            segment_bytes: SEGMENT,
            direct_io: false,
            sync_on_seal: false,
        }
    }

    fn value(seed: u8, len: usize) -> Vec<u8> {
        (0..len).map(|i| seed.wrapping_add((i % 241) as u8)).collect()
    }

    fn open(dirs: &[PathBuf]) -> (KvStore, RecoveryReport) {
        KvStore::open(options(), dirs.to_vec(), 1_000).expect("open")
    }

    fn drives(root: &Path, count: usize) -> Vec<PathBuf> {
        (0..count).map(|i| root.join(format!("d{i}"))).collect()
    }

    #[test]
    fn puts_read_back_and_writes_of_existing_keys_are_noops() {
        let root = tempfile::tempdir().expect("tempdir");
        let (store, _) = open(&drives(root.path(), 2));
        assert_eq!(store.put(0, "a", &value(1, 10_000), 5).expect("put"), PutOutcome::Written);
        assert_eq!(store.put(1, "b", &value(2, 3), 6).expect("put"), PutOutcome::Written);
        let offset_before = store.segments(0)[0].live_bytes;
        assert_eq!(store.put(0, "a", &value(9, 10_000), 7).expect("put"), PutOutcome::Exists);
        assert_eq!(store.segments(0)[0].live_bytes, offset_before, "an existing key writes nothing");

        assert_eq!(store.get("a", 0).expect("get").expect("hit").as_slice(), &value(1, 10_000)[..]);
        assert_eq!(store.get("b", 0).expect("get").expect("hit").as_slice(), &value(2, 3)[..]);
        assert!(store.get("missing", 0).expect("get").is_none());
        assert_eq!(store.head("b").map(|info| (info.drive, info.value_len)), Some((1, 3)));

        assert!(store.delete("a", 8).expect("delete"));
        assert!(!store.delete("a", 9).expect("delete"));
        assert!(store.get("a", 0).expect("get").is_none());
        assert_eq!(store.len(), 1);
    }

    #[test]
    fn segments_rotate_when_full_and_old_segments_stay_readable() {
        let root = tempfile::tempdir().expect("tempdir");
        let (store, _) = open(&drives(root.path(), 1));
        for i in 0..20u8 {
            store
                .put(0, &format!("k{i:02}"), &value(i, 40_000), u64::from(i))
                .expect("put");
        }
        let segments = store.segments(0);
        assert!(segments.len() >= 4, "{segments:?}");
        assert!(segments[..segments.len() - 1].iter().all(|segment| segment.sealed));
        for i in 0..20u8 {
            let read = store.get(&format!("k{i:02}"), 0).expect("get").expect("hit");
            assert_eq!(read.as_slice(), &value(i, 40_000)[..]);
        }
        assert_eq!(store.prefix_query(["k00", "k01", "k02", "zz", "k03"]), 3);
        let listed: Vec<_> = store
            .list("k1", None, Some("k12"), 3)
            .into_iter()
            .map(|item| match item {
                ListItem::Entry(key, _) => key,
                ListItem::Prefix(prefix) => panic!("no delimiter, got prefix {prefix}"),
            })
            .collect();
        assert_eq!(listed, ["k13", "k14", "k15"]);
    }

    #[test]
    fn listing_with_a_delimiter_rolls_keys_up_to_common_prefixes() {
        let root = tempfile::tempdir().expect("tempdir");
        let (store, _) = open(&drives(root.path(), 2));
        for (i, key) in ["a/1", "a/2", "b/1", "c", "d/x/1", "d/x/2", "d/y"].iter().enumerate() {
            store.put((i % 2) as u16, key, &value(i as u8, 100), 1).expect("put");
        }
        let names = |prefix, start_after, max| -> Vec<String> {
            store
                .list(prefix, Some("/"), start_after, max)
                .into_iter()
                .map(|item| match item {
                    ListItem::Entry(key, _) => key,
                    ListItem::Prefix(prefix) => format!("[{prefix}]"),
                })
                .collect()
        };
        assert_eq!(names("", None, 10), ["[a/]", "[b/]", "c", "[d/]"]);
        // A common prefix given as the start skips every key under it.
        assert_eq!(names("", Some("a/"), 10), ["[b/]", "c", "[d/]"]);
        assert_eq!(names("", None, 2), ["[a/]", "[b/]"]);
        assert_eq!(names("d/", None, 10), ["[d/x/]", "d/y"]);
        assert!(names("", None, 0).is_empty());
        // Without a delimiter every key is listed.
        assert_eq!(store.list("d/", None, None, 10).len(), 3);
    }

    #[test]
    fn reopen_rebuilds_the_index_and_drops_a_torn_tail() {
        let root = tempfile::tempdir().expect("tempdir");
        let dirs = drives(root.path(), 2);
        {
            let (store, _) = open(&dirs);
            for i in 0..12u8 {
                store
                    .put(u16::from(i % 2), &format!("k{i:02}"), &value(i, 30_000), 100 + u64::from(i))
                    .expect("put");
            }
            // Crash: open segments are left unsealed. Tear the last entry of drive 1.
            let last = store.head("k11").expect("present");
            let path = store.drive_dir(1).expect("dir").join(segment_file_name(last.segment));
            let file = std::fs::OpenOptions::new().write(true).open(path).expect("open");
            let location = store.locate("k11").expect("present");
            std::os::unix::fs::FileExt::write_all_at(&file, &[0xEE; 64], location.offset + 4096 + 10).expect("tear");
        }

        let (store, report) = open(&dirs);
        assert_eq!(report.entries, 11);
        assert!(report.resealed >= 2, "{report:?}");
        assert_eq!(store.len(), 11);
        assert!(store.get("k11", 0).expect("get").is_none(), "the torn entry is gone");
        for i in 0..11u8 {
            let read = store.get(&format!("k{i:02}"), 0).expect("get").expect("hit");
            assert_eq!(read.as_slice(), &value(i, 30_000)[..]);
        }
        // New writes go to new segments after the recovered ones.
        store.put(0, "after", b"x", 500).expect("put");
        let ids: Vec<_> = store.segments(0).iter().map(|segment| segment.id).collect();
        assert!(ids.windows(2).all(|pair| pair[0] < pair[1]));

        let (reopened, report) = open(&dirs);
        assert_eq!(report.resealed, 1, "only the segment written after recovery was open");
        assert_eq!(reopened.len(), 12);
    }

    #[test]
    fn deletes_survive_reopen_and_a_later_put_wins_over_the_delete() {
        let root = tempfile::tempdir().expect("tempdir");
        let dirs = drives(root.path(), 1);
        {
            let (store, _) = open(&dirs);
            for i in 0..12u8 {
                store
                    .put(0, &format!("k{i:02}"), &value(i, 40_000), u64::from(i))
                    .expect("put");
            }
            // k00 lives in an older, sealed segment; its tombstone lands in the open one.
            assert!(store.delete("k00", 20).expect("delete"));
            assert!(store.delete("k11", 21).expect("delete"));
            assert!(!store.delete("missing", 22).expect("delete"));
            assert!(store.delete("k05", 23).expect("delete"));
            assert_eq!(store.put(0, "k05", &value(99, 10), 24).expect("put"), PutOutcome::Written);
            assert_eq!(store.len(), 10);
        }

        let (store, report) = open(&dirs);
        assert_eq!(report.tombstones, 3, "{report:?}");
        assert_eq!(store.len(), 10);
        assert!(store.get("k00", 0).expect("get").is_none(), "a delete survives restart");
        assert!(store.get("k11", 0).expect("get").is_none());
        assert_eq!(
            store.get("k05", 0).expect("get").expect("rewritten").as_slice(),
            &value(99, 10)[..],
            "a put after the delete wins"
        );
        assert_eq!(store.get("k03", 0).expect("get").expect("kept").as_slice(), &value(3, 40_000)[..]);
    }

    #[test]
    fn a_corrupt_value_becomes_a_miss_and_leaves_the_index() {
        let root = tempfile::tempdir().expect("tempdir");
        let (store, _) = open(&drives(root.path(), 1));
        store.put(0, "k", &value(4, 20_000), 1).expect("put");
        let location = store.locate("k").expect("present");
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(location.segment.path())
            .expect("open");
        std::os::unix::fs::FileExt::write_all_at(&file, &[0x11], location.offset + 4096 + 777).expect("flip");

        assert!(store.get("k", 0).expect("get").is_none());
        assert!(!store.contains("k"));
    }

    /// Splits `value` into block-aligned pieces of at most `piece` bytes,
    /// zero-padding the last one to the block, as RDMA staging chunks hold it.
    fn pieces(value: &[u8], piece: usize) -> Vec<AlignedBuf> {
        value
            .chunks(piece)
            .map(|chunk| {
                let mut buf = AlignedBuf::zeroed(chunk.len());
                buf[..chunk.len()].copy_from_slice(chunk);
                buf
            })
            .collect()
    }

    #[test]
    fn a_value_written_from_pieces_reads_back_and_survives_reopen() {
        let root = tempfile::tempdir().expect("tempdir");
        let dirs = drives(root.path(), 1);
        let long = value(7, 3 * 8192 + 100);
        {
            let (store, _) = open(&dirs);
            let bufs = pieces(&long, 8192);
            let slices: Vec<&[u8]> = bufs.iter().map(|buf| &buf[..]).collect();
            let written = EntryValue::Pieces {
                len: long.len() as u64,
                crc: crate::format::crc32c(&long),
                pieces: &slices,
            };
            assert_eq!(store.put_value(0, "pieced", written, 1).expect("put"), PutOutcome::Written);
            assert_eq!(store.put_value(0, "pieced", written, 2).expect("put"), PutOutcome::Exists);
            assert_eq!(store.get("pieced", 0).expect("get").expect("hit").as_slice(), &long[..]);
            // An ordinary put after it lands behind the pieced entry.
            store.put(0, "after", &value(8, 50), 3).expect("put");
            let empty = EntryValue::Pieces {
                len: 0,
                crc: crate::format::crc32c(&[]),
                pieces: &[],
            };
            assert_eq!(store.put_value(0, "empty", empty, 4).expect("put"), PutOutcome::Written);
        }
        let (store, report) = open(&dirs);
        assert_eq!(report.entries, 3, "{report:?}");
        assert_eq!(store.get("pieced", 0).expect("get").expect("hit").as_slice(), &long[..]);
        assert_eq!(store.get("after", 0).expect("get").expect("hit").as_slice(), &value(8, 50)[..]);
        assert!(store.get("empty", 0).expect("get").expect("hit").is_empty());
    }

    #[test]
    fn pieces_that_do_not_cover_the_padded_value_or_are_misaligned_are_refused() {
        let root = tempfile::tempdir().expect("tempdir");
        let (store, _) = open(&drives(root.path(), 1));
        let long = value(3, 10_000);
        let crc = crate::format::crc32c(&long);
        let bufs = pieces(&long, 8192);
        let short: Vec<&[u8]> = vec![&bufs[0][..]];
        let bad = EntryValue::Pieces {
            len: long.len() as u64,
            crc,
            pieces: &short,
        };
        assert!(matches!(store.put_value(0, "k", bad, 1), Err(KvError::Corrupt(_))));
        let shifted: Vec<&[u8]> = vec![&bufs[0][1..], &bufs[1][..]];
        let bad = EntryValue::Pieces {
            len: long.len() as u64,
            crc,
            pieces: &shifted,
        };
        assert!(matches!(store.put_value(0, "k", bad, 1), Err(KvError::Corrupt(_))));
        assert!(!store.contains("k"), "nothing is written");
        assert_eq!(store.segments(0).iter().map(|segment| segment.live_bytes).sum::<u64>(), 0);
    }

    #[test]
    fn a_located_value_is_read_from_its_file_and_a_corrupt_one_is_discarded() {
        let root = tempfile::tempdir().expect("tempdir");
        let (store, _) = open(&drives(root.path(), 1));
        store.put(0, "k", &value(4, 20_000), 1).expect("put");
        store.put(0, "other", &value(5, 300), 2).expect("put");
        let location = store.locate_value("k", 0).expect("present");
        assert_eq!(location.info, store.head("k").expect("head"));
        assert_eq!(location.value_offset() % crate::BLOCK_SIZE as u64, 0, "values start on a block");
        let mut read = vec![0u8; 20_000];
        std::os::unix::fs::FileExt::read_exact_at(location.file().as_ref(), &mut read, location.value_offset()).expect("read");
        assert_eq!(read, value(4, 20_000));
        assert!(store.locate_value("missing", 0).is_none());

        // A rewrite after a delete moves the key: discarding the old location
        // must not drop the new value.
        assert!(store.delete("k", 3).expect("delete"));
        store.put(0, "k", &value(6, 100), 4).expect("put");
        store.discard_corrupt("k", &location);
        assert_eq!(store.get("k", 0).expect("get").expect("kept").as_slice(), &value(6, 100)[..]);

        let current = store.locate_value("k", 0).expect("present");
        store.discard_corrupt("k", &current);
        assert!(!store.contains("k"), "the reader's location is discarded");
        assert!(store.contains("other"));
    }

    #[test]
    fn dropping_a_segment_does_not_break_reads_in_flight() {
        let root = tempfile::tempdir().expect("tempdir");
        let (store, _) = open(&drives(root.path(), 1));
        for i in 0..10u8 {
            store.put(0, &format!("k{i}"), &value(i, 40_000), u64::from(i)).expect("put");
        }
        let first = store.segments(0)[0].clone();
        assert!(first.sealed);
        let in_flight = store.locate("k0").expect("present");

        let removed = store.drop_segment(0, first.id).expect("drop");
        assert_eq!(removed, first.entries);
        assert!(store.get("k0", 0).expect("get").is_none());
        assert!(!in_flight.segment.path().exists(), "the file is unlinked");
        // The read that located the entry before the drop still completes.
        let read = in_flight
            .segment
            .read_value(in_flight.offset, in_flight.value_len, in_flight.value_crc)
            .expect("read after unlink");
        assert_eq!(&read[..40_000], &value(0, 40_000)[..]);

        let open_segment = store.segments(0).last().cloned().expect("open segment");
        assert!(!open_segment.sealed);
        assert!(store.drop_segment(0, open_segment.id).is_err(), "the open segment cannot be dropped");
        assert_eq!(store.drop_segment(0, first.id).expect("again"), 0);
    }

    struct FakeFs {
        usage: parking_lot::Mutex<HashMap<PathBuf, DiskUsage>>,
    }

    impl FakeFs {
        fn new() -> Self {
            Self {
                usage: parking_lot::Mutex::new(HashMap::new()),
            }
        }

        /// Sets the drive's usage fraction on a 10-segment filesystem.
        fn set(&self, dir: &Path, used_fraction: f64) {
            let total = 10 * SEGMENT;
            self.usage.lock().insert(
                dir.to_owned(),
                DiskUsage {
                    total_bytes: total,
                    available_bytes: total - (total as f64 * used_fraction) as u64,
                },
            );
        }
    }

    impl FsStats for FakeFs {
        fn usage(&self, dir: &Path) -> std::io::Result<DiskUsage> {
            Ok(*self.usage.lock().get(dir).expect("usage set for drive"))
        }
    }

    /// Fills `segments` sealed segments (five 40 KB entries each) with
    /// write times 100, 200, ... per segment.
    fn fill(store: &KvStore, segments: u64) {
        for segment in 0..segments {
            for entry in 0..5 {
                store
                    .put(0, &format!("s{segment}e{entry}"), &value(entry as u8, 40_000), 100 * (segment + 1))
                    .expect("put");
            }
        }
    }

    #[test]
    fn capacity_eviction_frees_least_recently_used_entries_down_to_the_low_watermark() {
        let root = tempfile::tempdir().expect("tempdir");
        let dirs = drives(root.path(), 1);
        {
            let (store, _) = open(&dirs);
            fill(&store, 6);
            let policy = CapacityPolicy::default();
            let fs = FakeFs::new();

            fs.set(&dirs[0], 0.75);
            assert_eq!(store.evict(&fs, &policy, 1_000).expect("evict"), EvictionReport::default());

            // 85% of ten segments; below 70% takes nine 45056-byte entries:
            // all of the first segment, then the first four of the second.
            fs.set(&dirs[0], 0.85);
            let report = store.evict(&fs, &policy, 1_000).expect("evict");
            assert_eq!((report.capacity_entries, report.keys_removed), (9, 9));
            assert_eq!(report.dropped_segments, 1, "the emptied segment is unlinked");
            #[cfg(target_os = "linux")]
            assert_eq!(report.punched_bytes, 4 * 45_056, "four neighbours, one punch");
            assert!(report.full_drives.is_empty());
            assert!(!store.contains("s0e0") && !store.contains("s0e4"));
            assert!(!store.contains("s1e0") && !store.contains("s1e3"));
            assert_eq!(
                store.get("s1e4", 0).expect("get").expect("kept").as_slice(),
                &value(4, 40_000)[..],
                "an entry next to punched ones reads back intact"
            );
            assert!(store.contains("s2e0") && store.contains("s5e4"));
            assert!(
                store.segments(0).iter().any(|segment| !segment.sealed),
                "the open segment is never evicted"
            );
        }
        let (store, report) = open(&dirs);
        #[cfg(target_os = "linux")]
        assert_eq!(report.punched, 4, "{report:?}");
        assert!(!store.contains("s1e0") && !store.contains("s1e3"), "punched entries stay gone");
        assert!(store.get("s1e4", 0).expect("get").is_some());
    }

    #[test]
    fn capacity_eviction_keeps_entries_that_are_read() {
        let root = tempfile::tempdir().expect("tempdir");
        let dirs = drives(root.path(), 1);
        let (store, _) = open(&dirs);
        fill(&store, 6); // written at 100 .. 600; the last segment stays open
        // A read keeps one entry of the oldest segment; checks that do not
        // read the value leave the second segment least recently used.
        assert!(store.get("s0e2", 5_000).expect("get").is_some());
        assert!(store.head("s1e0").is_some() && store.contains("s1e1"));
        assert_eq!(store.prefix_query(["s1e0", "s1e1"]), 2);
        assert!(!store.list("s1", None, None, 10).is_empty());
        let fs = FakeFs::new();
        fs.set(&dirs[0], 0.85);
        let report = store.evict(&fs, &CapacityPolicy::default(), 6_000).expect("evict");
        assert_eq!(report.capacity_entries, 9);
        assert_eq!(report.dropped_segments, 1, "the second segment is emptied");
        assert_eq!(
            store.get("s0e2", 0).expect("get").expect("kept").as_slice(),
            &value(2, 40_000)[..],
            "the read entry stays"
        );
        assert!(!store.contains("s0e0") && !store.contains("s0e4"));
        assert!(!store.contains("s1e0") && !store.contains("s1e4"));
        assert!(store.contains("s2e0"));
    }

    #[test]
    fn max_age_counts_from_the_last_read() {
        let root = tempfile::tempdir().expect("tempdir");
        let dirs = drives(root.path(), 1);
        let (store, _) = open(&dirs);
        fill(&store, 3); // written at 100, 200, 300; the last stays open
        assert!(store.locate_value("s0e1", 1_500).is_some());
        let fs = FakeFs::new();
        fs.set(&dirs[0], 0.10);
        let policy = CapacityPolicy {
            max_age_ms: Some(1_000),
            ..CapacityPolicy::default()
        };
        let report = store.evict(&fs, &policy, 1_250).expect("evict");
        assert_eq!((report.aged_entries, report.dropped_segments), (9, 1));
        assert!(store.contains("s0e1"), "read at 1500, idle for less than 1000 ms");
        assert!(!store.contains("s0e0"), "written at 100 and never read");
        assert!(!store.contains("s1e0"), "idle since its write at 200");
        assert!(store.contains("s2e0"), "the open segment was written at 300");
    }

    #[test]
    fn reads_refresh_the_last_access_at_most_once_a_second() {
        let root = tempfile::tempdir().expect("tempdir");
        let dirs = drives(root.path(), 1);
        let last_access = |store: &KvStore| store.locate("k").expect("present").last_access_ms();
        {
            let (store, _) = open(&dirs);
            store.put(0, "k", b"value", 100).expect("put");
            assert_eq!(last_access(&store), 100, "seeded with the write time");
            store.get("k", 500).expect("get");
            assert_eq!(last_access(&store), 100, "within a second of the last update");
            store.get("k", 1_100).expect("get");
            assert_eq!(last_access(&store), 1_100);
            store.locate_value("k", 1_500);
            assert_eq!(last_access(&store), 1_100);
            store.locate_value("k", 2_200);
            assert_eq!(last_access(&store), 2_200);
            store.head("k");
            store.contains("k");
            assert_eq!(last_access(&store), 2_200, "checks are not reads");
        }
        let (store, _) = open(&dirs);
        assert_eq!(last_access(&store), 100, "recovery seeds the write time");
    }

    #[test]
    fn deleted_entries_are_freed_by_the_next_pass() {
        let root = tempfile::tempdir().expect("tempdir");
        let dirs = drives(root.path(), 1);
        let (store, _) = open(&dirs);
        fill(&store, 2); // two segments of five entries, written at 100 and 200
        // One entry in a third, open segment, which leaves room there for the
        // tombstones the deletes append.
        store.put(0, "s2e0", &value(0, 40_000), 300).expect("put");
        for key in ["s0e0", "s0e1", "s0e2", "s0e3", "s0e4", "s1e1", "s1e2", "s2e0"] {
            assert!(store.delete(key, 400).expect("delete"));
        }
        // No pressure and no age limit: only the deletes are freed.
        let fs = FakeFs::new();
        fs.set(&dirs[0], 0.10);
        let report = store.evict(&fs, &CapacityPolicy::default(), 500).expect("evict");
        assert_eq!(report.keys_removed, 0, "deletes are not evictions");
        assert_eq!(report.deleted_freed, 7, "the open segment's delete waits for its seal");
        assert_eq!(report.dropped_segments, 1, "every entry of the first segment was deleted");
        #[cfg(target_os = "linux")]
        assert_eq!(report.punched_bytes, 2 * 45_056, "two neighbours, one punch");
        assert_eq!(
            store.get("s1e3", 0).expect("get").expect("kept").as_slice(),
            &value(3, 40_000)[..],
            "an entry next to the freed ones reads back intact"
        );

        store.seal_open_segments(600).expect("seal");
        let report = store.evict(&fs, &CapacityPolicy::default(), 700).expect("evict");
        assert_eq!(report.deleted_freed, 1, "freed once its segment is sealed");
        assert_eq!(report.dropped_segments, 1, "it held only tombstones besides the deleted entry");
        let report = store.evict(&fs, &CapacityPolicy::default(), 800).expect("evict");
        assert_eq!(report, EvictionReport::default(), "nothing is freed twice");
    }

    /// One sealed segment of 25 small entries (8 KiB each on disk), written
    /// at 400, with every other entry from h01 to h19 deleted: ten ranges
    /// that cannot merge.
    fn deleted_scattered(store: &KvStore) {
        for i in 0..25 {
            store.put(0, &format!("h{i:02}"), &value(i as u8, 4_000), 400).expect("put");
        }
        store.seal_open_segments(400).expect("seal");
        for i in (1..20).step_by(2) {
            assert!(store.delete(&format!("h{i:02}"), 450).expect("delete"));
        }
    }

    #[test]
    fn punches_in_a_recently_read_segment_are_paced() {
        let root = tempfile::tempdir().expect("tempdir");
        let dirs = drives(root.path(), 1);
        let (store, _) = open(&dirs);
        deleted_scattered(&store);
        assert!(store.get("h00", 10_000).expect("get").is_some());
        let fs = FakeFs::new();
        fs.set(&dirs[0], 0.10);
        let policy = CapacityPolicy::default();

        // Read 500 ms ago: eight punches now, two left for later passes.
        let report = store.evict(&fs, &policy, 10_500).expect("evict");
        assert_eq!((report.deleted_freed, report.deferred_punches), (8, 2));
        #[cfg(target_os = "linux")]
        assert_eq!(report.punched_bytes, 8 * 8_192);
        // Still hot: two more, none deferred.
        let report = store.evict(&fs, &policy, 11_000).expect("evict");
        assert_eq!((report.deleted_freed, report.deferred_punches), (2, 0));
        assert_eq!(store.evict(&fs, &policy, 20_000).expect("evict"), EvictionReport::default());
        assert_eq!(store.get("h00", 0).expect("get").expect("kept").as_slice(), &value(0, 4_000)[..]);
    }

    #[test]
    fn a_drive_above_the_emergency_watermark_frees_hot_segments_at_once() {
        let root = tempfile::tempdir().expect("tempdir");
        let dirs = drives(root.path(), 1);
        let (store, _) = open(&dirs);
        // Three older segments eviction can take the space from first...
        fill(&store, 3);
        store.seal_open_segments(50).expect("seal");
        // ...and the hot segment with its ten scattered deletes.
        deleted_scattered(&store);
        assert!(store.get("h00", 10_000).expect("get").is_some());
        let fs = FakeFs::new();
        fs.set(&dirs[0], 0.95);
        // Below 70% takes fifteen 45056-byte entries: the three older
        // segments, emptied and unlinked. The hot segment keeps its live
        // entries, and its deletes are all punched at once.
        let report = store.evict(&fs, &CapacityPolicy::default(), 10_500).expect("evict");
        assert_eq!((report.capacity_entries, report.dropped_segments), (15, 3));
        assert_eq!((report.deleted_freed, report.deferred_punches), (10, 0), "no pacing in an emergency");
        assert!(store.contains("h00") && store.contains("h02"));
    }

    #[test]
    fn a_drive_above_the_emergency_watermark_refuses_writes_until_it_recovers() {
        let root = tempfile::tempdir().expect("tempdir");
        let dirs = drives(root.path(), 1);
        let (store, _) = open(&dirs);
        store.put(0, "only", &value(1, 1_000), 1).expect("put");
        store.replenish_spares(2, 0).expect("spares");
        let fs = FakeFs::new();
        let policy = CapacityPolicy::default();

        // Nothing sealed to drop: still at 95% after the pass.
        fs.set(&dirs[0], 0.95);
        let report = store.evict(&fs, &policy, 10).expect("evict");
        assert_eq!(report.full_drives, vec![0]);
        assert!(store.is_full(0));
        assert!(matches!(store.put(0, "new", b"x", 11), Err(KvError::CacheFull { drive: 0 })));
        assert_eq!(store.put(0, "only", b"x", 11).expect("existing key"), PutOutcome::Exists);
        assert!(store.get("only", 0).expect("get").is_some(), "reads continue");
        assert_eq!(store.replenish_spares(2, 0).expect("spares"), 0, "a full drive gets no spares");

        fs.set(&dirs[0], 0.50);
        assert!(store.evict(&fs, &policy, 12).expect("evict").full_drives.is_empty());
        assert_eq!(store.put(0, "new", b"x", 13).expect("put"), PutOutcome::Written);
    }

    #[test]
    fn idle_entries_are_evicted_even_with_space_left() {
        let root = tempfile::tempdir().expect("tempdir");
        let dirs = drives(root.path(), 1);
        let (store, _) = open(&dirs);
        fill(&store, 3); // segments written at 100, 200, 300; the last stays open
        let fs = FakeFs::new();
        fs.set(&dirs[0], 0.10);
        let policy = CapacityPolicy {
            max_age_ms: Some(1_000),
            ..CapacityPolicy::default()
        };

        let report = store.evict(&fs, &policy, 1_150).expect("evict");
        assert_eq!((report.aged_entries, report.dropped_segments), (5, 1), "only entries written at 100");
        assert!(!store.contains("s0e0") && store.contains("s1e0"));

        // Much later the idle open segment is sealed and ages out too.
        let report = store.evict(&fs, &policy, 10_000).expect("evict");
        assert_eq!((report.aged_entries, report.dropped_segments), (10, 2));
        assert!(store.is_empty());
        assert!(store.segments(0).is_empty());
    }

    #[test]
    fn spares_are_used_for_rotation_and_removed_at_recovery_when_unused() {
        let root = tempfile::tempdir().expect("tempdir");
        let dirs = drives(root.path(), 1);
        let count_files = || std::fs::read_dir(&dirs[0]).expect("read_dir").count();
        {
            let (store, _) = open(&dirs);
            assert_eq!(store.replenish_spares(3, 0).expect("spares"), 3);
            assert_eq!(count_files(), 3);
            store.put(0, "k", b"value", 1).expect("put");
            assert_eq!(count_files(), 3, "the first segment came from the spares");
            assert_eq!(store.replenish_spares(3, 0).expect("spares"), 1);
        }
        let (store, report) = open(&dirs);
        assert_eq!(report.empty_removed, 3, "{report:?}");
        assert_eq!(report.resealed, 1);
        assert_eq!(count_files(), 1);
        assert!(store.get("k", 0).expect("get").is_some());
    }

    #[test]
    fn concurrent_puts_of_one_key_store_it_once() {
        let root = tempfile::tempdir().expect("tempdir");
        let (store, _) = open(&drives(root.path(), 1));
        let store = Arc::new(store);
        let outcomes: Vec<PutOutcome> = std::thread::scope(|scope| {
            // Start every writer before joining any of them.
            let mut handles = Vec::new();
            for i in 0..8 {
                let store = Arc::clone(&store);
                handles.push(scope.spawn(move || store.put(0, "same", &value(i, 5_000), 1).expect("put")));
            }
            handles.into_iter().map(|handle| handle.join().expect("join")).collect()
        });
        assert_eq!(outcomes.iter().filter(|outcome| **outcome == PutOutcome::Written).count(), 1);
        assert_eq!(store.segments(0)[0].entries, 1);
    }

    fn segment_files(dir: &Path) -> usize {
        std::fs::read_dir(dir)
            .map(|entries| {
                entries
                    .filter_map(|entry| entry.ok())
                    .filter(|entry| parse_segment_id(&entry.file_name().to_string_lossy()).is_some())
                    .count()
            })
            .unwrap_or(0)
    }

    #[test]
    fn a_drive_that_cannot_be_read_at_open_starts_down_and_comes_back_empty() {
        let root = tempfile::tempdir().expect("tempdir");
        let dirs = drives(root.path(), 2);
        // A file where drive 1's directory should be: every access fails.
        std::fs::write(&dirs[1], b"not a directory").expect("block drive 1");
        let (store, report) = open(&dirs);
        assert_eq!(report.down_drives, vec![1]);
        assert!(store.is_down(1) && !store.is_down(0));
        assert_eq!(store.down_drives(), vec![1]);

        assert_eq!(store.put(1, "a", b"x", 2_000).expect("put"), PutOutcome::Written);
        assert_eq!(store.head("a").map(|info| info.drive), Some(0), "drive 1's key falls back to drive 0");
        assert!(dirs[0].join(down_marker(1)).exists());
        assert_eq!(store.put(0, "b", b"y", 2_000).expect("put"), PutOutcome::Written);
        assert_eq!(store.get("b", 2_000).expect("get").expect("hit").as_slice(), b"y");
        // The fake filesystem knows only drive 0: a pass that asked about
        // drive 1 would panic.
        let fs = FakeFs::new();
        fs.set(&dirs[0], 0.10);
        let report = store.evict(&fs, &CapacityPolicy::default(), 2_000).expect("evict");
        assert!(report.down_drives.is_empty());
        assert_eq!(store.replenish_spares(1, 2_000).expect("spares"), 1, "no spares on a down drive");

        assert!(store.reprobe_down_drives(1_000 + DRIVE_REPROBE_MS - 1).is_empty(), "too early");
        assert!(store.reprobe_down_drives(1_000 + DRIVE_REPROBE_MS).is_empty(), "still failing");
        assert!(store.is_down(1));
        std::fs::remove_file(&dirs[1]).expect("unblock drive 1");
        assert!(
            store.reprobe_down_drives(1_000 + 2 * DRIVE_REPROBE_MS - 1).is_empty(),
            "probed too recently"
        );
        assert_eq!(store.reprobe_down_drives(1_000 + 2 * DRIVE_REPROBE_MS), vec![1]);
        assert!(store.down_drives().is_empty());
        assert!(!dirs[0].join(down_marker(1)).exists(), "a recovered drive's marker is removed");
        assert_eq!(
            store.get("a", 70_000).expect("get").expect("hit").as_slice(),
            b"x",
            "a fallback entry stays readable"
        );
        assert_eq!(store.put(1, "a", b"z", 70_000).expect("put"), PutOutcome::Exists);
        assert_eq!(store.put(1, "c", b"w", 70_000).expect("put"), PutOutcome::Written);
        assert_eq!(store.head("c").map(|info| info.drive), Some(1));
        assert!(!dirs[1].join(PROBE_FILE).exists(), "the probe cleans up");
    }

    #[test]
    fn a_drive_that_fails_while_serving_drops_its_keys_and_recovers_empty() {
        use std::io::{Error, ErrorKind};
        let root = tempfile::tempdir().expect("tempdir");
        let dirs = drives(root.path(), 2);
        let (store, _) = open(&dirs);
        store.put(0, "a", &value(1, 5_000), 10).expect("put");
        store.put(1, "b", &value(2, 5_000), 10).expect("put");
        store.put(1, "c", &value(3, 5_000), 10).expect("put");
        store.seal_open_segments(20).expect("seal");
        store.replenish_spares(1, 20).expect("spares");

        // Errors about one request leave the drive in service.
        for err in [
            Error::from(ErrorKind::NotFound),
            Error::from_raw_os_error(libc::ENOSPC),
            Error::from_raw_os_error(libc::EINVAL),
        ] {
            assert!(!store.drive_failed(1, &err, 30), "{err}");
        }
        assert!(!store.is_down(1));
        for code in [libc::EIO, libc::ENXIO, libc::ENODEV, libc::EROFS] {
            assert!(is_drive_failure(&Error::from_raw_os_error(code)), "{code}");
        }

        assert!(store.drive_failed(1, &Error::from_raw_os_error(libc::EIO), 30));
        assert!(store.is_down(1));
        assert!(store.get("b", 40).expect("get").is_none(), "a key of a down drive reads as a miss");
        assert!(store.locate_value("c", 40).is_none() && store.head("c").is_none());
        assert_eq!(store.len(), 1);
        assert!(!store.delete("b", 40).expect("delete"));
        assert_eq!(store.put(1, "d", b"x", 40).expect("put"), PutOutcome::Written);
        assert_eq!(store.head("d").map(|info| info.drive), Some(0), "written on the other drive");
        assert!(store.segments(1).is_empty());
        assert_eq!(store.get("a", 40).expect("get").expect("hit").as_slice(), &value(1, 5_000)[..]);
        store.seal_open_segments(40).expect("seal skips the down drive");
        assert!(segment_files(&dirs[1]) > 0, "its files stay until it comes back");

        assert_eq!(store.reprobe_down_drives(30 + DRIVE_REPROBE_MS), vec![1]);
        assert_eq!(segment_files(&dirs[1]), 0, "a drive comes back empty");
        assert!(store.get("b", 40_000).expect("get").is_none());
        assert_eq!(store.put(1, "b", &value(9, 100), 40_000).expect("put"), PutOutcome::Written);
        drop(store);
        // The old value of "b" is gone for good: a reopen finds the new one.
        let (store, report) = open(&dirs);
        assert!(report.down_drives.is_empty());
        assert_eq!(store.get("b", 50_000).expect("get").expect("hit").as_slice(), &value(9, 100)[..]);
        assert!(!store.contains("c"));
        assert_eq!(store.get("d", 50_000).expect("get").expect("hit").as_slice(), b"x");
    }

    #[test]
    fn a_drive_that_was_down_starts_empty_after_a_restart() {
        use std::io::Error;
        let root = tempfile::tempdir().expect("tempdir");
        let dirs = drives(root.path(), 2);
        let (store, _) = open(&dirs);
        store.put(0, "k", b"old", 10).expect("put");
        store.put(0, "gone", b"g", 10).expect("put");
        store.seal_open_segments(20).expect("seal");
        assert!(store.drive_failed(0, &Error::from_raw_os_error(libc::EIO), 30));
        assert!(dirs[1].join(down_marker(0)).exists());
        // Drive 0 never sees this delete; the new value goes to drive 1.
        assert!(!store.delete("k", 40).expect("delete"));
        assert_eq!(store.put(0, "k", b"new", 50).expect("put"), PutOutcome::Written);
        assert_eq!(store.head("k").map(|info| info.drive), Some(1));
        drop(store);

        // The disk comes back with its old segments, before any probe:
        // without the marker, drive 0's "old" would be recovered first.
        let (store, report) = open(&dirs);
        assert_eq!(report.wiped_drives, vec![0]);
        assert!(report.down_drives.is_empty());
        assert_eq!(store.get("k", 60).expect("get").expect("hit").as_slice(), b"new");
        assert!(!store.contains("gone"));
        assert_eq!(segment_files(&dirs[0]), 0);
        assert!(!dirs[1].join(down_marker(0)).exists());
        drop(store);
        let (store, report) = open(&dirs);
        assert!(report.wiped_drives.is_empty(), "the marker is gone once the drive is wiped");

        // A replaced drive: marked, and its directory is not there yet.
        assert!(store.drive_failed(0, &Error::from_raw_os_error(libc::EIO), 70));
        drop(store);
        std::fs::remove_dir_all(&dirs[0]).expect("replace drive 0");
        let (store, report) = open(&dirs);
        assert_eq!((report.wiped_drives, report.down_drives), (vec![0], vec![]));
        assert_eq!(store.put(0, "fresh", b"f", 80).expect("put"), PutOutcome::Written);
        assert_eq!(store.head("fresh").map(|info| info.drive), Some(0));
    }

    #[test]
    fn writes_of_a_down_drive_spread_over_the_others_and_stay_put() {
        let root = tempfile::tempdir().expect("tempdir");
        let dirs = drives(root.path(), 4);
        let (store, _) = open(&dirs);
        assert!(store.mark_down(0, 100));
        let keys: Vec<String> = (0..60).map(|i| format!("key-{i}")).collect();
        let mut per_drive = [0usize; 4];
        for key in &keys {
            assert_eq!(store.put(0, key, key.as_bytes(), 200).expect("put"), PutOutcome::Written);
            let drive = store.head(key).expect("stored").drive;
            assert_eq!(store.fallback_drives(key, 0)[0], drive, "the key's first fallback");
            per_drive[usize::from(drive)] += 1;
        }
        assert_eq!(per_drive[0], 0);
        assert!(per_drive[1..].iter().all(|count| *count > 0), "{per_drive:?}");

        assert_eq!(store.reprobe_down_drives(100 + DRIVE_REPROBE_MS), vec![0]);
        for key in &keys {
            assert_eq!(store.get(key, 40_000).expect("get").expect("hit").as_slice(), key.as_bytes());
        }
        assert_eq!(store.put(0, "after", b"a", 40_000).expect("put"), PutOutcome::Written);
        assert_eq!(store.head("after").map(|info| info.drive), Some(0), "the owner takes writes again");
        drop(store);
        let (store, report) = open(&dirs);
        assert!(report.wiped_drives.is_empty());
        assert!(keys.iter().all(|key| store.contains(key)), "fallback entries survive a restart");

        // With every drive down, the write is refused.
        for drive in 0..4 {
            store.mark_down(drive, 50_000);
        }
        assert!(matches!(store.put(2, "none", b"n", 50_000), Err(KvError::DriveDown { drive: 2 })));
    }

    #[test]
    fn lru_entries_returns_at_most_limit_oldest_entries_in_order() {
        let root = tempfile::tempdir().expect("tempdir");
        let dirs = drives(root.path(), 1);
        let (store, _) = open(&dirs);
        // 6 segments x 5 entries = 30 entries; first 5 segments (25 entries) are sealed.
        fill(&store, 6);
        // Refresh two entries in segment 0 so they move past segment 1.
        assert!(store.get("s0e1", 5_000).expect("get").is_some());
        assert!(store.get("s0e3", 6_000).expect("get").is_some());

        assert!(store.lru_entries(0, 0).is_empty());

        let top5: Vec<String> = store.lru_entries(0, 5).into_iter().map(|(_, key, _)| key).collect();
        assert_eq!(top5, ["s0e0", "s0e2", "s0e4", "s1e0", "s1e1"]);

        let all_sealed = store.lru_entries(0, 100);
        assert_eq!(all_sealed.len(), 25, "open segment entries are excluded");
        assert!(all_sealed.windows(2).all(|pair| {
            let a = (pair[0].0, pair[0].2.segment.id(), pair[0].2.offset);
            let b = (pair[1].0, pair[1].2.segment.id(), pair[1].2.offset);
            a <= b
        }));
    }
}
