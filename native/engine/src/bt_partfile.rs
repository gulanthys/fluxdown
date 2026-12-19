//! BT 部分选择做种的 "parts" 边车（sidecar）。
//!
//! 背景：librqbit 的 `FilesystemStorage::init` 会为 torrent 的**每个**非
//! padding 文件 `create(true)`，与 `only_files` 无关。完成搬移后重启续种
//! （re-add）时 `output_folder` 指向真实 save_dir，于是所有未选文件会以
//! 0 字节占位的形式重建在用户目录里；同时跨文件边界 piece 中未选文件的
//! 字节已随 staging 目录删除，边界 piece 的校验/上传只能拿到零填充。
//!
//! 解法：完成时为每个 BT 任务写一个边车文件（`<task_id>.parts`，与
//! librqbit 会话数据同目录），内容包含：
//!
//! 1. **选中文件映射**：file_id → 最终磁盘路径（save_dir 相对）。搬移会
//!    扁平化/去重/重命名，torrent 内部布局与磁盘布局从此解耦；
//! 2. **边界字节**：跨文件边界 piece 中落在未选文件内的字节区间，从
//!    staging 副产物提取（此时 piece 已整体重哈希通过，字节可信）。
//!
//! 续种 re-add 时注入 [`PartsSeedStorageFactory`] 作为该 torrent 的
//! `storage_factory`：选中文件直接映射到最终路径打开（绝不 create），
//! 未选文件的读取路由到只读边车 blob——磁盘上不再出现任何未选文件，
//! 边界 piece 校验与上传均为真实数据。

use std::any::TypeId;
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::ops::Range;
#[cfg(unix)]
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};

use librqbit::storage::filesystem::FilesystemStorageFactory;
use librqbit::storage::{BoxStorageFactory, StorageFactory, TorrentStorage};
use librqbit::{ManagedTorrentShared, TorrentMetadata};
use serde::{Deserialize, Serialize};

use crate::logger::{log_info, log_warn};

// ---------------------------------------------------------------------------
// 文件格式
// ---------------------------------------------------------------------------
//
//   [0..8)   magic  b"FXPARTS1"
//   [8..12)  header_len: u32 LE
//   [12..12+header_len)  JSON header（PartsHeader）
//   [12+header_len..)    blob（各 SegmentEntry 的字节按 blob_offset 排布）

const PARTS_MAGIC: &[u8; 8] = b"FXPARTS1";
const PARTS_VERSION: u32 = 1;
/// header JSON 长度上限（正常几 KB；超限视为损坏，防解析放大）。
const MAX_HEADER_LEN: u32 = 16 * 1024 * 1024;

/// librqbit 会话持久化目录：`<app_data_dir>/bt_session`（session.json /
/// `{hash}.bitv` / `{hash}.torrent` / dht.json / 边车）。
pub fn persistence_dir(app_data_dir: &str) -> PathBuf {
    PathBuf::from(app_data_dir).join("bt_session")
}

/// 边车文件路径：`<app_data_dir>/bt_session/<task_id>.parts`。
/// 与 librqbit 会话数据（session.json / {hash}.bitv / dht.json）同目录，
/// task_id 为 UUID，不会与上述文件名冲突。
pub fn sidecar_path(app_data_dir: &str, task_id: &str) -> PathBuf {
    persistence_dir(app_data_dir).join(format!("{task_id}.parts"))
}

#[derive(Serialize, Deserialize, Debug, Clone)]
struct PartsHeader {
    version: u32,
    /// torrent info-hash（hex），加载时与 re-add 的种子交叉校验。
    info_hash: String,
    piece_length: u32,
    total_length: u64,
    selected: Vec<SelectedEntry>,
    segments: Vec<SegmentEntry>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
struct SelectedEntry {
    file_id: usize,
    /// save_dir 相对路径，`/` 分隔（跨平台稳定；加载时逐组件校验）。
    rel_path: String,
    len: u64,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
struct SegmentEntry {
    file_id: usize,
    /// 区间在该文件内的起始偏移。
    offset: u64,
    len: u64,
    /// 区间数据在 blob 内的偏移（相对 blob 起点）。
    blob_offset: u64,
}

// ---------------------------------------------------------------------------
// 完成时：边界区间计算 + 边车写入
// ---------------------------------------------------------------------------

/// 写边车所需的单文件元数据快照（index == librqbit file_id）。
#[derive(Debug, Clone)]
pub struct PartsFileMeta {
    /// torrent 内相对路径（staging 布局与之一致，用于提取副产物）。
    pub relative_path: PathBuf,
    pub len: u64,
    pub offset_in_torrent: u64,
    pub piece_range: Range<u32>,
    pub padding: bool,
}

/// 与未选文件共享的 piece 必然也是某个选中文件的首或尾 piece。
fn selected_edges<'a>(ranges: impl Iterator<Item = &'a Range<u32>>) -> HashSet<u32> {
    ranges
        .filter(|range| !range.is_empty())
        .flat_map(|range| [range.start, range.end - 1])
        .collect()
}

/// 调用方已校验文件范围。只取首尾与选中文件共享的区间，同一 piece 只取一次。
fn shared_ranges<'a>(
    offset: u64,
    len: u64,
    pieces: &Range<u32>,
    piece_length: u32,
    edges: &'a HashSet<u32>,
) -> impl Iterator<Item = (u64, u64)> + 'a {
    let first = pieces.start;
    let last = pieces.end.saturating_sub(1);
    let nonempty = len != 0 && !pieces.is_empty();
    [Some(first), (last != first).then_some(last)]
        .into_iter()
        .flatten()
        .filter(move |p| nonempty && edges.contains(p))
        .map(move |p| {
            let piece_start = u64::from(p) * u64::from(piece_length);
            let start = piece_start.max(offset);
            let end = (piece_start + u64::from(piece_length)).min(offset + len);
            (start - offset, end - start)
        })
}

fn boundary_segments(
    files: &[PartsFileMeta],
    selected: &HashSet<usize>,
    piece_length: u32,
    total_length: u64,
) -> Result<Vec<(usize, u64, u64)>, String> {
    if piece_length == 0 {
        return Err("zero piece length".to_string());
    }
    let edges = selected_edges(selected.iter().map(|&id| &files[id].piece_range));
    let mut out = Vec::new();
    let mut cursor = 0u64;
    for (id, f) in files.iter().enumerate() {
        let end = cursor.checked_add(f.len).ok_or("file extent overflow")?;
        let piece = u64::from(piece_length);
        if f.offset_in_torrent != cursor
            || end > total_length
            || (f.len != 0
                && (u64::from(f.piece_range.start) != cursor / piece
                    || u64::from(f.piece_range.end) != end.div_ceil(piece)))
        {
            return Err(format!("invalid torrent extent for file_id {id}"));
        }
        if !selected.contains(&id) && !f.padding {
            for (offset, len) in shared_ranges(cursor, f.len, &f.piece_range, piece_length, &edges)
            {
                out.push((id, offset, len));
            }
        }
        cursor = end;
    }
    if cursor != total_length {
        return Err("torrent length mismatch".to_string());
    }
    Ok(out)
}

/// 边车写入请求（完成路径在 piece 重哈希通过后、staging 删除前构造）。
pub struct SidecarWriteRequest {
    pub sidecar_path: PathBuf,
    pub info_hash_hex: String,
    pub piece_length: u32,
    pub total_length: u64,
    /// 全部文件的元数据快照，index == file_id。
    pub files: Vec<PartsFileMeta>,
    /// (file_id, 最终磁盘绝对路径)，仅选中的非 padding 文件。
    pub selected: Vec<(usize, PathBuf)>,
    pub save_dir: PathBuf,
    pub stage_dir: PathBuf,
}

/// 把 dst 绝对路径规约为 save_dir 相对、`/` 分隔的字符串。
fn rel_path_string(dst: &Path, save_dir: &Path) -> Result<String, String> {
    let rel = dst
        .strip_prefix(save_dir)
        .map_err(|_| format!("dst '{}' not under save_dir", dst.display()))?;
    let mut parts: Vec<String> = Vec::new();
    for comp in rel.components() {
        match comp {
            std::path::Component::Normal(s) => {
                let s = s
                    .to_str()
                    .ok_or_else(|| format!("non-utf8 path component in '{}'", rel.display()))?;
                if s.contains(['\\', ':', '\0']) {
                    return Err(format!("unsafe path component in '{}'", rel.display()));
                }
                parts.push(s.to_string());
            }
            other => {
                return Err(format!("unexpected path component {other:?}"));
            }
        }
    }
    if parts.is_empty() {
        return Err("empty relative path".to_string());
    }
    Ok(parts.join("/"))
}

/// 校验并还原 save_dir 相对路径。逐组件词法校验（拒绝 `..`/盘符/分隔符），
/// 防止损坏或被篡改的边车把文件映射到 save_dir 之外。
fn resolve_rel_path(rel: &str, save_dir: &Path) -> Result<PathBuf, String> {
    let mut path = save_dir.to_path_buf();
    let mut any = false;
    for comp in rel.split('/') {
        if comp.is_empty() || comp == "." || comp == ".." || comp.contains(['\\', ':', '\0']) {
            return Err(format!("unsafe path component '{comp}' in '{rel}'"));
        }
        path.push(comp);
        any = true;
    }
    if !any {
        return Err("empty relative path".to_string());
    }
    Ok(path)
}

/// 最终路径按完整相对路径去重；不同目录允许同名文件。
fn unselected_length(selected: &[SelectedEntry], total_length: u64) -> Result<u64, String> {
    if selected.is_empty() {
        return Err("sidecar has no selected files".to_string());
    }
    let mut paths = HashSet::with_capacity(selected.len());
    let mut remaining = total_length;
    for entry in selected {
        if !paths.insert(&entry.rel_path) {
            return Err(format!("duplicate selected path '{}'", entry.rel_path));
        }
        remaining = remaining
            .checked_sub(entry.len)
            .ok_or("selected files exceed torrent length")?;
    }
    Ok(remaining)
}

/// 完成时写边车：提取边界字节 + 记录选中文件映射。
///
/// 同步阻塞 I/O——调用方须置于 `spawn_blocking`。写入走临时文件 + rename，
/// 失败只影响下次续种的体验（回退到无边车的旧行为），不阻塞完成。
/// 返回写入的边界区间数。
pub fn write_sidecar(req: &SidecarWriteRequest) -> Result<usize, String> {
    let mut selected_ids = HashSet::with_capacity(req.selected.len());
    let mut selected_entries: Vec<SelectedEntry> = Vec::with_capacity(req.selected.len());
    for (id, dst) in &req.selected {
        let meta = req
            .files
            .get(*id)
            .ok_or_else(|| format!("selected file_id {id} out of range"))?;
        if meta.padding || !selected_ids.insert(*id) {
            return Err(format!("padding or duplicate selected file_id {id}"));
        }
        selected_entries.push(SelectedEntry {
            file_id: *id,
            rel_path: rel_path_string(dst, &req.save_dir)?,
            len: meta.len,
        });
    }

    unselected_length(&selected_entries, req.total_length)?;
    let segs = boundary_segments(
        &req.files,
        &selected_ids,
        req.piece_length,
        req.total_length,
    )?;

    // blob 偏移：按区间顺序累加。
    let mut segment_entries: Vec<SegmentEntry> = Vec::with_capacity(segs.len());
    let mut blob_cursor: u64 = 0;
    for (id, offset, len) in &segs {
        segment_entries.push(SegmentEntry {
            file_id: *id,
            offset: *offset,
            len: *len,
            blob_offset: blob_cursor,
        });
        blob_cursor += *len;
    }

    let header = PartsHeader {
        version: PARTS_VERSION,
        info_hash: req.info_hash_hex.clone(),
        piece_length: req.piece_length,
        total_length: req.total_length,
        selected: selected_entries,
        segments: segment_entries,
    };
    let header_json = serde_json::to_vec(&header).map_err(|e| format!("serialize header: {e}"))?;
    let header_len = u32::try_from(header_json.len()).map_err(|_| "header too large")?;
    if header_len > MAX_HEADER_LEN {
        return Err("header too large".to_string());
    }

    let parent = req.sidecar_path.parent().ok_or("invalid sidecar path")?;
    crate::output::ensure_dir_sync(parent).map_err(|e| e.to_string())?;
    let mut out = tempfile::NamedTempFile::new_in(parent)
        .map_err(|e| format!("create parts file in '{}': {e}", parent.display()))?;
    let write_err = |e: std::io::Error| format!("write '{}': {e}", req.sidecar_path.display());
    out.write_all(PARTS_MAGIC).map_err(write_err)?;
    out.write_all(&header_len.to_le_bytes())
        .map_err(write_err)?;
    out.write_all(&header_json).map_err(write_err)?;

    // 逐区间从 staging 副产物拷贝字节。piece 重哈希已通过，读失败即异常，
    // 整体放弃（不写半截边车）。
    let mut copy_buf = vec![0u8; blob_cursor.min(256 * 1024) as usize];
    for (id, offset, len) in &segs {
        let meta = &req.files[*id];
        let src_path = req.stage_dir.join(&meta.relative_path);
        let mut src = File::open(&src_path)
            .map_err(|e| format!("open staging '{}': {e}", src_path.display()))?;
        src.seek(SeekFrom::Start(*offset))
            .map_err(|e| format!("seek staging '{}': {e}", src_path.display()))?;
        let mut remaining = *len;
        while remaining > 0 {
            let chunk = usize::try_from(remaining.min(copy_buf.len() as u64))
                .map_err(|_| "chunk overflow".to_string())?;
            src.read_exact(&mut copy_buf[..chunk])
                .map_err(|e| format!("read staging '{}': {e}", src_path.display()))?;
            out.write_all(&copy_buf[..chunk]).map_err(write_err)?;
            remaining -= chunk as u64;
        }
    }
    out.as_file().sync_all().map_err(write_err)?;
    out.persist(&req.sidecar_path)
        .map_err(|e| format!("persist '{}': {e}", req.sidecar_path.display()))?;
    Ok(segs.len())
}

/// 删除任务的边车文件（NotFound 静默）。
pub fn remove_sidecar(path: &Path) {
    match std::fs::remove_file(path) {
        Ok(()) => log_info!("[BT] removed parts sidecar {}", path.display()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => log_warn!(
            "[BT] failed to remove parts sidecar {}: {e}",
            path.display()
        ),
    }
}

// ---------------------------------------------------------------------------
// 续种时：边车加载 + 自定义 storage
// ---------------------------------------------------------------------------

/// blob 内一个已提取区间（blob_pos 为边车文件内的绝对偏移）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SegSpec {
    offset: u64,
    len: u64,
    blob_pos: u64,
}

struct SeedLayout {
    /// 与解析头部相同的打开对象；不能按文件名重新打开另一代边车。
    blob: Option<File>,
    info_hash: String,
    piece_length: u32,
    total_length: u64,
    /// file_id → (最终磁盘绝对路径, 成员长度)。
    selected: HashMap<usize, (PathBuf, u64)>,
    /// file_id → 边界区间（按 offset 升序）。
    parts: HashMap<usize, Vec<SegSpec>>,
    max_file_id: usize,
}

/// 从边车构建的做种 storage 工厂。注入 `AddTorrentOptions.storage_factory`
/// 后，该 torrent 的所有文件 I/O 都不再经过 librqbit 的 FilesystemStorage。
#[derive(Clone)]
pub struct PartsSeedStorageFactory {
    inner: Arc<SeedLayout>,
}

/// 读取边车并构建 storage 工厂。
///
/// - 文件不存在 → `Ok(None)`（老任务/全选任务，按平台默认的续种方式打开原路径）；
/// - 存在但损坏/不安全 → `Err`（调用方记日志后按平台默认的续种方式打开原路径）。
pub fn load_seed_factory(
    sidecar_path: &Path,
    save_dir: &Path,
) -> Result<Option<PartsSeedStorageFactory>, String> {
    Ok(
        load_seed_layout(sidecar_path, save_dir)?.map(|layout| PartsSeedStorageFactory {
            inner: Arc::new(layout),
        }),
    )
}

/// 读取边车的只读视图（完整性校验用），语义同 [`load_seed_factory`]。
pub fn load_sidecar_layout(
    sidecar_path: &Path,
    save_dir: &Path,
) -> Result<Option<SidecarLayout>, String> {
    Ok(load_seed_layout(sidecar_path, save_dir)?.map(|inner| SidecarLayout { inner }))
}

/// 边车的只读视图：选中文件的最终路径 + 未选文件的边界字节。
pub struct SidecarLayout {
    inner: SeedLayout,
}

impl SidecarLayout {
    /// 写入边车时记录的 info-hash（hex，可能为空）。
    pub fn info_hash(&self) -> &str {
        &self.inner.info_hash
    }

    pub(crate) fn selected_count(&self) -> usize {
        self.inner.selected.len()
    }

    /// 选中文件 `file_id` 的最终磁盘路径。
    pub fn selected_path(&self, file_id: usize) -> Option<&Path> {
        self.inner
            .selected
            .get(&file_id)
            .map(|(path, _)| path.as_path())
    }

    /// 交接已校验的边界字节读取器，无区间时不保留文件句柄。
    pub fn into_boundary_reader(self) -> std::io::Result<BoundaryReader> {
        Ok(BoundaryReader {
            blob: self.inner.blob,
            total_length: self.inner.total_length,
            parts: self.inner.parts,
        })
    }
}

/// 未选文件边界字节的只读来源（边车 blob）。
pub struct BoundaryReader {
    blob: Option<File>,
    total_length: u64,
    parts: HashMap<usize, Vec<SegSpec>>,
}

impl BoundaryReader {
    /// 完整性校验不能把做种时允许的零填充空洞当作真实边界数据。
    pub(crate) fn covers(&self, file_id: usize, offset: u64, len: u64) -> bool {
        let Some(end) = offset.checked_add(len) else {
            return false;
        };
        if end > self.total_length {
            return false;
        }
        if len == 0 {
            return true;
        }
        let Some(segments) = self.parts.get(&file_id) else {
            return false;
        };
        let mut cursor = offset;
        for seg in segments {
            if seg.offset > cursor {
                return false;
            }
            // 加载时已检查末端不溢出且区间按起点递增。
            cursor = cursor.max(seg.offset + seg.len);
            if cursor >= end {
                return true;
            }
        }
        false
    }

    /// 读取未选文件 `file_id` 的 `[offset, offset+buf.len())`；未提取的空洞零填充
    /// （需要的边界 piece 不会落在空洞上，落上即哈希不符）。
    pub fn read(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        anyhow::ensure!(
            offset <= self.total_length && buf.len() as u64 <= self.total_length - offset,
            "boundary read exceeds torrent length"
        );
        let segments = self.parts.get(&file_id).map_or(&[][..], Vec::as_slice);
        match &self.blob {
            Some(blob) => read_parts_ranges(blob, segments, offset, buf).map(|_| ()),
            None => {
                buf.fill(0);
                Ok(())
            }
        }
    }
}

fn load_seed_layout(sidecar_path: &Path, save_dir: &Path) -> Result<Option<SeedLayout>, String> {
    let mut f = match fluxdown_storage_guard::open_regular(sidecar_path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(format!("open '{}': {e}", sidecar_path.display())),
    };
    let read_err = |e: std::io::Error| format!("read '{}': {e}", sidecar_path.display());
    let mut magic = [0u8; 8];
    f.read_exact(&mut magic).map_err(read_err)?;
    if &magic != PARTS_MAGIC {
        return Err("bad magic".to_string());
    }
    let mut len_buf = [0u8; 4];
    f.read_exact(&mut len_buf).map_err(read_err)?;
    let header_len = u32::from_le_bytes(len_buf);
    if header_len == 0 || header_len > MAX_HEADER_LEN {
        return Err(format!("bad header length {header_len}"));
    }
    let mut header_buf = vec![0u8; header_len as usize];
    f.read_exact(&mut header_buf).map_err(read_err)?;
    let header: PartsHeader =
        serde_json::from_slice(&header_buf).map_err(|e| format!("parse header: {e}"))?;
    if header.version != PARTS_VERSION {
        return Err(format!("unsupported version {}", header.version));
    }
    let blob_base = 12u64 + u64::from(header_len);
    let file_len = f
        .metadata()
        .map_err(|e| format!("stat '{}': {e}", sidecar_path.display()))?
        .len();
    let blob_len = file_len.checked_sub(blob_base).ok_or("truncated header")?;
    if header.piece_length == 0 {
        return Err("zero piece length".to_string());
    }
    let mut remaining = unselected_length(&header.selected, header.total_length)?;
    let mut selected = HashMap::with_capacity(header.selected.len());
    let mut max_file_id = 0usize;
    for entry in &header.selected {
        let path = resolve_rel_path(&entry.rel_path, save_dir)?;
        if selected.insert(entry.file_id, (path, entry.len)).is_some() {
            return Err(format!("duplicate selected file_id {}", entry.file_id));
        }
        max_file_id = max_file_id.max(entry.file_id);
    }
    let mut parts: HashMap<usize, Vec<SegSpec>> = HashMap::new();
    let mut blob_cursor = 0;
    for entry in &header.segments {
        if selected.contains_key(&entry.file_id) {
            return Err(format!("segment for selected file_id {}", entry.file_id));
        }
        if entry.len == 0 || entry.len > u64::from(header.piece_length) {
            return Err(format!("invalid boundary length {}", entry.len));
        }
        // v1 按写入顺序紧密排布，不能重叠、越界或留下无归属字节。
        if entry.blob_offset != blob_cursor || entry.len > blob_len - blob_cursor {
            return Err(format!("invalid blob range for file_id {}", entry.file_id));
        }
        blob_cursor += entry.len;
        let end = entry
            .offset
            .checked_add(entry.len)
            .ok_or("file range overflow")?;
        let segs = parts.entry(entry.file_id).or_default();
        let previous_end = match segs.as_slice() {
            [] => 0,
            [first] if first.offset == 0 && first.len <= entry.offset => first.len,
            _ => {
                return Err(format!(
                    "invalid boundary ranges for file_id {}",
                    entry.file_id
                ));
            }
        };
        // 未持有种子元数据时，每个未选文件至少占用其最后区间的末端偏移。
        remaining = remaining
            .checked_sub(end - previous_end)
            .ok_or("boundary ranges exceed torrent length")?;
        max_file_id = max_file_id.max(entry.file_id);
        segs.push(SegSpec {
            offset: entry.offset,
            len: entry.len,
            blob_pos: blob_base + entry.blob_offset,
        });
    }
    if blob_cursor != blob_len {
        return Err("unexpected trailing blob data".to_string());
    }

    Ok(Some(SeedLayout {
        blob: (!parts.is_empty()).then_some(f),
        info_hash: header.info_hash,
        piece_length: header.piece_length,
        total_length: header.total_length,
        selected,
        parts,
        max_file_id,
    }))
}

/// 把工厂装箱为 `BoxStorageFactory` 的自定义包装。
///
/// 不用 librqbit 的 `StorageFactoryExt::boxed()`，因为 JSON session
/// 持久化（`update_db`）按 TypeId 白名单只接受 `FilesystemStorageFactory`，
/// 其余 storage 在 `add_torrent` 时直接整体失败（"storages other than
/// FilesystemStorageFactory are not supported"）。持久化对 storage 的
/// 全部依赖只是这个类型判断——序列化内容（trackers/info_hash/only_files/
/// paused/output_folder + 种子字节文件）与 storage 实现无关，因此这里在
/// `is_type_id` 上报 `FilesystemStorageFactory` 的 TypeId 以通过白名单。
///
/// 安全性：唯一消费该持久化条目的是 librqbit 启动时的会话恢复（用默认
/// FilesystemStorage 重建），而 FluxDown 每次启动都在创建会话**之前**
/// 删除 session.json（`clear_stale_session_state`），恢复路径从不会
/// 消费这些条目；即便极端情况下被恢复，也只是回退到默认 storage 的
/// 降级行为（重建占位文件），不会破坏数据。
#[derive(Clone)]
enum FsMasqueradeFactory {
    Sidecar(PartsSeedStorageFactory),
    OriginalPaths {
        selected: Option<Vec<usize>>,
        proof: Option<crate::bt_local_seed::MountProof>,
    },
}

impl StorageFactory for FsMasqueradeFactory {
    type Storage = Box<dyn TorrentStorage>;

    fn create(
        &self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<Self::Storage> {
        match self {
            Self::Sidecar(factory) => Ok(Box::new(factory.create(shared, metadata)?)),
            Self::OriginalPaths { selected, proof } => {
                let mut storage =
                    PartsSeedStorage::from_paths(shared, metadata, selected.as_deref())?;
                if let Some(proof) = proof {
                    storage.mount = SeedMount::Local(Some(proof.clone()));
                }
                Ok(Box::new(storage))
            }
        }
    }

    fn is_type_id(&self, type_id: TypeId) -> bool {
        type_id == TypeId::of::<FilesystemStorageFactory>()
            || type_id == TypeId::of::<PartsSeedStorageFactory>()
    }

    fn clone_box(&self) -> BoxStorageFactory {
        Box::new(self.clone())
    }
}

pub(crate) fn original_paths_seed_factory(selected: Option<Vec<usize>>) -> BoxStorageFactory {
    // rqbit 可在另一线程创建、初始化 storage；只在工厂创建时读取任务上下文。
    Box::new(FsMasqueradeFactory::OriginalPaths {
        selected,
        proof: crate::bt_local_seed::mount_proof(),
    })
}

impl PartsSeedStorageFactory {
    pub(crate) fn matches_selection(&self, selected: &[usize]) -> bool {
        self.inner.selected.len() == selected.len()
            && selected
                .iter()
                .all(|id| self.inner.selected.contains_key(id))
    }

    /// 供注入 `AddTorrentOptions.storage_factory`。
    pub fn into_boxed(self) -> BoxStorageFactory {
        Box::new(FsMasqueradeFactory::Sidecar(self))
    }
}

impl StorageFactory for PartsSeedStorageFactory {
    type Storage = PartsSeedStorage;

    fn create(
        &self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<PartsSeedStorage> {
        let torrent_hash = shared.info_hash.as_string();
        if !self.inner.info_hash.is_empty()
            && !self.inner.info_hash.eq_ignore_ascii_case(&torrent_hash)
        {
            anyhow::bail!(
                "parts sidecar info-hash mismatch ({} != {})",
                self.inner.info_hash,
                torrent_hash
            );
        }
        let n = metadata.file_infos.len();
        if self.inner.max_file_id >= n {
            anyhow::bail!(
                "parts sidecar references file_id {} but torrent has {} files",
                self.inner.max_file_id,
                n
            );
        }
        anyhow::ensure!(
            self.inner.piece_length == metadata.lengths().default_piece_length()
                && self.inner.total_length == metadata.lengths().total_length(),
            "parts sidecar torrent length or piece length mismatch"
        );
        let edges = selected_edges(
            self.inner
                .selected
                .keys()
                .map(|&id| &metadata.file_infos[id].piece_range),
        );
        let mut slots = Vec::with_capacity(n);
        for (id, fi) in metadata.file_infos.iter().enumerate() {
            slots.push(self.inner.slot(
                id,
                fi.attrs.padding,
                fi.offset_in_torrent,
                fi.len,
                &fi.piece_range,
                &edges,
            )?);
        }
        self.inner.storage(slots)
    }

    fn clone_box(&self) -> BoxStorageFactory {
        self.clone().into_boxed()
    }
}

impl SeedLayout {
    fn storage(&self, slots: Vec<Slot>) -> anyhow::Result<PartsSeedStorage> {
        let blob = self.blob.as_ref().map(File::try_clone).transpose()?;
        Ok(PartsSeedStorage::new(slots, blob))
    }

    /// v1 没有保存所有未选成员的长度，必须用真实种子核对完整的边界集合。
    fn slot(
        &self,
        id: usize,
        padding: bool,
        offset: u64,
        len: u64,
        pieces: &Range<u32>,
        edges: &HashSet<u32>,
    ) -> anyhow::Result<Slot> {
        if padding {
            anyhow::ensure!(
                !self.selected.contains_key(&id) && !self.parts.contains_key(&id),
                "parts sidecar references padding file {id}"
            );
            return Ok(Slot::Padding);
        }
        if let Some((path, expected)) = self.selected.get(&id) {
            anyhow::ensure!(*expected == len, "selected file {id} length mismatch");
            return Ok(Slot::Selected {
                path: path.clone(),
                file: RwLock::new(None),
            });
        }
        let segments = self.parts.get(&id).map_or(&[][..], Vec::as_slice);
        let expected = shared_ranges(offset, len, pieces, self.piece_length, edges);
        anyhow::ensure!(
            expected.eq(segments.iter().map(|s| (s.offset, s.len))),
            "parts sidecar boundary mismatch for file {id}"
        );
        Ok(Slot::Parts {
            len,
            segments: Arc::from(segments),
        })
    }
}

enum Slot {
    Selected {
        path: PathBuf,
        file: RwLock<Option<File>>,
    },
    Parts {
        len: u64,
        segments: Arc<[SegSpec]>,
    },
    Padding,
}

enum SeedMount {
    Ordinary,
    // None 表示只允许沿用已打开的句柄，不能退回普通续种重新按路径打开。
    Local(Option<crate::bt_local_seed::MountProof>),
}

/// 做种专用 storage：选中文件按边车映射的最终路径打开（绝不创建），
/// 未选文件路由到边车 blob，padding 恒零。
pub struct PartsSeedStorage {
    slots: Vec<Slot>,
    mount: SeedMount,
    blob: RwLock<Option<File>>,
    warned_uncovered: AtomicBool,
}

fn poisoned() -> anyhow::Error {
    anyhow::anyhow!("parts storage lock poisoned")
}

/// 严格定位读：短读视为错误（librqbit Windows 端的 seek_read 宽容短读，
/// 这里不复刻该缺陷）。
fn pread_file(f: &File, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
    #[cfg(target_family = "unix")]
    {
        f.read_exact_at(buf, offset)?;
        Ok(())
    }
    #[cfg(target_family = "windows")]
    {
        use std::os::windows::fs::FileExt;
        let mut done = 0usize;
        while done < buf.len() {
            let n = f.seek_read(&mut buf[done..], offset + done as u64)?;
            if n == 0 {
                anyhow::bail!("short read at offset {}", offset + done as u64);
            }
            done += n;
        }
        Ok(())
    }
}

/// 从 blob 区间集合中读取 `[offset, offset+buf.len())`。
/// 未覆盖的空洞零填充；返回是否出现过空洞。
///
/// 空洞并非必然异常：初始全量校验会哈希未选文件的内部 piece（不在
/// needed 集合内，哈希不匹配只是标记为「没有」），此时读到的正是空洞。
fn read_parts_ranges(
    blob: &File,
    segments: &[SegSpec],
    offset: u64,
    buf: &mut [u8],
) -> anyhow::Result<bool> {
    let end = offset
        .checked_add(buf.len() as u64)
        .ok_or_else(|| anyhow::anyhow!("parts request range overflow"))?;
    let mut cur = offset;
    let mut had_gap = false;
    for seg in segments {
        let seg_end = seg.offset + seg.len;
        if seg_end <= cur {
            continue;
        }
        if seg.offset >= end {
            break;
        }
        if seg.offset > cur {
            let gap_end = seg.offset.min(end);
            let (a, b) = (
                usize::try_from(cur - offset)?,
                usize::try_from(gap_end - offset)?,
            );
            buf[a..b].fill(0);
            had_gap = true;
            cur = gap_end;
            if cur >= end {
                break;
            }
        }
        let take_end = seg_end.min(end);
        if take_end > cur {
            let (a, b) = (
                usize::try_from(cur - offset)?,
                usize::try_from(take_end - offset)?,
            );
            pread_file(blob, seg.blob_pos + (cur - seg.offset), &mut buf[a..b])?;
            cur = take_end;
        }
        if cur >= end {
            break;
        }
    }
    if cur < end {
        let a = usize::try_from(cur - offset)?;
        buf[a..].fill(0);
        had_gap = true;
    }
    Ok(had_gap)
}

impl PartsSeedStorage {
    fn new(slots: Vec<Slot>, blob: Option<File>) -> Self {
        Self {
            slots,
            mount: SeedMount::Ordinary,
            blob: RwLock::new(blob),
            warned_uncovered: AtomicBool::new(false),
        }
    }

    fn original_slot(
        id: usize,
        selected: Option<&HashSet<usize>>,
        len: u64,
        path: PathBuf,
    ) -> Slot {
        // 文件存在不能证明归属；未选成员绝不打开、上传或删除同名邻居。
        if selected.is_some_and(|ids| !ids.contains(&id)) {
            Slot::Parts {
                len,
                segments: Arc::default(),
            }
        } else {
            Slot::Selected {
                path,
                file: RwLock::new(None),
            }
        }
    }

    pub(crate) fn from_paths(
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
        selected: Option<&[usize]>,
    ) -> anyhow::Result<Self> {
        let folder = shared.output_folder();
        let selected = selected
            .map(|ids| {
                let mut members = HashSet::with_capacity(ids.len());
                for &id in ids {
                    anyhow::ensure!(
                        metadata
                            .file_infos
                            .get(id)
                            .is_some_and(|fi| !fi.attrs.padding)
                            && members.insert(id),
                        "invalid or duplicate selected file_id {id}"
                    );
                }
                Ok::<_, anyhow::Error>(members)
            })
            .transpose()?;
        let mut slots = Vec::with_capacity(metadata.file_infos.len());
        for (id, info) in metadata.file_infos.iter().enumerate() {
            if info.attrs.padding {
                slots.push(Slot::Padding);
                continue;
            }
            let rel = shared
                .file_relative_path(metadata, id)
                .ok_or_else(|| anyhow::anyhow!("missing torrent file {id}"))?;
            anyhow::ensure!(
                crate::bt_downloader::torrent_relative_path_is_safe(&rel, cfg!(windows)),
                "unsafe torrent path: {}",
                rel.display()
            );
            slots.push(Self::original_slot(
                id,
                selected.as_ref(),
                info.len,
                folder.join(rel),
            ));
        }
        Ok(Self::new(slots, None))
    }

    fn warn_uncovered_once(&self, file_id: usize, offset: u64, len: usize, op: &str) {
        if !self.warned_uncovered.swap(true, Ordering::Relaxed) {
            log_info!(
                "[BT] parts storage: {op} outside extracted ranges (file_id={file_id} offset={offset} len={len}) — zero-filled (expected for non-needed pieces during full recheck)"
            );
        }
    }

    fn blob_read<R>(&self, f: impl FnOnce(&File) -> anyhow::Result<R>) -> anyhow::Result<R> {
        let guard = self.blob.read().map_err(|_| poisoned())?;
        let file = guard
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("parts blob not opened (storage taken?)"))?;
        f(file)
    }

    fn init_selected(&mut self) -> anyhow::Result<()> {
        let SeedMount::Local(proof) = &mut self.mount else {
            return Self::open_selected(&self.slots, None);
        };
        let proof = proof
            .take()
            .ok_or_else(|| anyhow::anyhow!("local seed storage cannot be reopened"))?;
        // 失败时丢弃整组句柄；不能读取部分通过的成员，也不能再次领取证明。
        let slots = std::mem::take(&mut self.slots);
        Self::open_selected(&slots, Some(proof))?;
        self.slots = slots;
        Ok(())
    }

    fn open_selected(
        slots: &[Slot],
        proof: Option<crate::bt_local_seed::MountProof>,
    ) -> anyhow::Result<()> {
        let mut claimed = proof.map(|proof| proof.claim()).transpose()?;
        // 选中文件：只打开、绝不创建。缺失/被移动 → 直接失败，续种走
        // 「本地数据不完整」的既有失败路径，不落任何新文件。
        for slot in slots {
            if let Slot::Selected { path, file } = slot {
                let f = fluxdown_storage_guard::open_regular(path)
                    .map_err(|e| anyhow::anyhow!("open final file '{}': {e}", path.display()))?;
                fluxdown_storage_guard::single_identity(&f)?;
                if let Some(claimed) = &mut claimed {
                    claimed.verify_opened(path, &f)?;
                }
                *file.write().map_err(|_| poisoned())? = Some(f);
            }
        }
        if let Some(claimed) = claimed {
            claimed.finish()?;
        }
        Ok(())
    }
}

impl TorrentStorage for PartsSeedStorage {
    fn init(
        &mut self,
        _shared: &ManagedTorrentShared,
        _metadata: &TorrentMetadata,
    ) -> anyhow::Result<()> {
        self.init_selected()
    }

    fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        match self.slots.get(file_id) {
            Some(Slot::Selected { file, path }) => {
                let guard = file.read().map_err(|_| poisoned())?;
                let f = guard
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("file '{}' not opened", path.display()))?;
                pread_file(f, offset, buf)
            }
            Some(Slot::Parts { len, segments }) => {
                anyhow::ensure!(
                    offset <= *len && buf.len() as u64 <= *len - offset,
                    "boundary read exceeds file {file_id}"
                );
                if segments.is_empty() {
                    buf.fill(0);
                    return Ok(());
                }
                let had_gap =
                    self.blob_read(|blob| read_parts_ranges(blob, segments, offset, buf))?;
                if had_gap {
                    self.warn_uncovered_once(file_id, offset, buf.len(), "read");
                }
                Ok(())
            }
            Some(Slot::Padding) => {
                buf.fill(0);
                Ok(())
            }
            None => anyhow::bail!("no such file_id {file_id}"),
        }
    }

    fn pwrite_all(&self, _file_id: usize, _offset: u64, _buf: &[u8]) -> anyhow::Result<()> {
        anyhow::bail!("completed torrent storage is read-only")
    }

    fn remove_file(&self, file_id: usize, _filename: &Path) -> anyhow::Result<()> {
        // Only the manager's retirement permit can authorize removal.
        anyhow::ensure!(
            !matches!(self.slots.get(file_id), Some(Slot::Selected { .. })),
            "completed torrent storage is read-only"
        );
        Ok(())
    }

    fn remove_directory_if_empty(&self, _path: &Path) -> anyhow::Result<()> {
        // librqbit 传入的是 torrent 内部布局的目录，与磁盘实际布局
        //（扁平化/重命名后）无对应关系；不做任何删除。
        Ok(())
    }

    fn file_length(&self, file_id: usize) -> anyhow::Result<Option<u64>> {
        match self.slots.get(file_id) {
            Some(Slot::Selected { file, path }) => {
                let guard = file.read().map_err(|_| poisoned())?;
                let file = guard
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("file '{}' not opened", path.display()))?;
                Ok(Some(file.metadata()?.len()))
            }
            // Neither boundary fragments nor padding represent a complete file on disk.
            Some(Slot::Parts { .. } | Slot::Padding) => Ok(None),
            None => anyhow::bail!("no such file_id {file_id}"),
        }
    }

    fn ensure_file_length(&self, file_id: usize, len: u64) -> anyhow::Result<()> {
        if let Some(actual) = self.file_length(file_id)?
            && actual != len
        {
            anyhow::bail!("file {file_id} length {actual} != expected {len}; refusing to resize");
        }
        Ok(())
    }

    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        let mount = match &self.mount {
            SeedMount::Ordinary => SeedMount::Ordinary,
            SeedMount::Local(None) => SeedMount::Local(None),
            SeedMount::Local(Some(_)) => anyhow::bail!("local seed storage not initialized"),
        };
        let slots = self
            .slots
            .iter()
            .map(|s| {
                Ok(match s {
                    Slot::Selected { path, file } => Slot::Selected {
                        path: path.clone(),
                        file: RwLock::new(file.write().map_err(|_| poisoned())?.take()),
                    },
                    Slot::Parts { len, segments } => Slot::Parts {
                        len: *len,
                        segments: Arc::clone(segments),
                    },
                    Slot::Padding => Slot::Padding,
                })
            })
            .collect::<anyhow::Result<Vec<Slot>>>()?;
        Ok(Box::new(Self {
            slots,
            mount,
            blob: RwLock::new(self.blob.write().map_err(|_| poisoned())?.take()),
            warned_uncovered: AtomicBool::new(self.warned_uncovered.load(Ordering::Relaxed)),
        }))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::{
        PARTS_MAGIC, PARTS_VERSION, PartsFileMeta, PartsHeader, PartsSeedStorage, SegSpec,
        SegmentEntry, SelectedEntry, SidecarWriteRequest, boundary_segments, load_seed_factory,
        load_sidecar_layout, read_parts_ranges, resolve_rel_path, sidecar_path, write_sidecar,
    };
    use librqbit::storage::TorrentStorage;
    use std::collections::HashSet;
    use std::fs::File;
    use std::io::{Read, Seek, SeekFrom};
    use std::path::{Path, PathBuf};

    fn unique_dir(tag: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "fluxdown_parts_test_{tag}_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    /// 三文件布局，piece 长 4:
    ///   A: bytes [0,10)   pieces 0..3
    ///   B: bytes [10,16)  pieces 2..4
    ///   C: bytes [16,24)  pieces 4..6
    fn abc_files() -> Vec<PartsFileMeta> {
        vec![
            PartsFileMeta {
                relative_path: PathBuf::from("A.bin"),
                len: 10,
                offset_in_torrent: 0,
                piece_range: 0..3,
                padding: false,
            },
            PartsFileMeta {
                relative_path: PathBuf::from("B.bin"),
                len: 6,
                offset_in_torrent: 10,
                piece_range: 2..4,
                padding: false,
            },
            PartsFileMeta {
                relative_path: PathBuf::from("C.bin"),
                len: 8,
                offset_in_torrent: 16,
                piece_range: 4..6,
                padding: false,
            },
        ]
    }

    #[test]
    fn boundary_segments_selects_only_shared_boundary_pieces() {
        // 只选 B：piece 2 与 A 尾部共享（A[8..10)），piece 3 完全在 B 内，
        // C 从 piece 4 开始不与 B 共享 → 只提取 A 的 2 字节。
        let files = abc_files();
        let selected: HashSet<usize> = [1].into_iter().collect();
        let segs = boundary_segments(&files, &selected, 4, 24).unwrap();
        assert_eq!(segs, vec![(0usize, 8u64, 2u64)]);
    }

    #[test]
    fn boundary_segments_tiny_file_fully_inside_needed_piece() {
        // piece 长 16，三个文件都在 piece 0 内：选 A → B、C 全量提取。
        let files = vec![
            PartsFileMeta {
                relative_path: PathBuf::from("A.bin"),
                len: 6,
                offset_in_torrent: 0,
                piece_range: 0..1,
                padding: false,
            },
            PartsFileMeta {
                relative_path: PathBuf::from("B.bin"),
                len: 4,
                offset_in_torrent: 6,
                piece_range: 0..1,
                padding: false,
            },
            PartsFileMeta {
                relative_path: PathBuf::from("C.bin"),
                len: 3,
                offset_in_torrent: 10,
                piece_range: 0..1,
                padding: false,
            },
        ];
        let selected: HashSet<usize> = [0].into_iter().collect();
        let segs = boundary_segments(&files, &selected, 16, 13).unwrap();
        assert_eq!(segs, vec![(1, 0, 4), (2, 0, 3)]);
    }

    #[test]
    fn boundary_segments_skips_padding_and_selected() {
        let mut files = abc_files();
        files[0].padding = true;
        let selected: HashSet<usize> = [1].into_iter().collect();
        // A 变 padding → 不提取。
        assert!(
            boundary_segments(&files, &selected, 4, 24)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn resolve_rel_path_rejects_traversal() {
        let save = Path::new("save");
        assert!(resolve_rel_path("a/b.bin", save).is_ok());
        assert!(resolve_rel_path("../evil", save).is_err());
        assert!(resolve_rel_path("a/../b", save).is_err());
        assert!(resolve_rel_path("", save).is_err());
        assert!(resolve_rel_path("c:/x", save).is_err());
        assert!(resolve_rel_path("a\\b", save).is_err());
    }

    #[test]
    fn sidecar_roundtrip_and_ranges() {
        let dir = unique_dir("roundtrip");
        let stage = dir.join("stage");
        let save = dir.join("save");
        std::fs::create_dir_all(&stage).unwrap();
        std::fs::create_dir_all(&save).unwrap();
        // staging 副产物：A 尾部 2 字节位于 [8,10)。
        std::fs::write(stage.join("A.bin"), b"0123456789").unwrap();
        // 选中 B，最终扁平搬到 save/B.bin。
        std::fs::write(save.join("B.bin"), b"BBBBBB").unwrap();

        let sidecar = dir.join("task-1.parts");
        let req = SidecarWriteRequest {
            sidecar_path: sidecar.clone(),
            info_hash_hex: "aa".repeat(20),
            piece_length: 4,
            total_length: 24,
            files: abc_files(),
            selected: vec![(1, save.join("B.bin"))],
            save_dir: save.clone(),
            stage_dir: stage,
        };
        assert_eq!(write_sidecar(&req).unwrap(), 1);

        let factory = load_seed_factory(&sidecar, &save).unwrap().unwrap();
        assert_eq!(
            factory.inner.selected.get(&1),
            Some(&(save.join("B.bin"), 6))
        );
        let segs = factory.inner.parts.get(&0).unwrap();
        assert_eq!(segs.len(), 1);
        assert_eq!((segs[0].offset, segs[0].len), (8, 2));

        // blob 内容即 A[8..10) == "89"。
        let mut f = File::open(&sidecar).unwrap();
        f.seek(SeekFrom::Start(segs[0].blob_pos)).unwrap();
        let mut got = [0u8; 2];
        f.read_exact(&mut got).unwrap();
        assert_eq!(&got, b"89");

        // read_parts_ranges: 覆盖区间取 blob，空洞零填充。
        let mut buf = [0xFFu8; 4];
        let had_gap = read_parts_ranges(&f, segs, 6, &mut buf).unwrap();
        assert!(had_gap);
        assert_eq!(&buf, &[0, 0, b'8', b'9']);

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn sidecar_write_rejects_conflicting_selection_before_replacement() {
        let dir = tempfile::tempdir().unwrap();
        let save = dir.path();
        let mut req = SidecarWriteRequest {
            sidecar_path: save.join("task.parts"),
            info_hash_hex: "aa".repeat(20),
            piece_length: 4,
            total_length: 24,
            files: abc_files(),
            selected: vec![(2, save.join("C.bin"))],
            save_dir: save.to_owned(),
            stage_dir: save.join("stage"),
        };
        assert_eq!(write_sidecar(&req).unwrap(), 0);
        let original = std::fs::read(&req.sidecar_path).unwrap();
        for selected in [
            vec![],
            vec![(2, save.join("C.bin")), (2, save.join("other.bin"))],
            vec![(0, save.join("C.bin")), (1, save.join("C.bin"))],
        ] {
            req.selected = selected;
            assert!(write_sidecar(&req).is_err());
        }
        req.selected = vec![(2, save.join("C.bin"))];
        req.files[2].padding = true;
        assert!(write_sidecar(&req).is_err());
        req.files[2].padding = false;
        req.files[2].len = u64::MAX;
        assert!(write_sidecar(&req).is_err());
        assert_eq!(std::fs::read(&req.sidecar_path).unwrap(), original);
    }

    fn header_with_boundary() -> PartsHeader {
        PartsHeader {
            version: PARTS_VERSION,
            info_hash: "aa".repeat(20),
            piece_length: 4,
            total_length: 24,
            selected: vec![SelectedEntry {
                file_id: 1,
                rel_path: "B.bin".to_string(),
                len: 6,
            }],
            segments: vec![SegmentEntry {
                file_id: 0,
                offset: 8,
                len: 2,
                blob_offset: 0,
            }],
        }
    }

    fn store_header(path: &Path, header: &PartsHeader, blob: &[u8]) {
        let json = serde_json::to_vec(header).unwrap();
        let mut contents = PARTS_MAGIC.to_vec();
        contents.extend_from_slice(&u32::try_from(json.len()).unwrap().to_le_bytes());
        contents.extend(json);
        contents.extend_from_slice(blob);
        std::fs::write(path, contents).unwrap();
    }

    #[test]
    fn sidecar_rejects_ambiguous_members_and_invalid_extents() {
        let dir = tempfile::tempdir().unwrap();
        let sidecar = dir.path().join("task.parts");
        let reject = |header: &PartsHeader, blob: &[u8]| {
            store_header(&sidecar, header, blob);
            assert!(
                load_sidecar_layout(&sidecar, dir.path()).is_err(),
                "{header:?}"
            );
        };
        let mut header = header_with_boundary();
        header.selected.push(SelectedEntry {
            file_id: 2,
            rel_path: "B.bin".to_string(),
            len: 8,
        });
        reject(&header, b"89");
        header.selected[1].rel_path = "other/B.bin".to_string();
        header.selected[1].file_id = 1;
        reject(&header, b"89");
        let mut header = header_with_boundary();
        reject(&header, b"8");
        reject(&header, b"890");
        header.segments[0].file_id = 1;
        reject(&header, b"89");
        header.segments[0].file_id = 0;
        header.segments[0].len = 0;
        reject(&header, b"");
        header.segments[0].len = 5;
        reject(&header, b"12345");
        header.segments[0].len = 2;
        for offset in [17, u64::MAX] {
            header.segments[0].offset = offset;
            reject(&header, b"89");
        }
        header.segments[0].offset = 0;
        header.segments.push(SegmentEntry {
            file_id: 0,
            offset: 1,
            len: 1,
            blob_offset: 2,
        });
        reject(&header, b"890");
        header.segments[1].offset = 8;
        header.segments[1].blob_offset = 1;
        reject(&header, b"89");
    }

    #[test]
    fn boundary_reads_stay_on_validated_file_after_replacement() {
        let dir = tempfile::tempdir().unwrap();
        let sidecar = dir.path().join("task.parts");
        let header = header_with_boundary();
        store_header(&sidecar, &header, b"89");
        let layout = load_sidecar_layout(&sidecar, dir.path()).unwrap().unwrap();
        let factory = load_seed_factory(&sidecar, dir.path()).unwrap().unwrap();
        std::fs::rename(&sidecar, dir.path().join("old.parts")).unwrap();
        store_header(&sidecar, &header, b"XY");
        let reader = layout.into_boundary_reader().unwrap();
        assert!(reader.covers(0, 8, 2));
        assert!(reader.covers(0, 9, 1));
        assert!(!reader.covers(0, 7, 2));
        assert!(!reader.covers(0, 9, 2));
        assert!(!reader.covers(2, 8, 2));
        assert!(!reader.covers(0, 8, u64::MAX));
        let mut buf = [0; 2];
        reader.read(0, 8, &mut buf).unwrap();
        assert_eq!(&buf, b"89");
        assert!(reader.read(0, u64::MAX, &mut buf).is_err());

        let edges = HashSet::from([2, 3]);
        let inner = &factory.inner;
        assert!(inner.slot(1, false, 10, 7, &(2..5), &edges).is_err());
        assert!(inner.slot(1, true, 10, 6, &(2..4), &edges).is_err());
        assert!(inner.slot(0, false, 0, 9, &(0..3), &edges).is_err());
        assert!(inner.slot(0, true, 0, 10, &(0..3), &edges).is_err());
        let slot = inner.slot(0, false, 0, 10, &(0..3), &edges).unwrap();
        let storage = inner.storage(vec![slot]).unwrap();
        let taken = storage.take().unwrap();
        buf.fill(0);
        taken.pread_exact(0, 8, &mut buf).unwrap();
        assert_eq!(&buf, b"89");
        assert!(taken.pread_exact(0, u64::MAX, &mut buf).is_err());
        assert!(taken.pread_exact(0, 9, &mut buf).is_err());
        assert!(taken.pwrite_all(0, 8, b"AB").is_err());
        reader.read(0, 8, &mut buf).unwrap();
        assert_eq!(&buf, b"89");
        assert!(std::fs::read(&sidecar).unwrap().ends_with(b"XY"));
    }

    #[test]
    fn boundary_coverage_spans_adjacent_ranges_but_not_internal_holes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("task.parts");
        let mut header = header_with_boundary();
        header.segments[0].offset = 0;
        header.segments.push(SegmentEntry {
            file_id: 0,
            offset: 2,
            len: 2,
            blob_offset: 2,
        });
        for (offset, covered) in [(2, true), (6, false)] {
            header.segments[1].offset = offset;
            store_header(&path, &header, b"abcd");
            let reader = load_sidecar_layout(&path, dir.path())
                .unwrap()
                .unwrap()
                .into_boundary_reader()
                .unwrap();
            assert_eq!(reader.covers(0, 1, offset), covered);
            assert!(reader.covers(0, offset, 2));
        }
    }

    #[test]
    fn original_paths_do_not_read_or_remove_unselected_neighbor() {
        let dir = tempfile::tempdir().unwrap();
        let neighbor = dir.path().join("A.bin");
        std::fs::write(&neighbor, b"user data").unwrap();
        let slot =
            PartsSeedStorage::original_slot(0, Some(&HashSet::from([1])), 9, neighbor.clone());
        let storage = PartsSeedStorage::new(vec![slot], None);
        let mut buf = [0xff; 9];
        storage.pread_exact(0, 0, &mut buf).unwrap();
        assert_eq!(buf, [0; 9]);
        assert_eq!(storage.file_length(0).unwrap(), None);
        storage.remove_file(0, &neighbor).unwrap();
        let selected = PartsSeedStorage::original_slot(0, None, 9, neighbor.clone());
        let storage = PartsSeedStorage::new(vec![selected], None);
        assert!(storage.remove_file(0, &neighbor).is_err());
        assert_eq!(std::fs::read(&neighbor).unwrap(), b"user data");
    }

    #[test]
    fn original_paths_transfer_opened_members_without_reading_replacements() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("selected.bin");
        std::fs::write(&path, b"old").unwrap();
        let selected = HashSet::from([0]);
        let slots = vec![
            PartsSeedStorage::original_slot(0, Some(&selected), 3, path.clone()),
            PartsSeedStorage::original_slot(1, Some(&selected), 3, dir.path().join("missing")),
            super::Slot::Padding,
        ];
        let mut storage = PartsSeedStorage::new(slots, None);
        storage.init_selected().unwrap();
        std::fs::rename(&path, dir.path().join("old.bin")).unwrap();
        std::fs::write(&path, b"new").unwrap();

        let taken = storage.take().unwrap();
        let mut buf = [0xff; 3];
        assert!(storage.pread_exact(0, 0, &mut buf).is_err());
        taken.pread_exact(0, 0, &mut buf).unwrap();
        assert_eq!(&buf, b"old");
        for id in [1, 2] {
            buf.fill(0xff);
            taken.pread_exact(id, 0, &mut buf).unwrap();
            assert_eq!(buf, [0; 3]);
        }
    }

    #[test]
    fn spent_local_mount_cannot_reopen_selected_path() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("selected.bin");
        std::fs::write(&path, b"new").unwrap();
        let slot = PartsSeedStorage::original_slot(0, None, 3, path);
        let mut storage = PartsSeedStorage::new(vec![slot], None);
        storage.mount = super::SeedMount::Local(None);
        assert!(storage.init_selected().is_err());
        assert!(storage.file_length(0).is_err());
    }

    #[test]
    fn load_missing_sidecar_is_none_and_corrupt_is_err() {
        let dir = unique_dir("load");
        std::fs::create_dir_all(&dir).unwrap();
        let missing = dir.join("nope.parts");
        assert!(load_seed_factory(&missing, &dir).unwrap().is_none());

        let corrupt = dir.join("bad.parts");
        std::fs::write(&corrupt, b"garbage!").unwrap();
        assert!(load_seed_factory(&corrupt, &dir).is_err());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn read_parts_ranges_handles_multi_segments() {
        let dir = unique_dir("multiseg");
        std::fs::create_dir_all(&dir).unwrap();
        let blob_path = dir.join("blob.bin");
        std::fs::write(&blob_path, b"HELLOWORLD").unwrap();
        let segs = vec![
            SegSpec {
                offset: 0,
                len: 5,
                blob_pos: 0,
            },
            SegSpec {
                offset: 10,
                len: 5,
                blob_pos: 5,
            },
        ];
        let f = File::open(&blob_path).unwrap();
        let mut buf = [0xAAu8; 15];
        let had_gap = read_parts_ranges(&f, &segs, 0, &mut buf).unwrap();
        assert!(had_gap);
        assert_eq!(&buf[0..5], b"HELLO");
        assert_eq!(&buf[5..10], &[0u8; 5]);
        assert_eq!(&buf[10..15], b"WORLD");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn sidecar_path_layout() {
        let p = sidecar_path("appdata", "task-x");
        assert!(p.ends_with(Path::new("bt_session").join("task-x.parts")));
    }
}
