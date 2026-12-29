use crate::wal::paths::WalPathManager;
use rkyv::{Archive, Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;

/// Set on `BlockPos::cur_block_idx` when it holds a block id. Positions without
/// it were written by older versions and hold an index into the topic's chain.
pub(super) const BLOCK_ID_FLAG: u64 = 1u64 << 63;

/// Older versions numbered blocks from 1 on every start. Ids derived from a
/// segment's millisecond timestamp are always above this.
const MIN_BLOCK_ID: u64 = 1 << 32;

#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct BlockPos {
    pub cur_block_idx: u64,
    pub cur_block_offset: u64,
}

pub struct WalIndex {
    store: HashMap<String, BlockPos>,
    path: String,
}

impl WalIndex {
    pub fn new(file_name: &str) -> std::io::Result<Self> {
        let paths = WalPathManager::default();
        Self::new_in(&paths, file_name)
    }

    pub(super) fn new_in(paths: &WalPathManager, file_name: &str) -> std::io::Result<Self> {
        paths.ensure_root()?;
        let path = paths.index_path(file_name);
        let store = path
            .exists()
            .then(|| fs::read(&path).ok())
            .flatten()
            .and_then(|bytes| {
                if bytes.is_empty() {
                    return None;
                }
                // SAFETY: `bytes` comes from our persisted index file which we control;
                // we only proceed when the file is non-empty and rkyv can interpret it.
                let archived = unsafe { rkyv::archived_root::<HashMap<String, BlockPos>>(&bytes) };
                archived.deserialize(&mut rkyv::Infallible).ok()
            })
            .unwrap_or_default();

        Ok(Self {
            store,
            path: path.to_string_lossy().into_owned(),
        })
    }

    pub fn set(&mut self, key: String, idx: u64, offset: u64) -> std::io::Result<()> {
        self.store.insert(
            key,
            BlockPos {
                cur_block_idx: idx,
                cur_block_offset: offset,
            },
        );
        self.persist()
    }

    /// Rewrite positions stored by older versions as block ids. `to_block_id`
    /// maps a topic and its old position to the new one.
    pub(super) fn migrate(
        &mut self,
        to_block_id: impl Fn(&str, &BlockPos) -> (u64, u64),
    ) -> std::io::Result<()> {
        let mut changed = false;
        for (topic, pos) in self.store.iter_mut() {
            if pos.cur_block_idx & BLOCK_ID_FLAG != 0
                && pos.cur_block_idx & !BLOCK_ID_FLAG >= MIN_BLOCK_ID
            {
                continue;
            }
            let (id, offset) = to_block_id(topic, pos);
            // At least MIN_BLOCK_ID, so that it isn't migrated again
            pos.cur_block_idx = id.max(MIN_BLOCK_ID) | BLOCK_ID_FLAG;
            pos.cur_block_offset = offset;
            changed = true;
        }
        if changed { self.persist() } else { Ok(()) }
    }

    pub fn get(&self, key: &str) -> Option<&BlockPos> {
        self.store.get(key)
    }

    pub fn remove(&mut self, key: &str) -> std::io::Result<Option<BlockPos>> {
        let result = self.store.remove(key);
        if result.is_some() {
            self.persist()?;
        }
        Ok(result)
    }

    fn persist(&self) -> std::io::Result<()> {
        let tmp_path = format!("{}.tmp", self.path);
        let bytes = rkyv::to_bytes::<_, 256>(&self.store).map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::Other,
                format!("index serialize failed: {:?}", e),
            )
        })?;

        fs::write(&tmp_path, &bytes)?;
        fs::File::open(&tmp_path)?.sync_all()?;
        fs::rename(&tmp_path, &self.path)?;
        Ok(())
    }
}
