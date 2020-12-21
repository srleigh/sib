use crate::blob::{Blob, Blobs};
use crate::file_tree::{FileTree, FileTreeShardIter};
use crate::payloads::{RequestChunk, SaveChunk};
use crate::util::{sha256_hash, ShardHash, CHUNK_SIZE};
use log::{info, trace, warn};
use std::collections::HashMap;
use std::fs::{create_dir_all, read, read_to_string, write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use walkdir::WalkDir;

pub struct LocalFS {
    blobs: Blobs,
    download_state: DownloadState,
}

enum DownloadState {
    None,
    FileTree(FileTreeState),
    ShardsChunk0((FileTreeShardIter, SocketAddr, bool)), // file tree shard iterator, address to get it from, only_my_shards
    ShardsChunksAll((FileTreeShardIter, SocketAddr, u64, bool)), // hash of file tree, address to get it from, blob index in file tree, shard index in file tree, chunk num to get, only_my_shards
    Done,
}

pub struct FileTreeState {
    pub hash: ShardHash,
    pub addr: SocketAddr,
    pub chunk_idx: u64,
    pub size: u64,
    pub only_my_shards: bool,
}

impl FileTreeState {
    pub fn new(hash: ShardHash, addr: SocketAddr, chunk_idx: u64, size: u64, only_my_shards: bool) -> FileTreeState {
        FileTreeState {
            hash,
            addr,
            chunk_idx,
            size,
            only_my_shards,
        }
    }
}

impl LocalFS {
    pub fn new() -> LocalFS {
        LocalFS {
            blobs: Blobs::new(),
            download_state: DownloadState::None,
        }
    }

    /// Prepare all files in sib folder for uploading to peers
    ///
    /// Returns hash of the resulting file tree
    pub fn stage(&self, peer_num: i16, sync_folder: &Path) -> String {
        let mut sib_path = PathBuf::from(sync_folder);
        sib_path.push(".sib");
        let mut store_path = PathBuf::from(&sib_path);
        store_path.push("store");
        create_dir_all(&store_path).expect("Failed to create store folder");

        // Hash all files in souce folder
        let all_file_hashes: Vec<(String, PathBuf)> = WalkDir::new(&sync_folder)
            .into_iter()
            .filter_map(Result::ok)
            .filter(|x| !x.file_type().is_dir())
            .filter(|x| !x.path().starts_with(&sib_path)) // ignore all files in .sib folder
            .map(|x| {
                let file_contents: Vec<u8> = read(x.path()).expect("Failed to read path while staging blob");
                (sha256_hash(&file_contents), PathBuf::from(x.path()))
            })
            .collect();

        // Find all files with duplicate hashes
        let mut all_hashes_no_dupe: HashMap<String, Vec<PathBuf>> = HashMap::new();
        for (hash, path) in all_file_hashes {
            match all_hashes_no_dupe.get_mut(&hash) {
                Some(paths) => {
                    paths.push(path);
                    ()
                }
                None => {
                    all_hashes_no_dupe.insert(hash, vec![path; 1]);
                    ()
                }
            }
        }

        // Stage one file of each hash (compress, encrypt, encode)
        let mut file_tree = FileTree::new();
        file_tree.blobs = all_hashes_no_dupe
            .drain()
            .map(|(hash, paths)| {
                let (size, shard_hashes) = self.blobs.stage(&paths[0], &store_path);
                let relative_paths = paths
                    .iter()
                    .map(|p| PathBuf::from(p.strip_prefix(&sync_folder).expect("Failed to find root source path")))
                    .collect();
                (hash, (size, shard_hashes, relative_paths))
            })
            .collect();

        file_tree.peer_num = peer_num;
        println!("\nFile Tree: \n{}", file_tree.encode());

        // Write file tree to own blob
        let file_tree_json = file_tree.encode();
        let file_tree_hash = sha256_hash(&file_tree_json.as_bytes());
        let mut file_tree_path = PathBuf::from(store_path);
        file_tree_path.push(&file_tree_hash);
        write(file_tree_path, file_tree_json).expect("Failed to write file tree to blob");
        file_tree_hash
    }

    pub fn checkout(&self, file_tree_hash: &str, sync_path: &Path) {
        let mut file_tree_path = PathBuf::from(sync_path);
        file_tree_path.push(".sib/store");
        file_tree_path.push(file_tree_hash);
        let mut file_tree = FileTree::decode(&read_to_string(file_tree_path).expect("Failed reading file tree"));
        for (hash, (size, shard_hashes, paths)) in file_tree.blobs.drain() {
            self.blobs.checkout(sync_path, hash, size, shard_hashes, paths);
        }
    }

    pub fn get_next_download(&mut self, sync_path: &Path, my_shards: &Vec<bool>) -> Option<(RequestChunk, SocketAddr)> {
        match self.download_state {
            DownloadState::FileTree(ref mut file_tree_state) => {
                let total_chunks = (file_tree_state.size + CHUNK_SIZE as u64 - 1) / CHUNK_SIZE as u64;
                let chunk_idx_out = file_tree_state.chunk_idx;
                if chunk_idx_out >= total_chunks {
                    return None; // wait for last file tree chunk
                }
                file_tree_state.chunk_idx += 1;
                Some((
                    RequestChunk::new(file_tree_state.hash.clone(), chunk_idx_out),
                    file_tree_state.addr.clone(),
                ))
            }
            DownloadState::ShardsChunk0((ref mut file_tree_shard_iterator, ref addr, ref only_my_shards)) => {
                while let Some((shard_idx, shard_hash)) = file_tree_shard_iterator.next() {
                    if !my_shards[shard_idx] && *only_my_shards {
                        continue;
                    }
                    if my_shards[shard_idx] && !*only_my_shards {
                        continue;
                    }
                    return Some((RequestChunk::new(shard_hash, 0), addr.clone()));
                }
                trace!("Finished requesting first chunk of all shards");
                let file_tree_shard_iterator_new = FileTreeShardIter::new(file_tree_shard_iterator.file_tree.clone());
                self.download_state =
                    DownloadState::ShardsChunksAll((file_tree_shard_iterator_new, *addr, 1, *only_my_shards));
                return None;
            }
            DownloadState::ShardsChunksAll((
                ref mut file_tree_shard_iterator,
                ref addr,
                ref mut chunk_idx,
                ref only_my_shards,
            )) => {
                while let Some((shard_idx, shard_hash)) = file_tree_shard_iterator.current() {
                    if !my_shards[shard_idx] && *only_my_shards {
                        file_tree_shard_iterator.next();
                        continue;
                    }
                    if my_shards[shard_idx] && !*only_my_shards {
                        file_tree_shard_iterator.next();
                        continue;
                    }
                    if !self.blobs.is_chunk_received(&sync_path, shard_hash.clone(), 0) {
                        return None; // Have not received first chunk of this shard
                    }
                    let total_chunks = self.blobs.get_num_chunks(&sync_path, shard_hash.clone());
                    if *chunk_idx >= total_chunks {
                        // we have requested last chunk for this shard
                        file_tree_shard_iterator.next();
                        *chunk_idx = 1;
                        continue;
                    }
                    let old_chunk_idx = *chunk_idx;
                    *chunk_idx += 1;
                    return Some((RequestChunk::new(shard_hash, old_chunk_idx), addr.clone()));
                }
                trace!("Download Done");
                self.download_state = DownloadState::Done;
                return None;
            }
            DownloadState::None => None,
            _ => None,
        }
    }

    pub fn save_chunk(&mut self, sync_path: &Path, chunk: SaveChunk, addr: SocketAddr) {
        self.blobs.save_chunk(sync_path, chunk.clone());
        match self.download_state {
            DownloadState::None => {
                self.download_state =
                    DownloadState::FileTree(FileTreeState::new(chunk.hash.clone(), addr, 1, chunk.shard_size, true));
            }
            DownloadState::FileTree(ref file_tree_state) => {
                let total_chunks = (chunk.shard_size + CHUNK_SIZE as u64 - 1) / CHUNK_SIZE as u64;
                if chunk.chunk_idx == (total_chunks - 1) {
                    // last chunk of file tree received
                    let file_tree_str = self.blobs.read_all(sync_path, file_tree_state.hash.clone());
                    let file_tree = FileTree::decode(&file_tree_str);
                    let file_tree_shard_iterator = FileTreeShardIter::new(file_tree);
                    self.download_state =
                        DownloadState::ShardsChunk0((file_tree_shard_iterator, addr, file_tree_state.only_my_shards));
                }
            }
            _ => {}
        }
    }

    pub fn get_chunk(&mut self, sync_path: &Path, hash: ShardHash, chunk_idx: u64) -> SaveChunk {
        self.blobs.get_chunk(sync_path, hash, chunk_idx)
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use std::error::Error;
    use std::fs::*;
    use std::result::Result;

    #[test]
    fn stage_checkout() -> Result<(), Box<dyn Error>> {
        let curr_dir = std::env::current_dir()?;
        let mut p_sync = PathBuf::from(&curr_dir);
        p_sync.push("temp_local_fs_stage/sync");
        create_dir_all(&p_sync)?;

        let mut p_test_file = PathBuf::from(&p_sync);
        p_test_file.push("test.txt");
        write(&p_test_file, "testing123")?;

        let local_fs = LocalFS::new();
        let file_tree_hash_1 = local_fs.stage(7, &p_sync);
        remove_file(&p_test_file)?;
        local_fs.checkout(&file_tree_hash_1, &p_sync);
        let file_tree_hash_2 = local_fs.stage(7, &p_sync);
        assert_eq!(file_tree_hash_1, file_tree_hash_2);
        remove_dir_all(p_sync.parent().ok_or("")?)?;
        Ok(())
    }
}
