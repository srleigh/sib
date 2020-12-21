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
    ShardsChunk0((FileTreeShardIter, Option<i16>)), // file tree shard iterator, possible peer_num to get it from
    ShardsChunksAll((FileTreeShardIter, Option<i16>, u64)), // hash of file tree, possible peer_num to get it from, chunk num to get
    Checkout(FileTreeShardIter),
    Done,
}

pub struct FileTreeState {
    pub hash: ShardHash,
    pub peer_num: i16,
    pub chunk_idx: u64,
}

pub enum RequestBy {
    Peer(i16),
    ShardIdx(usize),
}

impl FileTreeState {
    pub fn new(hash: ShardHash, peer_num: i16, chunk_idx: u64) -> FileTreeState {
        FileTreeState {
            hash,
            peer_num,
            chunk_idx,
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

    pub fn cycle(&mut self, sync_path: &Path, tick: u64) {
        if tick % 20 != 0 {
            return;
        }
        if self.verify_all_downloaded(sync_path) {
            let head_hash = self.load_head(sync_path);
            trace!("Downloads finished, doing checkout of file tree {}", head_hash);
            self.checkout(&head_hash, sync_path);
            self.download_state = DownloadState::Done;
        }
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

    pub fn get_next_download(&mut self, sync_path: &Path, my_shards: &Vec<bool>) -> Option<(RequestChunk, RequestBy)> {
        match self.download_state {
            DownloadState::FileTree(ref mut file_tree_state) => {
                let total_chunks = self.blobs.get_num_chunks(sync_path, file_tree_state.hash.clone());
                let chunk_idx_out = file_tree_state.chunk_idx;
                if chunk_idx_out >= total_chunks {
                    return None; // wait for last file tree chunk
                }
                file_tree_state.chunk_idx += 1;
                let request_by = RequestBy::Peer(file_tree_state.peer_num.clone());
                Some((
                    RequestChunk::new(file_tree_state.hash.clone(), chunk_idx_out),
                    request_by,
                ))
            }
            DownloadState::ShardsChunk0((ref mut file_tree_shard_iterator, ref peer_num)) => {
                while let Some((shard_idx, shard_hash)) = file_tree_shard_iterator.next() {
                    if !my_shards[shard_idx] && peer_num.is_some() {
                        continue;
                    }
                    if my_shards[shard_idx] && !peer_num.is_some() {
                        continue;
                    }
                    let request_chunk = RequestChunk::new(shard_hash, 0);
                    match peer_num {
                        Some(p) => {
                            return Some((request_chunk, RequestBy::Peer(p.clone())));
                        }
                        None => {
                            return Some((request_chunk, RequestBy::ShardIdx(shard_idx.clone())));
                        }
                    }
                }
                trace!("Finished requesting first chunk of all shards");
                let file_tree_shard_iterator_new = FileTreeShardIter::new(file_tree_shard_iterator.file_tree.clone());
                self.download_state =
                    DownloadState::ShardsChunksAll((file_tree_shard_iterator_new, peer_num.clone(), 1));
                return None;
            }
            DownloadState::ShardsChunksAll((ref mut file_tree_shard_iterator, ref peer_num, ref mut chunk_idx)) => {
                while let Some((shard_idx, shard_hash)) = file_tree_shard_iterator.current() {
                    if !my_shards[shard_idx] && peer_num.is_some() {
                        file_tree_shard_iterator.next();
                        continue;
                    }
                    if my_shards[shard_idx] && !peer_num.is_some() {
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
                    let request_chunk = RequestChunk::new(shard_hash, chunk_idx.clone());
                    *chunk_idx += 1;
                    match peer_num {
                        Some(p) => {
                            return Some((request_chunk, RequestBy::Peer(p.clone())));
                        }
                        None => {
                            return Some((request_chunk, RequestBy::ShardIdx(shard_idx.clone())));
                        }
                    }
                }
                trace!("Download Done");
                match peer_num {
                    Some(_) => {
                        self.download_state = DownloadState::Done;
                    }
                    None => {
                        self.download_state = DownloadState::Checkout(file_tree_shard_iterator.clone());
                    }
                }
                return None;
            }
            DownloadState::None => None,
            _ => None,
        }
    }

    pub fn begin_download(&mut self, sync_path: &Path) {
        let file_tree_hash = self.load_head(sync_path);
        let file_tree_str = self.blobs.read_all(sync_path, file_tree_hash);
        let file_tree = FileTree::decode(&file_tree_str);
        let file_tree_shard_iterator = FileTreeShardIter::new(file_tree);
        self.download_state = DownloadState::ShardsChunk0((file_tree_shard_iterator, None));
    }

    pub fn verify_all_downloaded(&mut self, sync_path: &Path) -> bool {
        match self.download_state {
            DownloadState::Checkout(ref ft) => {
                let mut file_tree_iter = ft.clone();
                file_tree_iter.reset();
                file_tree_iter
                    .filter(|(_shard_idx, shard_hash)| !self.blobs.all_chunks_received(sync_path, shard_hash.clone()))
                    .count()
                    == 0
            }
            _ => false,
        }
    }

    pub fn save_head(&self, sync_path: &Path, hash: ShardHash) {
        let mut head_path = PathBuf::from(&sync_path);
        head_path.push(".sib/head");
        write(head_path, hash).expect("Failed to write head file");
    }

    pub fn load_head(&self, sync_path: &Path) -> ShardHash {
        let mut head_path = PathBuf::from(&sync_path);
        head_path.push(".sib/head");
        read_to_string(head_path).expect("Failed to read head file")
    }

    pub fn save_chunk(&mut self, sync_path: &Path, chunk: SaveChunk, peer_num: i16) {
        self.blobs.save_chunk(sync_path, chunk.clone());
        match self.download_state {
            DownloadState::None => {
                let file_tree_state = FileTreeState::new(chunk.hash.clone(), peer_num, 1);
                self.download_state = DownloadState::FileTree(file_tree_state);
                self.save_head(sync_path, chunk.hash.clone());
            }
            DownloadState::FileTree(ref file_tree_state) => {
                let total_chunks = (chunk.shard_size + CHUNK_SIZE as u64 - 1) / CHUNK_SIZE as u64;
                if chunk.chunk_idx == (total_chunks - 1) {
                    // last chunk of file tree received
                    let file_tree_str = self.blobs.read_all(sync_path, file_tree_state.hash.clone());
                    let file_tree = FileTree::decode(&file_tree_str);
                    let file_tree_shard_iterator = FileTreeShardIter::new(file_tree);
                    let shard_chunk_0_state = (file_tree_shard_iterator, Some(peer_num));
                    self.download_state = DownloadState::ShardsChunk0(shard_chunk_0_state);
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
