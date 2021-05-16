use crate::crypto::Crypto;
use crate::file_tree::{
    BlobEntry, FileSizePaths, FileSizePathsEncrypted, FileTree, FileTreeChunkIter, FileTreeShardIter,
};
use crate::payloads::{Head, RequestChunk, SaveChunk};
use crate::shard::Shards;
use crate::tune::NUM_SHARDS;
use crate::util::{Hash, relative_paths, PeerKey, ShardHash};
use log::{debug, error, info, warn};
use std::collections::{HashMap, HashSet};
use std::fs::{read_dir, read_to_string, File};
use std::path::{Path, PathBuf};
use std::sync::mpsc::Receiver;
use std::sync::Arc;

/// Manage the local files for one account
pub struct LocalFS {
    shards: Shards,
    download_state: DownloadState,
    pub account_path: PathBuf,
    // Receives notification from a possible staging thread if staging has finished
    staging_receiver: Option<Receiver<Head>>,
    // Returns true when finished checkout
    checkout_receiver: Option<Receiver<Head>>,
    // Cache Head so we don't have to parse json every time we need it
    head_cache: Option<Head>,
    // Cache shard iter so we don't have to parse json every time we need it
    file_tree_shard_iter_cache: Option<(ShardHash, FileTreeShardIter)>,
}

/// Iterates though all pieces of data needed to checkout a specific hash
///
/// Downloads file tree, first chunks of all shards, then all chunks of all shards
enum DownloadState {
    None,
    FileTree(FileTreeRequestState),
    // File tree shard iterator, possible peer_num to download from
    ShardsChunk0((FileTreeShardIter, Option<PeerKey>)),
    // Hash of file tree, possible peer_num to download from, current chunk num to get
    ShardsChunksAll((Vec<FileTreeChunkIter>, Option<PeerKey>)), // TODO make array instead of vec?
    Checkout(FileTreeShardIter),
    Done,
}

struct FileTreeRequestState {
    pub hash: ShardHash,
    pub peer_num: String,
    pub chunk_idx: u64,
}

/// Collect data in independent staging packages so they can be staged in parallel
struct StagePackage {
    pub in_paths: Vec<PathBuf>,
    pub size_paths: Vec<FileSizePaths>,
    pub nonce: u128,
}

/// Request a chunk by either a specific peer, or by whichever peer should be storing that shard
pub enum RequestBy {
    Peer(String),
    ShardIdx(usize),
}

impl FileTreeRequestState {
    pub fn new(hash: ShardHash, peer_num: String, chunk_idx: u64) -> FileTreeRequestState {
        FileTreeRequestState {
            hash,
            peer_num,
            chunk_idx,
        }
    }
}

impl LocalFS {
    pub fn new(account_path: &Path) -> LocalFS {
        let store_path = Path::new(account_path).join("store");
        let _ = std::fs::create_dir_all(store_path);
        let mut lfs = LocalFS {
            shards: Shards::new(account_path),
            download_state: DownloadState::None,
            account_path: PathBuf::from(account_path),
            staging_receiver: None,
            checkout_receiver: None,
            head_cache: None,
            file_tree_shard_iter_cache: None,
        };
        lfs.try_cache_head();
        return lfs;
    }

    /// Beging staging in parallel thread
    ///
    /// Fails if staging already in progress
    /// Uses 2 nonces.
    pub fn begin_staging(&mut self, peer_num: String, key: Arc<Crypto>, nonce: u64) {
        use std::sync::mpsc::channel;
        use std::thread;

        if self.is_staging() {
            error!("Tried to stage while a staging was already in progress");
            return;
        }

        let (sender, receiver) = channel::<Head>();
        let account_path = self.account_path.clone();
        let shards = self.shards.clone();
        let mut file_tree = None;
        if self.has_head() {
            if let Ok(file_tree_hash) = self.current_file_tree_hash() {
                let file_tree_str = self.shards.read_to_string(&file_tree_hash);
                file_tree = Some(FileTree::decode(&file_tree_str));
            }
        }

        thread::spawn(move || {
            let head = LocalFS::stage(shards, &account_path, peer_num, key, nonce, file_tree);
            sender.send(head).unwrap();
        });

        self.staging_receiver = Some(receiver);
    }

    /// Is the sync folder currently being staged
    ///
    /// Can't run two in parallel
    pub fn is_staging(&self) -> bool {
        self.staging_receiver.is_some()
    }

    /// Get head if staging has finished
    ///
    /// Will only return head one time per staging
    pub fn recv_staging_finished_head(&mut self) -> Option<Head> {
        let head = match &self.staging_receiver {
            Some(r) => match r.try_recv() {
                Ok(h) => h,
                _ => {
                    return None;
                }
            },
            None => {
                return None;
            }
        };
        self.staging_receiver = None;
        self.save_head(head.clone());
        return Some(head);
    }

    /// Compute hashes and sizes of all files in sync folder
    ///
    /// Done in parallel
    fn hash_size_all_files(path: &Path) -> HashMap<Hash, (u64, Vec<PathBuf>)> {
        use rayon::prelude::*;
        use std::io::{Seek, SeekFrom};
        let sib_path = Path::new(path).join(".sib");
        let mut paths: Vec<PathBuf> = walkdir::WalkDir::new(path)
            .into_iter()
            .filter_map(Result::ok)
            .filter(|entry| !entry.path().is_dir())
            .filter(|entry| !entry.path().starts_with(&sib_path))
            .map(|entry| PathBuf::from(entry.path()))
            .collect();

        let path_hash_size:Vec<(PathBuf, String, u64)> = paths
            .par_drain(..)
            .filter_map(|p| match File::open(&p) {
                Ok(mut f) => {
                    let hash = crate::util::hash_file(&f);
                    let size = f.seek(SeekFrom::End(0)).unwrap();
                    Some((p, hash, size))
                }
                Err(e) => {
                    error!("Failed to read path while staging.  Skipping.");
                    error!("Path: {:?}\nError: {:?}", p, e);
                    None
                }
            })
            .collect();

        let mut file_hashes: HashMap<Hash, (u64, Vec<PathBuf>)> = HashMap::new();
        for (path, hash, size) in path_hash_size.iter().cloned() {
            if let Some((_size, paths)) = file_hashes.get_mut(&hash) {
                paths.push(path);
            } else {
                file_hashes.insert(hash, (size, vec![path; 1]));
            }
        }
        file_hashes
    }

    /// Remove paths that we don't need to stage because they were already staged in last version
    ///
    /// Return blobs we can reuse.
    /// Any paths with reused shards will be removed from file_hashes.
    fn remove_unchanged(
        file_hashes: &mut HashMap<Hash, (u64, Vec<PathBuf>)>,
        last_file_tree: Option<FileTree>,
        key: &Arc<Crypto>,
        sync_path: &Path,
        nonce: &mut u128,
    ) -> Vec<BlobEntry> {
        let last_file_tree = match last_file_tree {
            Some(ft) => ft,
            None => {
                return Vec::new();
            }
        };

        // iterate all blobs in old file tree and find any we can reuse
        let mut reused_blobs: Vec<BlobEntry> = Vec::new();
        for blob_entry in last_file_tree.blobs {
            let size_paths = blob_entry.size_paths.decrypt(key);
            let mut is_match = true;
            for sp in size_paths.iter() {
                if !file_hashes.contains_key(&sp.hash) {
                    is_match = false;
                    break;
                }
            }
            if !is_match {
                continue; // a hash is missing
            }

            let mut size_paths_new: Vec<FileSizePaths> = Vec::new();
            for sp in size_paths {
                if let Some((_size, paths)) = file_hashes.remove(&sp.hash) {
                    size_paths_new.push(FileSizePaths {
                        size: sp.size,
                        hash: sp.hash,
                        paths: relative_paths(&paths, sync_path),
                    });
                } else {
                    panic!("Staging logical error during staging.  Could not find hash");
                }
            }

            let encrypted_size_paths = FileSizePathsEncrypted::encrypt(key, size_paths_new, *nonce);
            *nonce += 1;
            let entry = BlobEntry {
                shards: blob_entry.shards,        // use old shards
                size_paths: encrypted_size_paths, // may have different paths
            };
            reused_blobs.push(entry);
        }
        reused_blobs
    }

    fn build_stage_packages(
        mut file_hashes: HashMap<Hash, (u64, Vec<PathBuf>)>,
        sync_path: &Path,
        sub_nonce: &mut u128,
    ) -> Vec<StagePackage> {
        let mut hashes_size: Vec<(u64, String)> = Vec::new();
        for (hash, (size, _paths)) in file_hashes.iter() {
            hashes_size.push((*size, hash.clone()));
        }
        hashes_size.sort_by(|a, b| a.0.cmp(&b.0)); // sort by size

        let mut stage_packages: Vec<StagePackage> = Vec::new();
        loop {
            // Collect enough files to meet MIN_ENCODING_BYTES
            let mut tot_size = 0_u64;
            let mut sp = StagePackage {
                in_paths: Vec::new(),
                size_paths: Vec::new(),
                nonce: *sub_nonce,
            };
            let mut required_nonces = 0_u64;
            loop {
                // Try to group files of similar size together.  This avoids cases where a tiny file
                // gets grouped with a huge one and a change to the small file results in
                // re-staging the huge one.
                let (size, hash) = match hashes_size.pop() {
                    Some(x) => x,
                    None => {
                        break;
                    }
                };
                tot_size += size;
                required_nonces += crate::crypto::Crypto::nonces_required(size);
                let (_size, paths) = file_hashes.remove(&hash).unwrap();
                sp.in_paths.push(paths[0].clone());
                sp.size_paths.push(FileSizePaths {
                    size: 0_u64,
                    hash,
                    paths: relative_paths(&paths, sync_path),
                });
                if tot_size > crate::tune::MIN_ENCODING_BYTES {
                    break;
                }
            }
            if tot_size == 0 {
                break;
            }
            stage_packages.push(sp);
            *sub_nonce += required_nonces as u128 + 1u128; // one extra to encrypt size_paths
        }
        stage_packages
    }

    /// Stage the packages (compress, encrypt, encode)
    fn stage_packages(mut stage_packages: Vec<StagePackage>, shards: &Shards, key: &Arc<Crypto>) -> Vec<BlobEntry> {
        use rayon::prelude::*;
        let blob_entries: Vec<BlobEntry> = stage_packages
            .par_drain(..)
            .map(|mut sp| {
                let (sizes, shard_hashes) = shards.clone().stage(&sp.in_paths, &key, sp.nonce + 1);
                for (idx, s) in sizes.iter().enumerate() {
                    sp.size_paths[idx].size = *s as u64;
                }
                let size_paths = FileSizePathsEncrypted::encrypt(&key, sp.size_paths, sp.nonce);
                let entry = BlobEntry {
                    shards: shard_hashes,
                    size_paths,
                };
                entry
            })
            .collect();
        blob_entries
    }

    /// Prepare all files in sync folder for uploading to peers
    ///
    /// Returns resulting head file
    /// Uses 2 nonces, but uses many sub_nonces for shard encryption.
    fn stage(
        mut shards: Shards,
        account_path: &Path,
        peer_num: String,
        key: Arc<Crypto>,
        nonce: u64,
        last_file_tree: Option<FileTree>,
    ) -> Head {
        let sync_path = account_path.parent().unwrap().parent().unwrap();
        let store_path = Path::new(&account_path).join("store");
        std::fs::create_dir_all(&store_path).expect("Failed to create store folder");
        let mut sub_nonce = (nonce as u128) * (u32::MAX as u128);

        let mut file_hashes = LocalFS::hash_size_all_files(&sync_path);
        let mut file_tree = FileTree::new();
        {
            let mut reused_blobs =
                LocalFS::remove_unchanged(&mut file_hashes, last_file_tree, &key, &sync_path, &mut sub_nonce);
            file_tree.blobs.append(&mut reused_blobs);
        }
        {
            let stage_packages = LocalFS::build_stage_packages(file_hashes, &sync_path, &mut sub_nonce);
            let mut new_blobs = LocalFS::stage_packages(stage_packages, &shards, &key);
            file_tree.blobs.append(&mut new_blobs);
        }

        file_tree.peer_num = peer_num.clone();
        debug!("\nStaged file tree: \n{}", file_tree.encode());

        // Write file tree to own shard
        let file_tree_json = file_tree.encode();
        let file_tree_hash = crate::util::hash_slice(&file_tree_json.as_bytes());
        let account: String = account_path.file_name().unwrap().to_str().unwrap().parse().unwrap();
        let head = Head {
            account,
            file_tree_hash: file_tree_hash.clone(),
            file_tree_size: file_tree_json.len() as u64,
            uploading_peer: peer_num,
            signature: Vec::new(),
            nonce: nonce + 1,
        };
        shards.write_all(file_tree_hash, &file_tree_json.into(), 0);
        head
    }

    /// Monitors download progress and does checkout when ready
    ///
    /// True when downloading and checkout just finished
    pub fn cycle(&mut self, key: Arc<Crypto>) -> bool {
        if let Some(success) = self.checkout_just_succeeded() {
            self.download_state = DownloadState::Done;
            return success;
        }

        let _try_checkout = match self.download_state {
            DownloadState::Checkout(_) => true,
            DownloadState::ShardsChunksAll(_) => true,
            _ => return false,
        };

        if self.is_checkout_in_progress() {
            return false;
        }
        self.reset_shards_failing_verification();
        if !self.enough_shards_for_checkout() {
            return false;
        }
        info!("Download finished");
        self.begin_checkout(key);
        false
    }

    fn is_sync_folder_empty(&self) -> bool {
        let sib_path = Path::new(self.account_path.parent().unwrap());
        let sync_path = self.account_path.parent().unwrap().parent().unwrap();
        let files_in_sync_folder = read_dir(sync_path)
            .unwrap()
            .filter_map(Result::ok)
            .filter(|x| !x.path().starts_with(&sib_path)) // ignore all files in .sib folder
            .count();
        files_in_sync_folder == 0
    }

    /// Remove all files and folders in sync folder (besides .sib folder)
    fn clear_sync_folder(&self) {
        let sib_path = Path::new(self.account_path.parent().unwrap());
        let _ = read_dir(&self.account_path)
            .unwrap()
            .filter_map(Result::ok)
            .filter(|x| !x.path().starts_with(&sib_path)) // ignore all files in .sib folder
            .map(|x| {
                if x.path().is_dir() {
                    let _ = std::fs::remove_dir_all(x.path());
                } else if x.path().is_file() {
                    let _ = std::fs::remove_file(x.path());
                }
            })
            .count();
    }

    /// True when checkout just succeeded.
    /// False when checkout just failed.
    /// None when no checkout in progress.
    /// Returns True/False only once per checkout.
    pub fn checkout_just_succeeded(&mut self) -> Option<bool> {
        let checkout_head = match &self.checkout_receiver {
            Some(r) => match r.try_recv() {
                Ok(checkout_head) => checkout_head,
                _ => return None,
            },
            None => return None,
        };
        self.checkout_receiver = None;
        self.save_checkout_head(checkout_head);
        return Some(true);
    }

    pub fn is_checkout_in_progress(&self) -> bool {
        return self.checkout_receiver.is_some();
    }

    pub fn is_done(&self) -> bool {
        match self.download_state {
            DownloadState::Done => true,
            _ => false,
        }
    }

    pub fn is_not_started(&self) -> bool {
        match self.download_state {
            DownloadState::None => true,
            _ => false,
        }
    }

    /// Does checkout in a parallel thread to not block main thread
    ///
    /// Returns new checkout head to self.checkout_receiver when finished.
    pub fn begin_checkout(&mut self, key: Arc<Crypto>) -> bool {
        // Likely later when optimizing more this will use more threads.
        use std::sync::mpsc::channel;
        use std::thread;

        if self.is_checkout_in_progress() {
            error!("Tried to chekcout while a checkout was already in progress");
            return false;
        }

        let current_head = self.load_head().unwrap();
        let checkout_head = self.load_checkout_head();
        if let Some(ref h) = checkout_head{
            if h.account != current_head.account {
                if !self.is_sync_folder_empty() {
                    error!("Current checkout is not from same account.  Aborting checkout.");
                    error!("Remove all old files in sync folder to checkout from new account.");
                    return false;
                }
            }
        }

        self.clear_sync_folder();  // TODO remove
        let (sender, receiver) = channel::<Head>();
        let account_path = self.account_path.clone();
        let shards = self.shards.clone();

        info!("Doing checkout of file tree\n{}", current_head.file_tree_hash);
        thread::spawn(move || {
            LocalFS::checkout(shards, &account_path, current_head.clone(), checkout_head, key);
            sender.send(current_head).unwrap();
        });

        self.checkout_receiver = Some(receiver);
        true
    }

    /// Look through existing sync folder and delete any files that match current head.
    /// All remaining files shall be renamed to *_old.* if there is a conflict.
    fn checkout(mut shards: Shards, account_path: &Path, current_head: Head, checkout_head: Option<Head>, key: Arc<Crypto>) {
        let sync_path = account_path.parent().unwrap().parent().unwrap();
        let store_path = Path::new(account_path).join("store");
        let new_file_tree_hash = current_head.file_tree_hash;
        let new_file_tree_path = store_path.join(new_file_tree_hash);
        let mut new_file_tree = FileTree::decode(&read_to_string(new_file_tree_path).expect("Failed reading file tree"));
        let mut file_hashes = LocalFS::hash_size_all_files(&sync_path);
        // 1. During checkout below remove files from file_hashes if they have been reused
        // 2. Afterwards go through fileTree from checkout_head and remove any files (from file
        //    system) also in file_hashes.

        debug!("Checking out file tree: \n{}", new_file_tree.encode());
        for blob_entry in new_file_tree.blobs.drain(..) {
            let size_paths = blob_entry.size_paths.decrypt(&key);
            shards.checkout(blob_entry.shards, size_paths, &key, &mut file_hashes);
        }
        if let Some(checkout_head) = checkout_head{
            LocalFS::checkout_remove_old(&account_path, checkout_head, &mut file_hashes, key);
        }
    }

    /// Remove files that existed in old checkout, but not in new
    fn checkout_remove_old(account_path: &Path, checkout_head: Head, file_hashes: &mut HashMap<Hash, (u64, Vec<PathBuf>)>, key: Arc<Crypto>) {
        let sync_path = account_path.parent().unwrap().parent().unwrap();
        let store_path = Path::new(account_path).join("store");
        let old_file_tree_hash = checkout_head.file_tree_hash;
        let old_file_tree_path = store_path.join(old_file_tree_hash);
        let mut old_file_tree = FileTree::decode(&read_to_string(old_file_tree_path).expect("Failed reading file tree"));
        let mut path_map: HashMap<PathBuf, Hash> = HashMap::new();

        for blob_entry in old_file_tree.blobs.drain(..) {
            let size_paths = blob_entry.size_paths.decrypt(&key);
            for sp in size_paths{
                for path in sp.paths {
                    path_map.insert(path, sp.hash.clone());
                }
            }
        }

        for (hash, (_, paths)) in file_hashes.drain(){
            for p in paths {
                let p_relative = PathBuf::from(p.strip_prefix(&sync_path).unwrap());
                if let Some(h) = path_map.get(&p_relative){
                    if *h == hash {
                        std::fs::remove_file(p).unwrap();
                    }
                }
            }
        }
    }

    /// Download all chunks of file tree
    fn next_download_file_tree(&mut self, account: &str) -> Option<(RequestChunk, RequestBy)> {
        let file_tree_state = match &mut self.download_state {
            DownloadState::FileTree(x) => x,
            _ => {
                error!("Called next_download_file_tree from wrong download_state");
                return None;
            }
        };

        let total_chunks = self.shards.get_num_chunks(&file_tree_state.hash);
        let chunk_idx_out = file_tree_state.chunk_idx;
        if chunk_idx_out >= total_chunks {
            return None; // wait for last file tree chunk
        }
        file_tree_state.chunk_idx += 1;
        let request_by = RequestBy::Peer(file_tree_state.peer_num.clone());
        let request_chunk = RequestChunk::new(
            String::from(account),
            String::from("-1"),
            file_tree_state.hash.clone(),
            chunk_idx_out,
        );
        return Some((request_chunk, request_by));
    }

    /// Download the first chunk of every shard
    fn next_download_chunk_0(&mut self, account: &str, my_shards: &Vec<bool>) -> Option<(RequestChunk, RequestBy)> {
        let (file_tree_shard_iterator, peer_num) = match &mut self.download_state {
            DownloadState::ShardsChunk0(x) => x,
            _ => {
                error!("Called next_download_chunk_0 from wrong download_state");
                return None;
            }
        };
        while let Some((shard_idx, shard_hash)) = file_tree_shard_iterator.next() {
            if !my_shards[shard_idx] && peer_num.is_some() {
                continue;
            }
            if my_shards[shard_idx] && !peer_num.is_some() {
                continue;
            }
            let request_chunk = RequestChunk::new(String::from(account), String::from("-1"), shard_hash, 0);
            let request_by = match peer_num {
                Some(p) => RequestBy::Peer(p.clone()),
                None => RequestBy::ShardIdx(shard_idx.clone()),
            };
            return Some((request_chunk, request_by));
        }
        debug!("Finished requesting first chunk of all shards");
        let chunk_iter = FileTreeChunkIter::new(file_tree_shard_iterator.file_tree.clone());
        let mut chunk_iters = Vec::new();
        for _ in 0..NUM_SHARDS {
            chunk_iters.push(chunk_iter.clone());
        }
        self.download_state = DownloadState::ShardsChunksAll((chunk_iters, peer_num.clone()));
        return None;
    }

    /// Download all remaining chunks of all shards
    fn next_download_chunk_all(
        &mut self,
        account: &str,
        my_shards: &Vec<bool>,
        congested_peers: &HashSet<PeerKey>,
        congested_shards: &Vec<bool>,
    ) -> Option<(RequestChunk, RequestBy)> {
        let (chunk_iters, peer_num) = match &mut self.download_state {
            DownloadState::ShardsChunksAll(x) => x,
            _ => {
                error!("Called next_download_chunk_all from wrong download_state");
                return None;
            }
        };

        if let Some(uploading_peer) = peer_num {
            if congested_peers.contains(uploading_peer) {
                // uploading peer is congested, so can't request anything
                return None;
            }
        }
        let mut all_requests_sent = true;
        for (current_shard, chunk_iter) in chunk_iters.iter_mut().enumerate() {
            if congested_shards[current_shard] {
                all_requests_sent = false;
                continue;
            }
            while let Some((shard_idx, shard_hash, chunk_idx)) = chunk_iter.current() {
                if shard_idx != current_shard {
                    chunk_iter.next_shard();
                    continue;
                }
                // TODO is this check needed?  Can't I just check if I have this chunk?
                if !my_shards[shard_idx] && peer_num.is_some() {
                    // We are uploading and I don't need to save this shard, so don't request it
                    chunk_iter.next_shard();
                    continue;
                }
                // TODO is this check needed?  Can't I just check if I have this chunk?
                if my_shards[shard_idx] && !peer_num.is_some() {
                    // We are downloading and I should already have this shard, so don't request it
                    chunk_iter.next_shard();
                    continue;
                }
                if !self.shards.is_chunk_received(shard_hash.clone(), 0) {
                    // Have not yet received first chunk of this shard.  Keep waiting.
                    all_requests_sent = false;
                    break;
                }
                let total_chunks = self.shards.get_num_chunks(&shard_hash) as usize;
                if chunk_idx >= total_chunks {
                    // we have requested last chunk for this shard
                    chunk_iter.next_shard();
                    continue;
                }
                if self.shards.is_chunk_received(shard_hash.clone(), chunk_idx as u64) {
                    // We already have this chunk
                    chunk_iter.next();
                    continue;
                }
                let request_chunk =
                    RequestChunk::new(String::from(account), String::from("-1"), shard_hash, chunk_idx as u64);
                chunk_iter.next();
                if let Some(p) = peer_num {
                    return Some((request_chunk, RequestBy::Peer(p.clone())));
                } else {
                    return Some((request_chunk, RequestBy::ShardIdx(shard_idx.clone())));
                }
            }
        }
        if !all_requests_sent {
            // Can't make another request because of congestion,
            // but we are not done downloading yet.
            return None;
        }
        debug!("Download done");
        if let Some(_) = peer_num {
            // We are download files because peer_num sent a new head.  No checkout needed.
            self.download_state = DownloadState::Done;
        } else {
            // We are downloading files because of a download request.  All shards recieved,
            // not we need to checkout.
            self.download_state = DownloadState::Checkout(chunk_iters[0].shard_iter.clone());
        }
        None
    }

    /// Get next chunk to request for download
    ///
    /// * congested_shards:  Dont request shards from any in this list.  This is useful for peer
    /// connections that are currently congested.
    pub fn get_next_download(
        &mut self,
        my_shards: &Vec<bool>,
        congested_peers: &HashSet<PeerKey>,
        congested_shards: &Vec<bool>,
        account: &str,
    ) -> Option<(RequestChunk, RequestBy)> {
        match self.download_state {
            DownloadState::FileTree(_) => self.next_download_file_tree(account),
            DownloadState::ShardsChunk0(_) => self.next_download_chunk_0(account, my_shards),
            DownloadState::ShardsChunksAll(_) => {
                self.next_download_chunk_all(account, my_shards, congested_peers, congested_shards)
            }
            _ => None,
        }
    }

    pub fn might_request_download(&self) -> bool {
        match self.download_state {
            DownloadState::FileTree(_) => true,
            DownloadState::ShardsChunk0(_) => true,
            DownloadState::ShardsChunksAll(_) => true,
            _ => false,
        }
    }

    pub fn begin_download(&mut self) {
        let tree_iter = self.make_file_tree_iter(&self.current_file_tree_hash().unwrap());
        self.download_state = DownloadState::ShardsChunk0((tree_iter, None));
    }

    pub fn verify_percent(&mut self, hash: ShardHash, shards: &Vec<bool>) -> (i64, i64) {
        if !self.shards.all_chunks_received(&hash) {
            return (0, -1); // no file tree yet
        }
        if !self.shards.verify_hash(&hash) {
            warn!("File tree hash verification failed. \nFiletree hash {}", &hash);
            return (-1, -1);
        }
        let tree_iter = self.make_file_tree_iter(&hash);
        self.verify_tree_percent(tree_iter, shards)
    }

    fn verify_tree_percent(&mut self, tree: FileTreeShardIter, shards: &Vec<bool>) -> (i64, i64) {
        let mut overall_received = 0_i64;
        let mut overall_total = 0_i64;
        let mut unknown_total = false;
        for (_, ref shard_hash) in tree.filter(|(shard_idx, _)| shards[*shard_idx]) {
            let (received, total) = self.shards.fraction_chunks_received(shard_hash);
            if total < 0 {
                unknown_total = true;
            }
            let fully_received = received > 0 && received == total;
            if fully_received && !self.shards.verify_hash(shard_hash) {
                warn!("hash verification fail. \nShard: {}", shard_hash);
            } else {
                overall_received += received;
            }
            overall_total += total;
        }
        if unknown_total {
            overall_total = -1;
        }
        (overall_received, overall_total)
    }

    /// If a shard has all chunks but final hash does not match then delete whole shard
    pub fn reset_shards_failing_verification(&mut self) {
        let file_tree = match self.download_state {
            DownloadState::Checkout(ref ft) => &ft.file_tree,
            DownloadState::ShardsChunksAll((ref chunk_iters, _)) => &chunk_iters[0].shard_iter.file_tree,
            _ => {
                return;
            }
        };

        let mut fully_received_shards: Vec<ShardHash> = Vec::new();
        for entry in file_tree.blobs.iter() {
            let mut failed_verify: Vec<ShardHash> = entry
                .shards
                .iter()
                .filter(|x| self.shards.all_chunks_received(x))
                .map(|x| x.clone())
                .collect();
            fully_received_shards.append(&mut failed_verify);
        }
        for shard_hash in fully_received_shards {
            if !self.shards.verify_hash(&shard_hash) {
                warn!("Shard failed verification.  Deleting.\nShard: {}", &shard_hash);
                self.shards.delete(&shard_hash);
            }
        }
    }

    /// See if we have enough shards of every blob to do a checkout
    pub fn enough_shards_for_checkout(&mut self) -> bool {
        let file_tree = match self.download_state {
            DownloadState::Checkout(ref ft) => &ft.file_tree,
            DownloadState::ShardsChunksAll((ref chunk_iters, _)) => &chunk_iters[0].shard_iter.file_tree,
            _ => return false,
        };

        for entry in file_tree.blobs.iter() {
            let received_shards = entry
                .shards
                .iter()
                .filter(|x| self.shards.all_chunks_received(x))
                .count();
            if received_shards < crate::tune::DATA_SHARDS {
                return false;
            }
        }
        return true;
    }

    /// Path to head file
    fn head_path(&self) -> PathBuf{
        Path::new(self.account_path.parent().unwrap()).join("head.json")
    }
    
    /// Also caches head in RAM for fast loading
    fn save_head(&mut self, head: Head) {
        crate::util::write_to_json(&head, &self.head_path()).unwrap();
        self.head_cache = Some(head);
    }

    /// Tries to cache a head file to RAM if there is one
    fn try_cache_head(&mut self) {
        if self.head_path().exists() {
            self.head_cache = Some(crate::util::read_from_json(&self.head_path()).unwrap());
        }
    }

    fn has_head(&self) -> bool {
        self.head_path().exists()
    }

    /// Returns the current head
    pub fn load_head(&self) -> std::io::Result<Head> {
        if let Some(ref head) = self.head_cache {
            return Ok(head.clone());
        } else {
            let head: Head = crate::util::read_from_json(&self.head_path())?;
            return Ok(head);
        }
    }

    /// Returns the hash of file tree pointed to by current head
    pub fn current_file_tree_hash(&self) -> std::io::Result<Hash> {
        let head = self.load_head()?;
        Ok(head.file_tree_hash)
    }

    /// Path to head file for checkout
    fn checkout_head_path(&self) -> PathBuf{
        Path::new(self.account_path.parent().unwrap()).join("checkoutHead.json")
    }

    /// Save the head used for last checkout
    fn save_checkout_head(&mut self, checkout_head: Head) {
        crate::util::write_to_json(&checkout_head, &self.checkout_head_path() ).unwrap();
    }

    /// Returns the head used for last checkout
    pub fn load_checkout_head(&self) -> Option<Head> {
        if !self.checkout_head_path().exists(){
            return None;
        }
        if let Ok(checkout_head) = crate::util::read_from_json(&self.checkout_head_path()){
            return Some(checkout_head);
        }
        None
    }

    /// Caches result so subsequent calls are fast
    fn make_file_tree_iter(&mut self, file_tree_hash: &ShardHash) -> FileTreeShardIter {
        if let Some((ref hash, ref ft)) = self.file_tree_shard_iter_cache {
            if hash == file_tree_hash {
                return ft.clone();
            }
        }
        let file_tree_str = self.shards.read_to_string(file_tree_hash);
        let file_tree = FileTree::decode(&file_tree_str);
        let ft_iter = FileTreeShardIter::new(file_tree);
        self.file_tree_shard_iter_cache = Some((file_tree_hash.clone(), ft_iter.clone()));
        ft_iter
    }

    pub fn new_head(&mut self, head: Head) {
        let file_tree_state = FileTreeRequestState::new(head.file_tree_hash.clone(), head.uploading_peer.clone(), 0);
        self.download_state = DownloadState::FileTree(file_tree_state);
        self.save_head(head.clone());
        self.shards.init_shard(head.file_tree_size, head.file_tree_hash);
    }

    pub fn save_chunk(&mut self, chunk: SaveChunk) {
        self.shards.save_chunk(chunk);
        if let DownloadState::FileTree(ref mut file_tree_state) = self.download_state {
            if self.shards.all_chunks_received(&file_tree_state.hash) {
                debug!("Downloaded whole file tree");
                let file_tree_str = self.shards.read_to_string(&file_tree_state.hash);
                let file_tree = FileTree::decode(&file_tree_str);
                let file_tree_shard_iterator = FileTreeShardIter::new(file_tree);
                let shard_chunk_0_state = (file_tree_shard_iterator, Some(file_tree_state.peer_num.clone()));
                self.download_state = DownloadState::ShardsChunk0(shard_chunk_0_state);
            }
        }
    }

    /// Remove all shards not referenced by current file tree
    pub fn clean(&mut self, shards: &Vec<bool>) {
        let file_tree_hash = self.current_file_tree_hash().unwrap();
        let tree_iter = self.make_file_tree_iter(&file_tree_hash);
        let mut my_hashes: HashSet<ShardHash> = tree_iter
            .filter(|(shard_idx, _)| shards[*shard_idx as usize])
            .map(|(_, hash)| hash)
            .collect();
        // also keep chunk files
        my_hashes.extend(
            my_hashes
                .clone()
                .iter()
                .map(|x| String::from(x) + "_c")
                .collect::<HashSet<ShardHash>>(),
        );
        my_hashes.insert(file_tree_hash.clone());
        my_hashes.insert(String::from(file_tree_hash) + "_c");
        let store_path = Path::new(&self.account_path).join("store");
        read_dir(store_path)
            .unwrap()
            .filter_map(Result::ok)
            .map(|x| {
                let p = x.path();
                let hash = String::from(p.file_name().unwrap().to_str().unwrap());
                if !my_hashes.contains(&hash) {
                    self.shards.delete(&hash);
                }
            })
            .count();
        self.shards.flush_all();
    }

    pub fn get_chunk(&mut self, hash: &ShardHash, chunk_idx: u64, buf: &mut [u8]) -> (u64, u64) {
        self.shards.get_chunk(hash, chunk_idx, buf)
    }

    pub fn status(&self) -> String {
        let mut status = String::new();
        let short_account_name = self.account_path.file_name().unwrap().to_str().unwrap()[0..4].to_string();
        status.push_str(&format!("FS status\naccount: {}", short_account_name));
        return status;
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::util::*;
    use std::error::Error;
    use std::fs::*;
    use std::result::Result;

    /// Stage and block until finished
    fn stage_blocking(local_fs: &mut LocalFS, peer_num: String, key: Arc<Crypto>) -> Head {
        use std::{thread, time};
        local_fs.begin_staging(peer_num, key, 0_u64);
        loop {
            if let Some(head) = local_fs.recv_staging_finished_head() {
                local_fs.save_head(head.clone());
                return head;
            }
            thread::sleep(time::Duration::from_millis(1));
        }
    }

    /// Checkout and block until finished
    fn checkout_blocking(local_fs: &mut LocalFS, head: &Head, key: Arc<Crypto>) {
        use std::{thread, time};
        local_fs.save_head(head.clone());
        local_fs.begin_checkout(key);
        loop {
            if let Some(_success) = local_fs.checkout_just_succeeded() {
                return;
            }
            thread::sleep(time::Duration::from_millis(1));
        }
    }


    // Basic checkout and stage of single file
    #[test]
    fn stage_checkout_one_file() -> Result<(), Box<dyn Error>> {
        init_logger();
        let curr_dir = std::env::current_dir()?;
        let mut p_sync = PathBuf::from(&curr_dir);
        p_sync.push("temp_local_fs_stage_checkout_one_file/sync");
        create_dir_all(&p_sync)?;

        let p_test_file = Path::new(&p_sync).join("test.txt");
        write(&p_test_file, "testing123")?;

        let p_account = Path::new(&p_sync).join(".sib/0");
        let mut local_fs = LocalFS::new(&p_account);
        let key = Arc::new(Crypto::new("hunter2"));
        let head_1 = stage_blocking(&mut local_fs, String::from("7"), key.clone());
        remove_file(&p_test_file)?;
        checkout_blocking(&mut local_fs, &head_1, key.clone());
        let head_2 = stage_blocking(&mut local_fs, String::from("7"), key);
        assert_eq!(head_1.file_tree_hash, head_2.file_tree_hash);

        drop(local_fs);
        remove_dir_all(p_sync.parent().ok_or("")?)?;
        Ok(())
    }

    // Stage one file, then reload local_fs and read shard
    #[test]
    fn reload_shard() -> Result<(), Box<dyn Error>> {
        init_logger();
        let curr_dir = std::env::current_dir()?;
        let mut p_sync = PathBuf::from(&curr_dir);
        p_sync.push("temp_local_fs_reload_shard/sync");
        create_dir_all(&p_sync)?;

        let p_test_file = Path::new(&p_sync).join("test.txt");
        write(&p_test_file, "testing123")?;

        let p_account = Path::new(&p_sync).join(".sib/0");
        let mut local_fs = LocalFS::new(&p_account);
        let key = Arc::new(Crypto::new("hunter2"));
        let head_1 = stage_blocking(&mut local_fs, String::from("7"), key.clone());
        remove_file(&p_test_file)?;
        drop(local_fs);
        let mut local_fs = LocalFS::new(&p_account); // reload local_fs
        checkout_blocking(&mut local_fs, &head_1, key.clone());
        let head_2 = stage_blocking(&mut local_fs, String::from("7"), key);
        assert_eq!(head_1.file_tree_hash, head_2.file_tree_hash);

        drop(local_fs);
        remove_dir_all(p_sync.parent().ok_or("")?)?;
        Ok(())
    }

    // Basic folder is handled
    #[test]
    fn stage_checkout_folder() -> Result<(), Box<dyn Error>> {
        init_logger();
        let curr_dir = std::env::current_dir()?;

        // comparison folder (what we expect)
        let mut p_compare = PathBuf::from(&curr_dir);
        p_compare.push("temp_local_fs_stage_checkout_folder/compare");
        write_random_file("temp_local_fs_stage_checkout_folder/compare/b.txt", 0.1);
        write_random_file("temp_local_fs_stage_checkout_folder/compare/folder/c.txt", 0.1);

        // sync folder
        let p_sync = Path::new(&curr_dir).join("temp_local_fs_stage_checkout_folder/sync");
        let mut p_sync_sub_folder = p_sync.clone();
        p_sync_sub_folder.push("folder");
        create_dir_all(p_sync_sub_folder).unwrap();
        copy(
            "./temp_local_fs_stage_checkout_folder/compare/b.txt",
            "./temp_local_fs_stage_checkout_folder/sync/b.txt",
        )
        .unwrap();
        copy(
            "./temp_local_fs_stage_checkout_folder/compare/folder/c.txt",
            "./temp_local_fs_stage_checkout_folder/sync/folder/c.txt",
        )
        .unwrap();

        let accout_path = Path::new(&p_sync).join(".sib/0");
        let mut local_fs = LocalFS::new(&accout_path);
        let key = Arc::new(Crypto::new("hunter2"));
        let head_1 = stage_blocking(&mut local_fs, String::from("7"), key.clone());
        remove_file("./temp_local_fs_stage_checkout_folder/sync/b.txt")?;
        remove_dir_all("./temp_local_fs_stage_checkout_folder/sync/folder/")?;
        checkout_blocking(&mut local_fs, &head_1, key.clone());

        tree_compare(&p_compare, &p_sync);

        drop(local_fs);
        remove_dir_all(p_sync.parent().ok_or("")?)?;
        Ok(())
    }

    // Duplicate files are only stored once
    #[test]
    fn stage_duplicate() -> Result<(), Box<dyn Error>> {
        init_logger();
        let curr_dir = std::env::current_dir()?;

        // comparison folder (what we expect)
        let mut p_compare = PathBuf::from(&curr_dir);
        p_compare.push("temp_local_fs_duplicate/compare");
        write_random_file("temp_local_fs_duplicate/compare/b.txt", 0.1);
        copy(
            "./temp_local_fs_duplicate/compare/b.txt",
            "./temp_local_fs_duplicate/compare/c.txt",
        )
        .unwrap();

        // sync folder
        let p_sync = Path::new(&curr_dir).join("temp_local_fs_duplicate/sync");
        create_dir_all(&p_sync).unwrap();
        copy(
            "./temp_local_fs_duplicate/compare/b.txt",
            "./temp_local_fs_duplicate/sync/b.txt",
        )
        .unwrap();
        copy(
            "./temp_local_fs_duplicate/compare/c.txt",
            "./temp_local_fs_duplicate/sync/c.txt",
        )
        .unwrap();

        let p_account = Path::new(&p_sync).join(".sib/0");
        let mut local_fs = LocalFS::new(&p_account);
        let key = Arc::new(Crypto::new("hunter2"));
        let head_1 = stage_blocking(&mut local_fs, String::from("7"), key.clone());
        remove_file("./temp_local_fs_duplicate/sync/b.txt")?;
        remove_file("./temp_local_fs_duplicate/sync/c.txt")?;
        checkout_blocking(&mut local_fs, &head_1, key.clone());

        tree_compare(&p_compare, &p_sync);

        drop(local_fs);
        remove_dir_all(p_sync.parent().ok_or("")?)?;
        Ok(())
    }
}
