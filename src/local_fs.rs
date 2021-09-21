use crate::crypto::Crypto;
use crate::file_tree::{FileTree, FileTreeChunkIter, FileTreeShardIter};
use crate::payloads::{Download, Head, RequestChunk, SaveChunk};
use crate::shard::Shards;
use crate::stager::Stager;
use crate::tune::NUM_SHARDS;
use crate::partial_folder::PartialFolder;
use crate::util::{MapHashPaths, PeerId, ShardHash};
use crate::hash_util::Hash;
use crate::local_file_hashes::LocalFileHashes;
use log::{debug, error, info, warn};
use std::collections::{HashMap, HashSet};
use std::fs::read_dir;
use std::io::{Error, ErrorKind};
use std::path::{Path, PathBuf};
use std::sync::mpsc::Receiver;
use std::sync::{Arc, Mutex};

/// Manage the local files for one account
///
/// Handles shards and downloading
pub struct LocalFS {
    shards: Shards,
    download_state: DownloadState,
    account_path: PathBuf,
    // Receives notification from a possible staging thread if staging has finished
    staging_receiver: Option<Receiver<Head>>,
    // Returns true when finished checkout
    // Head: Current head being checked out
    // i64:  Bytes done
    // i64:  Bytes total
    checkout_status: Arc<Mutex<Option<(Head, i64, i64)>>>,
    // Cache Head so we don't have to parse json every time we need it
    head_cache: Option<Head>,
    // Cache shard iter so we don't have to parse json every time we need it
    // ShardHash:          Hash of the file tree
    // FileTreeShardIter:  Actual file tree shard iterator that is expensive to build
    file_tree_shard_iter_cache: Option<(ShardHash, FileTreeShardIter)>,
    master_key: Option<Arc<Crypto>>,  // TODO: code smell that master key is stored here as well as account
}

/// Iterates though all pieces of data needed to checkout a specific hash
///
/// Downloads file tree, first chunks of all shards, then all chunks of all shards
enum DownloadState {
    None,
    FileTree(FileTreeRequestState),
    // File tree shard iterator, possible peer_num to download from
    ShardsChunk0((FileTreeShardIter, Option<PeerId>)),
    // Vec of chunk iters for each shard, possible peer to download from
    ShardsChunksAll((Vec<FileTreeChunkIter>, Option<PeerId>)), // TODO make array instead of vec?
    Done,
}

struct FileTreeRequestState {
    pub hash: ShardHash,
    pub peer_num: String,
    pub chunk_idx: u64,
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
            checkout_status: Arc::new(Mutex::new(None)),
            head_cache: None,
            file_tree_shard_iter_cache: None,
            master_key: None,
        };
        lfs.try_cache_head();
        return lfs;
    }

    pub fn set_master_key(&mut self, key: Arc<Crypto>) {
        self.master_key = Some(key);
    }

    /// Beging staging in parallel thread
    ///
    /// Fails if staging already in progress
    /// Uses 2 nonces.
    pub fn begin_staging(&mut self, peer_num: String, key: Arc<Crypto>, nonce: u64) {
        use std::sync::mpsc::sync_channel;
        use std::thread;

        if self.is_staging() {
            error!("Tried to stage while a staging was already in progress");
            return;
        }

        let (sender, receiver) = sync_channel(0);
        let account_path = self.account_path.clone();
        let shards = self.shards.clone();
        let mut file_tree = None;
        if self.has_head() {
            if let Ok(file_tree_hash) = self.current_file_tree_hash() {
                let file_tree_str = self.shards.read_to_string(&file_tree_hash);
                file_tree = Some(FileTree::decode(&file_tree_str));
            }
        }
        let partial_folder = PartialFolder::load(&self.sync_path()).checkout;

        thread::spawn(move || {
            let mut stager = Stager::new(shards, account_path, peer_num, key, nonce, file_tree, sender, partial_folder);
            stager.stage();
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
    pub fn get_next_staging_head(&mut self) -> Option<Head> {
        let r = match &self.staging_receiver {
            Some(r) => r,
            None => {
                return None;
            }
        };
        let head = match r.try_recv() {
            Ok(h) => h,
            _ => {
                return None;
            }
        };
        if head.partial_centi_percent == 10_000 {
            // all blobs done staging
            self.staging_receiver = None;
        }
        self.save_head(head.clone());
        self.save_checkout_head(&head);  // set as checkedout head
        return Some(head);
    }

    /// Monitors download progress and does checkout when ready
    ///
    /// True when downloading and checkout just finished
    pub fn cycle(&mut self, key: Arc<Crypto>) -> bool {
        self.try_cache_head();
        if let Some(success) = self.checkout_just_succeeded() {
            self.download_state = DownloadState::Done;
            return success;
        }

        let _try_checkout = match self.download_state {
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

    /// Are there any files in sync folder
    fn is_sync_folder_empty(&self) -> bool {
        let sib_path = Path::new(self.account_path.parent().unwrap());
        let files_in_sync_folder = read_dir(self.sync_path())
            .unwrap()
            .filter_map(Result::ok)
            .filter(|x| !x.path().starts_with(&sib_path)) // ignore all files in .sib folder
            .count();
        files_in_sync_folder == 0
    }

    /// True when checkout just succeeded.
    /// False when checkout just failed.
    /// None when no checkout in progress.
    /// Returns True/False only once per checkout.
    fn checkout_just_succeeded(&mut self) -> Option<bool> {
        let checkout_head = match *self.checkout_status.lock().unwrap() {
            Some(ref x) => {
                let bytes_done = x.1;
                let bytes_tot = x.2;
                if bytes_tot <= 0 || bytes_done != bytes_tot {
                    return None;
                }
                x.0.clone()
            }
            None => {
                return None;
            }
        };
        *self.checkout_status.lock().unwrap() = None;
        self.save_checkout_head(&checkout_head);
        return Some(true);
    }

    pub fn is_checkout_in_progress(&self) -> bool {
        return self.checkout_status.lock().unwrap().is_some();
    }

    pub fn download_status(&mut self) -> Download {
        match self.download_state {
            DownloadState::Done => {
                return Download::StatusDone;
            }
            DownloadState::None => {
                return Download::StatusNotStarted;
            }
            _ => {}
        }
        if let Some(ref x) = *self.checkout_status.lock().unwrap() {
            let bytes_done = x.1;
            let bytes_tot = x.2;
            return Download::StatusCheckout(bytes_done, bytes_tot);
        }

        if let Ok(file_tree_hash) = self.current_file_tree_hash() {
            let all_shards = vec![true; NUM_SHARDS];
            let (ver, tot) = self.verify_percent(file_tree_hash, &all_shards);
            return Download::StatusDownloading(ver, tot);
        }
        return Download::StatusDownloading(0, -1);
    }

    fn sync_path(&self) -> PathBuf {
        PathBuf::from(self.account_path.parent().unwrap().parent().unwrap())
    }

    /// Does checkout in a parallel thread to not block main thread
    ///
    /// Returns new checkout head to self.checkout_status when finished.
    /// Returns false directly if checkout did not start.
    pub fn begin_checkout(&mut self, key: Arc<Crypto>) -> bool {
        if self.is_checkout_in_progress() {
            error!("Tried to chekcout while a checkout was already in progress");
            return false;
        }

        let current_head = self.load_head().unwrap();
        let checkout_head = self.load_checkout_head();
        if let Some(ref h) = checkout_head {
            if h.account != current_head.account {
                if !self.is_sync_folder_empty() {
                    error!("Current checkout is not from same account.  Aborting checkout.");
                    error!("Remove all old files in sync folder to checkout from new account.");
                    return false;
                }
            }
        }

        let status = self.checkout_status.clone();
        let sync_path = self.sync_path();
        let mut shards = self.shards.clone();
        *self.checkout_status.lock().unwrap() = Some((self.load_head().unwrap(), 0, -1));
        let partial_folders = PartialFolder::load(&self.sync_path());

        info!("Doing checkout of file tree\n{}", current_head.file_tree_hash);
        info!("Partial folder: {}", partial_folders.download);
        std::thread::spawn(move || {
            let unused_files = LocalFS::checkout(&mut shards, &sync_path, &current_head, &key, &status, &partial_folders.download);
            if let Some(checkout_head) = checkout_head {
                let file_tree_string = shards.read_to_string(&checkout_head.file_tree_hash);
                let mut old_file_tree = FileTree::decode(&file_tree_string);
                old_file_tree.filter_partial(&key, &partial_folders.checkout);
                LocalFS::checkout_remove_old(&sync_path, old_file_tree, &key, unused_files);
            }
            let mut partial_folder_new = PartialFolder::load(&sync_path);
            partial_folder_new.checkout = partial_folders.download;
            partial_folder_new.save(&sync_path);

            *status.lock().unwrap() = Some((current_head, 100, 100));
        });
        true
    }

    /// Checkout given head
    ///
    /// All remaining files are renamed to *_old#.* if there is a conflict.
    /// Return list of files in current sync folder that are not part of latest checkout.
    fn checkout(
        shards: &mut Shards,
        sync_path: &Path,
        head: &Head,
        key: &Crypto,
        status: &Mutex<Option<(Head, i64, i64)>>,
        partial_folder: &str,
    ) -> MapHashPaths {
        let file_tree_string = shards.read_to_string(&head.file_tree_hash);
        let mut file_tree = FileTree::decode(&file_tree_string);
        file_tree.filter_partial(key, partial_folder);
        let total_bytes = file_tree.total_size(key);
        let mut done_bytes = 0_u64;
        *status.lock().unwrap() = Some((head.clone(), done_bytes as i64, total_bytes as i64 + 1));
        let mut unused_files = LocalFileHashes::hash_size_all_files(&sync_path);
        // Could be switched to mulithreaded par_for for big speedup
        for blob_entry in file_tree.blobs.drain(..) {
            let size_paths = blob_entry.size_paths.decrypt(&key);
            done_bytes += size_paths.iter().map(|sp| sp.size * sp.paths.len() as u64).sum::<u64>();
            shards.checkout(blob_entry.shards, size_paths, &key, &mut unused_files);
            *status.lock().unwrap() = Some((head.clone(), done_bytes as i64, total_bytes as i64 + 1));
        }
        unused_files
    }

    /// Remove files that existed in old checkout, but not in new
    ///
    /// We want to remove files that were deleted in a new checkout, but we don't want to remove
    /// files that were changed locally.
    fn checkout_remove_old(
        sync_path: &Path,
        mut old_file_tree: FileTree,
        key: &Crypto,
        mut unused_files: MapHashPaths,
    ) {
        let mut path_map: HashMap<PathBuf, Hash> = HashMap::new();
        for blob_entry in old_file_tree.blobs.drain(..) {
            let size_paths = blob_entry.size_paths.decrypt(&key);
            for sp in size_paths {
                for path in sp.paths {
                    path_map.insert(path, sp.hash.clone());
                }
            }
        }

        for (hash, (_, paths)) in unused_files.drain() {
            for p in paths {
                let p_relative = PathBuf::from(p.strip_prefix(&sync_path).unwrap());
                if let Some(h) = path_map.get(&p_relative) {
                    if *h == hash {
                        let _ = std::fs::remove_file(p);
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
            if self.shards.all_chunks_received(&shard_hash) {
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
        congested_peers: &HashSet<PeerId>,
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
                if !my_shards[shard_idx] && peer_num.is_some() {
                    // We are uploading and I don't need to save this shard, so don't request it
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
            // now we wait for checkout.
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
        congested_peers: &HashSet<PeerId>,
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

    pub fn begin_download(&mut self, partial_folder: &str) {
        let mut partial_folder_file = PartialFolder::load(&self.sync_path());
        partial_folder_file.download = String::from(partial_folder);
        partial_folder_file.save(&self.sync_path());
        let tree_iter = self.make_file_tree_iter(&self.current_file_tree_hash().unwrap(), partial_folder);
        //error!("tree_iter: {:?}", tree_iter);  // TODO debug
        self.download_state = DownloadState::ShardsChunk0((tree_iter, None));
    }

    /// Verify how many chunks of current head we have stored locally
    ///
    /// Returns (0, -1) if we have no file tree and don't know how many chunks there are.
    pub fn verify_percent(&mut self, hash: ShardHash, shards: &Vec<bool>) -> (i64, i64) {
        if !self.shards.is_hash_verified(&hash) {
            if !self.shards.all_chunks_received(&hash) {
                return (0, -1); // no file tree yet
            }
            if !self.shards.verify_hash(&hash) {
                warn!("File tree hash verification failed. \nFiletree hash {}", &hash);
                return (-1, -1);
            }
        }
        let partial_folder = "";
        let tree_iter = self.make_file_tree_iter(&hash, &partial_folder);
        self.verify_tree_percent(tree_iter, shards)
    }

    /// Verify how many chunks of given tree we have stored locally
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
            if fully_received && !self.shards.is_hash_verified(shard_hash) && !self.shards.verify_hash(shard_hash) {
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
            DownloadState::ShardsChunksAll((ref chunk_iters, _)) => &chunk_iters[0].shard_iter.file_tree,
            _ => return false,
        };

        for entry in file_tree.blobs.iter() {
            let received_shards = entry
                .shards
                .iter()
                .filter(|x| self.shards.all_chunks_received(x))  // TODO: should there be a verify here?
                .count();
            if received_shards < crate::tune::DATA_SHARDS {
                return false;
            }
        }
        return true;
    }

    /// Path to head file
    fn head_path(&self) -> PathBuf {
        Path::new(&self.account_path).join("head.json")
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
        }
        if !self.head_path().exists() {
            return Err(Error::new(ErrorKind::NotFound, "no head"));
        }
        let head: Head = crate::util::read_from_json(&self.head_path())?;
        return Ok(head);
    }

    /// Returns the hash of file tree pointed to by current head
    pub fn current_file_tree_hash(&self) -> std::io::Result<Hash> {
        let head = self.load_head()?;
        Ok(head.file_tree_hash)
    }

    /// Path to head file for checkout
    fn checkout_head_path(&self) -> PathBuf {
        Path::new(self.account_path.parent().unwrap()).join("checkoutHead.json")
    }

    /// Save the head used for last checkout
    fn save_checkout_head(&mut self, checkout_head: &Head) {
        crate::util::write_to_json(&checkout_head, &self.checkout_head_path()).unwrap();
    }

    /// Returns the head used for last checkout
    pub fn load_checkout_head(&self) -> Option<Head> {
        if !self.checkout_head_path().exists() {
            return None;
        }
        if let Ok(checkout_head) = crate::util::read_from_json(&self.checkout_head_path()) {
            return Some(checkout_head);
        }
        None
    }

    /// Caches result so subsequent calls for same hash are fast
    fn make_file_tree_iter(&mut self, file_tree_hash: &ShardHash, partial_folder: &str) -> FileTreeShardIter {
        if let Some((ref hash, ref ft)) = self.file_tree_shard_iter_cache {
            if (hash == file_tree_hash) && (partial_folder == ft.file_tree.partial_folder) {
                return ft.clone();
            }
        }
        let file_tree_str = self.shards.read_to_string(file_tree_hash);
        let mut file_tree = FileTree::decode(&file_tree_str);
        if let Some(ref key) = self.master_key {
            file_tree.filter_partial(key, partial_folder);
        }
        else if partial_folder != "" {
            error!("Tried to create partial FileTree but do not have master key");
            error!("Using full FileTree");
        }
        let ft_iter = FileTreeShardIter::new(file_tree);
        self.file_tree_shard_iter_cache = Some((file_tree_hash.clone(), ft_iter.clone()));
        ft_iter
    }

    /// Update current head
    ///
    /// This will start a new download process to download all shards this peer should store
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

    /// Remove selected shards from given file tree
    pub fn clean_one_file_tree(&mut self, file_tree_hash: &ShardHash, shards: &Vec<bool>) {
        let partial_folder = "";
        let tree_iter = self.make_file_tree_iter(&file_tree_hash, &partial_folder);
        for (shard_idx, shard_hash) in tree_iter {
            if shards[shard_idx as usize] {
                self.shards.delete(&shard_hash);
            }
        }
        self.shards.flush_all();
    }

    /// Get a list of missing shards we should have
    pub fn missing_shards(&mut self, shards: &Vec<bool>) -> Vec<ShardHash> {
        let mut missing: Vec<ShardHash> = Vec::new();
        let file_tree_hash = self.current_file_tree_hash().unwrap();
        let partial_folder = "";
        let tree_iter = self.make_file_tree_iter(&file_tree_hash, partial_folder);
        for (_, ref shard_hash) in tree_iter.filter(|(shard_idx, _)| shards[*shard_idx]){
            if !self.shards.all_chunks_received(shard_hash){
                missing.push(shard_hash.clone());
            }
        }
        missing
    }

    /// Remove all shards not referenced by current file tree
    ///
    /// Also keep FileTree of current checkout
    pub fn clean_all(&mut self, shards: &Vec<bool>) {
        let mut retain: HashSet<ShardHash> = HashSet::new();

        {
            let file_tree_hash = self.current_file_tree_hash().unwrap();
            let partial_folder = "";
            let tree_iter = self.make_file_tree_iter(&file_tree_hash, partial_folder);
            retain.extend(
                tree_iter
                    .filter(|(shard_idx, _)| shards[*shard_idx as usize])
                    .map(|(_, hash)| hash)
                    .collect::<HashSet<Hash>>(),
            );
            // also keep chunk files
            retain.extend(
                retain
                    .clone()
                    .iter()
                    .map(|x| String::from(x) + "_c")
                    .collect::<HashSet<Hash>>(),
            );
            retain.insert(file_tree_hash.clone());
            retain.insert(String::from(file_tree_hash) + "_c");
        }

        if let Some(checkout_head) = self.load_checkout_head() {
            if checkout_head.account == self.account() {
                retain.insert(checkout_head.file_tree_hash.clone());
                retain.insert(String::from(checkout_head.file_tree_hash) + "_c");
            }
        }

        let store_path = Path::new(&self.account_path).join("store");
        self.shards.flush_all();
        read_dir(store_path)
            .unwrap()
            .filter_map(Result::ok)
            .map(|x| {
                let p = x.path();
                let hash = String::from(p.file_name().unwrap().to_str().unwrap());
                if !retain.contains(&hash) {
                    self.shards.delete(&hash);
                }
            })
            .count();
        self.shards.flush_all();
    }

    fn account(&self) -> String {
        let file_name = self.account_path.file_name().unwrap();
        file_name.to_str().unwrap().parse().unwrap()
    }

    pub fn get_chunk(&mut self, hash: &ShardHash, chunk_idx: u64, buf: &mut [u8]) -> (u64, u64) {
        self.shards.get_chunk(hash, chunk_idx, buf)
    }

    pub fn status(&self) -> String {
        let mut status = String::new();
        status.push_str(&format!("FS status\naccount: {}", self.account()[0..4].to_string()));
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
            if let Some(head) = local_fs.get_next_staging_head() {
                if head.partial_centi_percent == 10_000 {
                    local_fs.save_head(head.clone());
                    return head;
                }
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
        let test_dir = TestDir::from_cur_dir("temp_local_fs_stage_checkout_one_file");
        let p_sync = PathBuf::from(&test_dir.path.join("sync"));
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
        Ok(())
    }

    // Stage one file, then reload local_fs and read shard
    #[test]
    fn reload_shard() -> Result<(), Box<dyn Error>> {
        init_logger();
        let test_dir = TestDir::from_cur_dir("temp_local_fs_reload_shard");
        let p_sync = PathBuf::from(&(test_dir.path.join("sync")));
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

    // One file is changed locally and conflicts with new checkout
    #[test]
    fn stage_checkout_conflict() -> Result<(), Box<dyn Error>> {
        init_logger();
        let test_dir = TestDir::from_cur_dir("temp_local_fs_stage_checkout_conflict");
        let p_sync = PathBuf::from(&test_dir.path.join("sync"));
        create_dir_all(&p_sync)?;

        let p_test_file = Path::new(&p_sync).join("test.txt");
        write(&p_test_file, "testing123")?;

        let p_account = Path::new(&p_sync).join(".sib/0");
        let mut local_fs = LocalFS::new(&p_account);
        let key = Arc::new(Crypto::new("hunter2"));
        let head_1 = stage_blocking(&mut local_fs, String::from("7"), key.clone());
        write(&p_test_file, "testing456")?;  // overwrite contents of file
        checkout_blocking(&mut local_fs, &head_1, key.clone());

        // both files should still exist, but one should be renamed.
        let p_test_file_old = Path::new(&p_sync).join("test_old1.txt");
        assert!(p_test_file_old.exists());
        assert!(p_test_file.exists());

        drop(local_fs);
        Ok(())
    }
}
