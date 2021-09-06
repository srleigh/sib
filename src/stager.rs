use crate::crypto::Crypto;
use crate::file_tree::{BlobEntry, FileSizePaths, FileSizePathsEncrypted, FileTree};
use crate::payloads::Head;
use crate::shard::Shards;
use crate::util::{hash_size_all_files, relative_paths, MapHashPaths};
use log::debug;
use std::path::{Path, PathBuf};
use std::sync::mpsc::SyncSender;
use std::sync::Arc;

/// Handles staging process in own thread
pub struct Stager {
    shards: Shards,
    account_path: PathBuf,
    peer_num: String,
    key: Arc<Crypto>,
    nonce: u64,
    last_file_tree: Option<FileTree>,
    sender: SyncSender<Head>,
    partial_folder: String,
}

/// Collect data in independent staging packages so they can be staged in parallel
struct StagePackage {
    pub in_paths: Vec<PathBuf>,
    pub size_paths: Vec<FileSizePaths>,
    pub nonce: u128,
}

impl Stager {
    pub fn new(
        shards: Shards,
        account_path: PathBuf,
        peer_num: String,
        key: Arc<Crypto>,
        nonce: u64,
        last_file_tree: Option<FileTree>,
        sender: SyncSender<Head>,
        partial_folder: String,
    ) -> Stager {
        Stager {
            shards,
            account_path,
            peer_num,
            key,
            nonce,
            last_file_tree,
            sender,
            partial_folder,
        }
    }

    fn account(&self) -> String {
        let filename = self.account_path.file_name().unwrap();
        filename.to_str().unwrap().parse().unwrap()
    }

    /// Prepare all files in sync folder for uploading to peers
    ///
    /// Returns resulting head file
    /// Uses 2 nonces, but uses many sub_nonces for shard encryption.
    pub fn stage(&mut self) {
        let sync_path = PathBuf::from(self.account_path.parent().unwrap().parent().unwrap());
        let store_path = Path::new(&self.account_path).join("store");
        std::fs::create_dir_all(&store_path).expect("Failed to create store folder");
        let mut sub_nonce = (self.nonce as u128) * (u32::MAX as u128);

        let mut file_tree = FileTree::new();
        file_tree.peer_num = self.peer_num.clone();
        let mut file_hashes = hash_size_all_files(&sync_path);
        let mut reused_blobs = self.remove_unchanged(&mut file_hashes, &mut sub_nonce);
        file_tree.blobs.append(&mut reused_blobs);
        let mut stage_packages = self.build_stage_packages(file_hashes, &mut sub_nonce);
        let total_blobs = stage_packages.len() + file_tree.blobs.len();
        if file_tree.blobs.len() != 0 {
            self.send_update(&file_tree, total_blobs);
        }

        while stage_packages.len() != 0 {
            let mut stage_package_set: Vec<StagePackage> = Vec::new();
            let mut stage_set_size = 0;
            loop {
                if let Some(sp) = stage_packages.pop() {
                    for file_size_paths in sp.size_paths.iter() {
                        stage_set_size += file_size_paths.size;
                    }
                    stage_package_set.push(sp);
                } else {
                    break;
                }
                if stage_set_size > crate::tune::MIN_PARTIAL_HEAD_SIZE {
                    break;
                }
            }

            let mut new_blobs = Stager::stage_packages(stage_package_set, &self.shards, &self.key);
            file_tree.blobs.append(&mut new_blobs);
            self.send_update(&file_tree, total_blobs);
        }
    }

    /// Write intermediate file tree, make head and forward for sending to peers
    fn send_update(&mut self, file_tree: &FileTree, total_blobs: usize) {
        // Write file tree to own shard
        let file_tree_json = file_tree.encode();
        debug!("\nStaged file tree: \n{}", file_tree_json);
        let file_tree_hash = crate::util::hash_slice(&file_tree_json.as_bytes());
        let partial_centi_percent = (10_000 * file_tree.blobs.len() / total_blobs) as u16;
        let head = Head {
            account: self.account(),
            file_tree_hash: file_tree_hash.clone(),
            file_tree_size: file_tree_json.len() as u64,
            uploading_peer: self.peer_num.clone(),
            partial_centi_percent,
            signature: Vec::new(),
            nonce: self.nonce + 1,
        };
        self.shards.write_all(file_tree_hash, &file_tree_json.into(), 0);
        self.sender.send(head).unwrap(); // SyncSender waits here until receiver empties buffer
    }

    /// Remove paths that we don't need to stage because they were already staged in last version
    ///
    /// Return blobs we can reuse.
    /// Any paths with reused shards will be removed from file_hashes.
    fn remove_unchanged(&mut self, file_hashes: &mut MapHashPaths, nonce: &mut u128) -> Vec<BlobEntry> {
        // TODO: implement this here with partial_folder:
        //
        // In function remove\_unchanged():
        // - iterate all blobs from last FileTree
        //   - remove all paths inside partial\_folder
        //   - add back any matching from file\_hashes and remove those from file\_hashes
        //   - if there are no paths in blob then discard it (all paths were from inside partial\_folder and none were reused)

        let last_file_tree = match self.last_file_tree.take() {
            Some(ft) => ft,
            None => {
                return Vec::new();
            }
        };

        // Iterate all blobs in old file tree and find any we can reuse
        let sync_path = self.account_path.parent().unwrap().parent().unwrap();
        let mut reused_blobs: Vec<BlobEntry> = Vec::new();
        for blob_entry in last_file_tree.blobs{
            let mut size_paths = blob_entry.size_paths.decrypt(&self.key);

            // Keep only paths from old file tree that are outside of partial_folder
            //size_paths.iter_mut().map(|sp|{sp.filter_partial(&self.partial_folder, retain)});
            //let mut size_paths_new: Vec<FileSizePaths> = Vec::new();
            let mut has_at_least_one_path = false;
            for sp in size_paths.iter_mut() {
                let retain = false;
                sp.filter_partial(&self.partial_folder, retain);
                if let Some((_size, paths)) = file_hashes.remove(&sp.hash) {
                    sp.paths.append(&mut relative_paths(&paths, sync_path));
                } 
                if sp.paths.len() > 0 {
                    has_at_least_one_path = true;
                }
            }
            if !has_at_least_one_path {
                continue;
            }



            //// Check that all hashes in size_paths exist in file_hashes.
            //// If any are missing that means a file with that hash no longer exists and we need to
            //// redo that whole blob.
            //let mut is_match = true;
            //for sp in size_paths.iter() {
            //    if !file_hashes.contains_key(&sp.hash) {
            //        is_match = false;
            //        break;
            //    }
            //}
            //if !is_match {
            //    continue; // a hash is missing
            //}


            //let mut size_paths_new: Vec<FileSizePaths> = Vec::new();
            //for sp in size_paths {
            //    if let Some((_size, paths)) = file_hashes.remove(&sp.hash) {
            //        size_paths_new.push(FileSizePaths {
            //            size: sp.size,
            //            hash: sp.hash,
            //            paths: relative_paths(&paths, sync_path),
            //        });
            //    } else {
            //        panic!("Staging logical error during staging.  Could not find hash");
            //    }
            //}
            //let encrypted_size_paths = FileSizePathsEncrypted::encrypt(&self.key, size_paths_new, *nonce);

            let encrypted_size_paths = FileSizePathsEncrypted::encrypt(&self.key, size_paths, *nonce);
            *nonce += 1;
            let entry = BlobEntry {
                shards: blob_entry.shards,        // use old shards
                size_paths: encrypted_size_paths, // may have different paths
            };
            reused_blobs.push(entry);
        }
        reused_blobs
    }

    fn build_stage_packages(&self, mut file_hashes: MapHashPaths, sub_nonce: &mut u128) -> Vec<StagePackage> {
        let sync_path = PathBuf::from(self.account_path.parent().unwrap().parent().unwrap());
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
                    paths: relative_paths(&paths, &sync_path),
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
    fn stage_packages(mut stage_packages: Vec<StagePackage>, shards: &Shards, key: &Crypto) -> Vec<BlobEntry> {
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
}
