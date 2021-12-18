use crate::crypto::Crypto;
use crate::hash_util::Hash;
use crate::util::{PeerId, ShardHash};
use log::trace;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

/// Store a list of all files and corresponding blobs
///
/// If all blobs are available this can be used to reconstruct a sync folder.
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct FileTree {
    pub peer_num: PeerId, // peer that uploaded this fileTree
    pub blobs: Vec<BlobEntry>,
    pub partial_folder: String, // If this FileTree is only partial checkout/stage.  This is folder root of partial, otherwise empty.
}

/// One BlobEntry can reproduce one or more files
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct BlobEntry {
    pub shards: Vec<ShardHash>,             // All shards that make up this file(s)
    pub size_paths: FileSizePathsEncrypted, // All paths that this blob consists of and size of each file
}

/// All paths in sync folder that a set of shards can reproduce
///
/// The unencrypted data has format: Vec<(u64, Vec<PathBuf>)>
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct FileSizePaths {
    pub size: u64,           // Size of file
    pub hash: Hash,          // Decrypted hash of file
    pub paths: Vec<PathBuf>, // Relative path of each output file
}

/// This is an encrypted data version of FileSizePaths to hide file names and sizes from peers.
/// Can be decrypted with the account key.
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct FileSizePathsEncrypted {
    dat: Vec<u8>,
}

impl FileSizePaths {
    pub fn empty() -> FileSizePaths {
        FileSizePaths {
            size: 0_u64,
            hash: String::new(),
            paths: Vec::new(),
        }
    }

    /// Filter all paths that start with partial_folder
    ///
    /// retain decides whether we should retain or remove matching folders.
    /// If partial_folder == "" and retain == true it will keep all paths (nop).
    pub fn filter_partial(&mut self, partial_folder: &str, retain: bool) {
        self.paths.retain(|p| retain == p.starts_with(partial_folder));
    }
}

impl FileSizePathsEncrypted {
    pub fn new() -> FileSizePathsEncrypted {
        FileSizePathsEncrypted { dat: Vec::new() }
    }

    pub fn encrypt(key: &Crypto, size_paths: Vec<FileSizePaths>, nonce: u128) -> FileSizePathsEncrypted {
        let mut dat: Vec<u8> = bincode::serialize(&size_paths).unwrap();
        let (tag, nonce_array) = key.encrypt(&mut dat, nonce);
        dat.extend(&tag);
        dat.extend(&nonce_array);
        FileSizePathsEncrypted { dat }
    }

    pub fn decrypt(&self, key: &Crypto) -> Vec<FileSizePaths> {
        let mut data = self.dat.clone();
        let data = key.decrypt(&mut data);
        let size_paths: Vec<FileSizePaths> = bincode::deserialize(data).unwrap();
        size_paths
    }

    /// Filter FileTree for any matching folders
    ///
    /// Returns true if resulting FileTree is non-empty
    pub fn filter_partial(&mut self, key: &Crypto, partial_folder: &str) -> bool {
        let mut file_size_paths = self.decrypt(key);
        let mut is_at_least_one_path_remaining = false;
        for fsp in file_size_paths.iter_mut() {
            let retain = true;
            fsp.filter_partial(partial_folder, retain);
            if fsp.paths.len() > 0 {
                is_at_least_one_path_remaining = true;
            }
        }
        *self = FileSizePathsEncrypted::encrypt(key, file_size_paths, 1); // TODO nonce fail
        return is_at_least_one_path_remaining;
    }
}

impl FileTree {
    pub fn new() -> FileTree {
        FileTree {
            peer_num: String::from("-1"),
            blobs: Vec::new(),
            partial_folder: String::new(),
        }
    }
    
    /// Given one shard return all shards belonging to same blob
    ///
    /// Return None if shard was not found in this FileTree
    pub fn get_sibiling_shards(&self, hash: &ShardHash) -> Option<Vec<ShardHash>> {
        for blob in &self.blobs {
            for shard in &blob.shards {
                if shard == hash {
                    return Some(blob.shards.clone());
                }
            }
        }
        None
    }

    /// Remove any folders from file tree that are not inside partial_folder
    ///
    /// If partial_folder is empty this does nothing.
    pub fn filter_partial(&mut self, key: &Crypto, partial_folder: &str) {
        if partial_folder == "" {
            return;
        }
        let mut blobs = self.blobs.clone();
        self.blobs.clear();
        for mut b in blobs.drain(..) {
            let keep = b.size_paths.filter_partial(key, partial_folder);
            if keep {
                self.blobs.push(b);
            }
        }
        self.partial_folder = partial_folder.to_string();
    }

    pub fn total_size(&self, key: &Crypto) -> u64 {
        let mut total_size = 0;
        for b in self.blobs.iter() {
            for decrypted in b.size_paths.decrypt(key) {
                total_size += decrypted.size * decrypted.paths.len() as u64;
            }
        }
        total_size
    }

    /// Encode to json
    pub fn encode(&self) -> String {
        let json_str = serde_json::to_string_pretty(&self).expect("Could not encode fileTree to json format");
        json_str
    }

    /// Decode from json
    pub fn decode(json_str: &str) -> FileTree {
        if let Ok(file_tree) = serde_json::from_str(&json_str) {
            return file_tree;
        }
        panic!("Could not parse fileTree json file\n {:?}", json_str);
    }
}

/// Iterate all shards of a FileTree
#[derive(Clone, Debug)]
pub struct FileTreeShardIter {
    pub file_tree: FileTree,
    blob_idx: usize,
    shard_idx: usize,
    is_first: bool,
}

impl FileTreeShardIter {
    pub fn new(file_tree: FileTree) -> FileTreeShardIter {
        FileTreeShardIter {
            file_tree,
            blob_idx: 0,
            shard_idx: 0,
            is_first: true,
        }
    }

    /// Return shard num, shard hash
    pub fn current(&mut self) -> Option<(usize, ShardHash)> {
        if let Some(blob_entry) = self.file_tree.blobs.iter().nth(self.blob_idx) {
            let ref shards = blob_entry.shards;
            if let Some(shard_hash) = shards.iter().nth(self.shard_idx) {
                return Some((self.shard_idx, shard_hash.clone()));
            }
            trace!("FileTreeShartIter end1");
            trace!("FileTreeShartIter shard_idx {}", self.shard_idx);
            trace!("{}", self.file_tree.encode());
        }
        trace!("FileTreeShartIter end");
        None
    }

    pub fn reset(&mut self) {
        self.blob_idx = 0;
        self.shard_idx = 0;
    }
}

impl Iterator for FileTreeShardIter {
    type Item = (usize, ShardHash);

    /// Iterate all shards in file tree
    ///
    /// Return shard num and shard hash
    fn next(&mut self) -> Option<(usize, ShardHash)> {
        if !self.is_first {
            self.shard_idx += 1;
        } else {
            self.is_first = false;
        }

        loop {
            if let Some(blob_entry) = self.file_tree.blobs.iter().nth(self.blob_idx) {
                let ref shards = blob_entry.shards;
                if let Some(shard_hash) = shards.iter().nth(self.shard_idx) {
                    return Some((self.shard_idx, shard_hash.clone()));
                } else {
                    self.blob_idx += 1;
                    self.shard_idx = 0;
                }
            } else {
                return None;
            }
        }
    }
}

/// Iterate all chunks of a FileTree
#[derive(Clone)]
pub struct FileTreeChunkIter {
    pub shard_iter: FileTreeShardIter,
    chunk_idx: usize,
    is_first: bool,
}

impl FileTreeChunkIter {
    pub fn new(file_tree: FileTree) -> FileTreeChunkIter {
        let shard_iter = FileTreeShardIter {
            file_tree,
            blob_idx: 0,
            shard_idx: 0,
            is_first: true,
        };
        FileTreeChunkIter {
            shard_iter,
            chunk_idx: 0,
            is_first: true,
        }
    }

    /// Return shard num, shard hash, chunk num
    pub fn current(&mut self) -> Option<(usize, ShardHash, usize)> {
        if let Some((shard_idx, shard_hash)) = self.shard_iter.current() {
            return Some((shard_idx, shard_hash, self.chunk_idx));
        }
        None
    }

    pub fn reset(&mut self) {
        self.shard_iter.reset();
        self.chunk_idx = 0;
    }

    /// Progress iterator to next shard
    pub fn next_shard(&mut self) {
        self.shard_iter.next();
        self.chunk_idx = 0;
        self.is_first = true;
    }

    /// Iterate all shards in file tree
    ///
    /// Will not iterate to the next shard because this iterator does not know how many chunks are
    /// in each shard.  When all we get to the last chunk in the shard call iter.next_shard().
    /// Return shard num, shard hash, chunk num
    pub fn next(&mut self) -> Option<(usize, ShardHash, usize)> {
        if let Some((shard_idx, shard_hash)) = self.shard_iter.current() {
            if !self.is_first {
                self.chunk_idx += 1;
            } else {
                self.is_first = false;
            }
            return Some((shard_idx, shard_hash, self.chunk_idx));
        }
        None
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use std::error::Error;
    use std::result::Result;

    #[test]
    fn encode_decode() -> Result<(), Box<dyn Error>> {
        let mut ft_in = FileTree::new();
        ft_in.peer_num = String::from("2");
        let mut path = PathBuf::new();
        path.push("testing");
        let key = Crypto::new("hunter2");
        let mut s: Vec<FileSizePaths> = Vec::new();
        s.push(FileSizePaths {
            size: 99,
            hash: String::new(),
            paths: vec![path],
        });
        let size_paths = FileSizePathsEncrypted::encrypt(&key, s, 0);
        ft_in.blobs.push(BlobEntry {
            shards: vec![String::from("456")],
            size_paths,
        });
        let json_str = ft_in.encode();
        println!("{}", json_str);
        let ft_out = FileTree::decode(&json_str);
        assert_eq!(ft_in, ft_out);
        Ok(())
    }

    #[test]
    fn filter_partial_file_size_paths() -> Result<(), Box<dyn Error>> {
        let retain = true;
        let mut file_size_paths = FileSizePaths::empty();
        file_size_paths.paths.push(PathBuf::from("abc"));
        file_size_paths.paths.push(PathBuf::from("def"));
        file_size_paths.paths.push(PathBuf::from("abc/lmnop"));
        assert_eq!(file_size_paths.paths.len(), 3);
        file_size_paths.filter_partial("", retain); // null filter should retain all
        assert_eq!(file_size_paths.paths.len(), 3);
        file_size_paths.filter_partial("abc", retain);
        assert_eq!(file_size_paths.paths.len(), 2);
        file_size_paths.filter_partial("def", retain);
        assert_eq!(file_size_paths.paths.len(), 0);

        let retain = false;
        let mut file_size_paths = FileSizePaths::empty();
        file_size_paths.paths.push(PathBuf::from("abc"));
        file_size_paths.paths.push(PathBuf::from("def"));
        file_size_paths.paths.push(PathBuf::from("abc/lmnop"));
        assert_eq!(file_size_paths.paths.len(), 3);
        file_size_paths.filter_partial("abc", retain);
        assert_eq!(file_size_paths.paths.len(), 1);
        file_size_paths.filter_partial("", retain); // null filter should remove all
        assert_eq!(file_size_paths.paths.len(), 0);
        Ok(())
    }
}
