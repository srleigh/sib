use crate::crypto::Crypto;
use crate::util::{Hash, ShardHash, PeerKey};
use log::trace;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::PathBuf;

/// Store a list of all files and corresponding blobs
///
/// If all blobs are available this can be used to reconstruct a sync folder.
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct FileTree {
    pub peer_num: PeerKey,                 // peer that uploaded this fileTree
    pub blobs: HashMap<Hash, BlobEntry>, // key: hash of decompressed file(s)
    //pub predecessor: Hash,                 // Hash of previous fileTree
}

/// One BlobEntry can reproduce one or more files
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct BlobEntry {
    pub shards: Vec<ShardHash>,     // All shards that make up this file(s)
    pub size_paths: FileSizePaths,  // All paths that this blob consists of and size of each file
}

/// All paths in sync folder that a set of shards can reproduce
///
/// This is an encrypted data structure to hide file names and sizes from peers.
/// Can be decrypted with the account key.
/// The unencrypted data has format: Vec<(u64, Vec<PathBuf>)>
/// u64     : size of each output file
/// PathBuf : relative path of each output file
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct FileSizePaths {
    dat: Vec<u8>,
}

impl FileSizePaths {
    pub fn new() -> FileSizePaths {
        FileSizePaths { dat: Vec::new() }
    }

    pub fn encrypt(&mut self, key: &Crypto, size_paths: Vec<(u64, Vec<PathBuf>)>, nonce: u128) {
        self.dat = bincode::serialize(&size_paths).unwrap();
        let (tag, nonce_array) = key.encrypt(&mut self.dat, nonce);
        self.dat.extend(&tag);
        self.dat.extend(&nonce_array);
    }

    pub fn decrypt(&self, key: &Crypto) -> Vec<(u64, Vec<PathBuf>)> {
        let mut data = self.dat.clone();
        let data = key.decrypt(&mut data);
        bincode::deserialize(data).unwrap()
    }
}

impl FileTree {
    pub fn new() -> FileTree {
        FileTree {
            peer_num: String::from("-1"),
            blobs: HashMap::new(),
            //predecessor: String::from("-1"),
        }
    }

    pub fn encode(&self) -> String {
        let json_str = serde_json::to_string_pretty(&self).expect("Could not encode fileTree to json format");
        json_str
    }

    pub fn decode(json_str: &str) -> FileTree {
        if let Ok(file_tree) = serde_json::from_str(&json_str) {
            return file_tree;
        }
        panic!("Could not parse fileTree json file\n {:?}", json_str);
    }
}

#[derive(Clone)]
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
        if let Some((_key, blob_entry)) = self.file_tree.blobs.iter().nth(self.blob_idx) {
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
            if let Some((_key, blob_entry)) = self.file_tree.blobs.iter().nth(self.blob_idx) {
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
        let mut size_paths = FileSizePaths::new();
        let mut s: Vec<(u64, Vec<PathBuf>)> = Vec::new();
        s.push((99, vec![path]));
        size_paths.encrypt(&key, s, 0);
        ft_in.blobs.insert(
            String::from("123"),
            BlobEntry {
                shards: vec![String::from("456")],
                size_paths,
            },
        );
        let json_str = ft_in.encode();
        println!("{}", json_str);
        let ft_out = FileTree::decode(&json_str);
        assert_eq!(ft_in, ft_out);
        Ok(())
    }
}
