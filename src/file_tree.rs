use crate::util::ShardHash;
use log::{info, trace, warn};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::PathBuf;

/// Store a list of all files and corresponding blobs
///
/// If all blobs are available this can be used to reconstruct a sync folder.
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct FileTree {
    pub peer_num: String,                  // peer that uploaded this fileTree
    pub blobs: HashMap<String, BlobEntry>, // key: hash of decompressed file
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct BlobEntry {
    pub size: u64,              // Size of decomressed file
    pub shards: Vec<ShardHash>, // All shards that makup this file
    pub paths: Vec<PathBuf>,    // All paths in sync folder with this same file's contents
}

impl FileTree {
    pub fn new() -> FileTree {
        FileTree {
            peer_num: String::from("-1"),
            blobs: HashMap::new(),
        }
    }

    pub fn encode(&self) -> String {
        let json_str = serde_json::to_string_pretty(&self).expect("Could not encode fileTree to json format");
        json_str
    }

    pub fn decode(json_str: &str) -> FileTree {
        let file_tree: FileTree =
            serde_json::from_str(&json_str).expect(&format!("Could not parse fileTree json file\n {:?}", json_str));
        file_tree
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

    pub fn current(&mut self) -> Option<(usize, ShardHash)> {
        if let Some((
            _blob_hash,
            BlobEntry {
                size: _,
                shards,
                paths: _,
            },
        )) = self.file_tree.blobs.iter().nth(self.blob_idx)
        {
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
            if let Some((
                _blob_hash,
                BlobEntry {
                    size: _,
                    shards,
                    paths: _,
                },
            )) = self.file_tree.blobs.iter().nth(self.blob_idx)
            {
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
        ft_in.blobs.insert(
            String::from("123"),
            BlobEntry {
                size: 99,
                shards: vec![String::from("456")],
                paths: vec![path],
            },
        );
        let json_str = ft_in.encode();
        println!("{}", json_str);
        let ft_out = FileTree::decode(&json_str);
        assert_eq!(ft_in, ft_out);
        Ok(())
    }
}
