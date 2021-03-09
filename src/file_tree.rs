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
        if let Ok(file_tree) = serde_json::from_str(&json_str){
            return file_tree;
        }
        panic!(format!("Could not parse fileTree json file\n {:?}", json_str));
    }
}

/*
 
Found 1 outliers among 10 measurements (10.00%)
  1 (10.00%) high severe

group_download_huge/download_huge                                                                          
                        time:   [1.2264 s 1.2640 s 1.3203 s]
                        thrpt:  [75.739 MiB/s 79.112 MiB/s 81.538 MiB/s]
                 change:
                        time:   [-4.4118% -0.6881% +3.8513%] (p = 0.79 > 0.05)
                        thrpt:  [-3.7085% +0.6928% +4.6154%]
                        No change in performance detected.
Found 1 outliers among 10 measurements (10.00%)
  1 (10.00%) high severe

Benchmarking group_download_two_peers_many_files/download_two_peers_many_files: Warming up for 3.0000 s
Warning: Unable to complete 10 samples in 20.0s. You may wish to increase target time to 33.7s.
group_download_two_peers_many_files/download_two_peers_many_files                                                                          
                        time:   [1.7348 s 1.7556 s 1.7759 s]
                        thrpt:  [28.155 MiB/s 28.481 MiB/s 28.821 MiB/s]
                 change:
                        time:   [-5.5718% -4.1181% -2.7114%] (p = 0.00 < 0.05)
                        thrpt:  [+2.7870% +4.2950% +5.9006%]
                        Performance has improved.

Benchmarking group_upload_two_peers_many_files/upload_two_peers_many_files: Warming up for 3.0000 s
Warning: Unable to complete 10 samples in 20.0s. You may wish to increase target time to 53.7s.
group_upload_two_peers_many_files/upload_two_peers_many_files                                                                          
                        time:   [2.5415 s 2.7148 s 2.9125 s]
                        thrpt:  [17.167 MiB/s 18.417 MiB/s 19.674 MiB/s]
                 change:
                        time:   [-16.832% -9.3477% -1.3587%] (p = 0.05 < 0.05)
                        thrpt:  [+1.3774% +10.312% +20.239%]
                        Performance has improved.
Found 1 outliers among 10 measurements (10.00%)
  1 (10.00%) high mild


   */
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
