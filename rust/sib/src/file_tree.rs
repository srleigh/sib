use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::PathBuf;

#[derive(Serialize, Deserialize, Debug, PartialEq)]
pub struct FileTree {
    // peer that uploaded this fileTree
    pub peer_num: i16,
    // key: hash of decompressed file
    // val: (length of decompresed blob, hashes of shards, all decompresed paths)
    pub blobs: HashMap<String, (usize, Vec<String>, Vec<PathBuf>)>,
}

impl FileTree {
    pub fn new() -> FileTree {
        FileTree {
            peer_num: -1,
            blobs: HashMap::new(),
        }
    }

    pub fn encode(&self) -> String {
        let json_str =
            serde_json::to_string_pretty(&self).expect("Could not encode fileTree to json format");
        json_str
    }

    pub fn decode(json_str: &str) -> FileTree {
        let file_tree: FileTree =
            serde_json::from_str(&json_str).expect("Could not parse fileTree json file");
        file_tree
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
        ft_in.peer_num = 2;
        let mut path = PathBuf::new();
        path.push("testing");
        ft_in.blobs.insert(
            String::from("123"),
            (99, vec![String::from("456")], vec![path]),
        );
        let json_str = ft_in.encode();
        println!("{}", json_str);
        let ft_out = FileTree::decode(&json_str);
        assert_eq!(ft_in, ft_out);
        Ok(())
    }
}
