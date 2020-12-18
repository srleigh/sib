use crate::blob::{Blob, Blobs};
use crate::file_tree::FileTree;
use crate::util::sha256_hash;
use std::collections::HashMap;
use std::fs::{read, write};
use std::path::{Path, PathBuf};
use walkdir::WalkDir;

pub struct LocalFS {
    blobs: Blobs,
}

impl LocalFS {
    pub fn new() -> LocalFS {
        LocalFS {
            blobs: Blobs::new(),
        }
    }

    /// Prepare all files in sib folder for uploading to peers
    pub fn stage(&self, peer_num: i16, source_path: &Path, stage_path: &Path) {
        // Hash all files in souce folder
        let all_file_hashes: Vec<(String, PathBuf)> = WalkDir::new(&source_path)
            .into_iter()
            .filter_map(Result::ok)
            .filter(|x| !x.file_type().is_dir())
            .map(|x| {
                let file_contents: Vec<u8> =
                    read(x.path()).expect("Failed to read path while staging blob");
                (sha256_hash(&file_contents), PathBuf::from(x.path()))
            })
            .collect();

        // Fine all files with duplicate hashes
        let mut all_hashes_no_dupe: HashMap<String, Vec<PathBuf>> = HashMap::new();
        for (hash, path) in all_file_hashes{
            match all_hashes_no_dupe.get_mut(&hash){
                Some(paths) => {paths.push(path); ()},
                None => {all_hashes_no_dupe.insert(hash, vec![path;1]); ()},
            }
        }

        // Stage one file of each hash (compress, encrypt, encode)
        let hash_size_shards: Vec<(String, usize, Vec<String>)> = all_hashes_no_dupe.iter()
                             .map(|(hash, paths)| {
                                 let (size, shard_hashes) = self.blobs.stage(&paths[0], stage_path);
                                 (hash.clone(), size, shard_hashes)
                             }).collect();

        let mut file_tree = FileTree::new();
        for (hash, size, shards) in hash_size_shards{
            let paths: Vec<PathBuf> = all_hashes_no_dupe.remove(&hash).unwrap();
            file_tree.blobs.insert(hash,(size, shards, paths));
        }
        file_tree.peer_num=peer_num;
        println!("\nFile Tree: \n{}", file_tree.encode());

        // Write file tree to own blob
        let file_tree_json = file_tree.encode();
        let file_tree_hash = sha256_hash(&file_tree_json.as_bytes());
        let mut file_tree_path = PathBuf::from(stage_path);
        file_tree_path.push(file_tree_hash);
        write(file_tree_path, file_tree_json).expect("Failed to write file tree to blob");
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use std::error::Error;
    use std::result::Result;
    use std::fs::*;

    #[test]
    fn stage() -> Result<(), Box<dyn Error>> {
        let p_source = Path::new("./temp_local_fs_stage/source");
        let p_stage = Path::new("./temp_local_fs_stage/stage");
        create_dir_all(p_source)?;
        create_dir_all(p_stage)?;
        let p_test_file = Path::new("./temp_local_fs_stage/source/test.txt");
        write(p_test_file, "testing123")?;
        let local_fs = LocalFS::new();
        local_fs.stage(7, p_source, p_stage);
        remove_dir_all(p_source.parent().ok_or("")?)?;
        Ok(())
    }
}
