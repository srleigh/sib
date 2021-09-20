use crate::util::MapHashPaths;
use crate::hash_util::Hash;
use std::path::{Path, PathBuf};
use log::error;
use std::collections::HashMap;
use std::fs::File;
use serde::{Deserialize, Serialize};
use std::time::SystemTime;

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct FileMetaData {
    modified: SystemTime,
    len: u64,
    hash: Hash,
}

/// A hashmap where keys: file hash, paths: all files with that hash, u64: file size
pub type MapFileHash = HashMap<PathBuf, FileMetaData>;

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct LocalFileHashes {
    map: MapFileHash,
}


impl LocalFileHashes  {
    fn new() -> LocalFileHashes {
        LocalFileHashes {map: MapFileHash::new()}
    }

    fn load(sync_path: &Path) -> LocalFileHashes {
        let local_file_hashes_path = PathBuf::from(sync_path).join(".sib/localFileHashes.json");
        if !local_file_hashes_path.exists(){
            return LocalFileHashes::new();
        }
        if let Ok(lfh) = crate::util::read_from_json(&local_file_hashes_path) {
            return lfh;
        }
        LocalFileHashes::new()
    }

    fn save(&self, sync_path: &Path) {
        let local_file_hashes_path = PathBuf::from(sync_path).join(".sib/localFileHashes.json");
        let _ = crate::util::write_to_json(&self, &local_file_hashes_path);
    }

    /// Collect all paths in sync folder
    ///
    /// Excludes paths in .sib folder
    fn all_paths(sync_path: &Path) ->Vec<PathBuf>{
        let sib_path = Path::new(sync_path).join(".sib");
        let paths: Vec<PathBuf> = walkdir::WalkDir::new(sync_path)
            .into_iter()
            .filter_map(Result::ok)
            .filter(|entry| !entry.path().is_dir())
            .filter(|entry| !entry.path().starts_with(&sib_path))
            .map(|entry| PathBuf::from(entry.path()))
            .collect();
        paths
    }

    /// Compute hashes and sizes of all files in sync folder
    ///
    /// Done in parallel.
    /// Caches hashes in .sib/localFileHashes.json.
    pub fn hash_size_all_files(sync_path: &Path) -> MapHashPaths {
        use rayon::prelude::*;
        log::info!("Hashing all local files...");
        let mut old_meta = LocalFileHashes::load(sync_path);

        let mut paths_old_meta: Vec<(PathBuf, Option<FileMetaData>)> = Vec::new();
        for p in LocalFileHashes::all_paths(sync_path) {
            if let Some((_key, meta)) = old_meta.map.remove_entry(&p) {
                paths_old_meta.push((p, Some(meta)));
            }
            else{
                paths_old_meta.push((p, None));
            }
        }

        // huge parfor loop so we can compute hashes in parallel
        let mut path_hash_size: Vec<(PathBuf, FileMetaData)> = paths_old_meta
            .par_drain(..)
            .filter_map(|(p, old_meta)| match File::open(&p) {
                Ok(f) => {
                    Some((p, old_meta, f))
                }
                Err(e) => {
                    error!("Failed to read file while hashing.  Skipping.");
                    error!("Path: {:?}\nError: {:?}", p, e);
                    None
                }
            })
            .filter_map(|(p, old_meta, f)| match std::fs::metadata(&p){
                    Ok(meta) => Some((p, old_meta, f, meta)),
                    Err(e) => {
                        error!("Failed to extract metadata while hashing.  Skipping.");
                        error!("Path: {:?}\nError: {:?}", p, e);
                        None
                    }
                }
            )
            .filter_map(|(p, old_meta, f,  meta)| match meta.modified(){
                    Ok(modified) => Some((p, old_meta, f, meta.len(), modified)),
                    Err(e) => {
                        error!("Failed to extract modified date while hashing.  Skipping.");
                        error!("Path: {:?}\nError: {:?}", p, e);
                        None
                    }
                }
            )
            .map(|(p, old_meta, f, len, modified)| {
                let mut hash = String::from("");
                // reuse hash if metadata is still matching
                if let Some(old_meta) = old_meta {
                    if old_meta.modified == modified && old_meta.len == len {
                        hash = old_meta.hash;
                    }
                }
                if hash == "" {
                    hash = crate::hash_util::hash_file(&f);
                }
                let file_meta_dat = FileMetaData{modified, len, hash};

                (p, file_meta_dat)
            })
            .collect();

        // save hashes and meta data for possible use again
        let mut new_meta = LocalFileHashes::new();
        for (path, file_meta_dat) in path_hash_size.iter().cloned() {
            new_meta.map.insert(path, file_meta_dat);
        }
        new_meta.save(sync_path);

        let mut file_hashes: MapHashPaths = HashMap::new();
        for (path, file_meta_dat) in path_hash_size.drain(..) {
            if let Some((_size, paths)) = file_hashes.get_mut(&file_meta_dat.hash) {
                paths.push(path);
            } else {
                file_hashes.insert(file_meta_dat.hash, (file_meta_dat.len, vec![path; 1]));
            }
        }
        log::info!("Hashing all local files done");
        file_hashes
    }
}
