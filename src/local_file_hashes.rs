use crate::util::{MapHashPaths, Hash};
use std::path::{Path, PathBuf};
use log::error;
use std::collections::HashMap;
use std::fs::{File, Metadata};
use std::io::{SeekFrom, Seek};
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

// How to hash quickly
// 1. Read localFileHashes.json
// 2. 


impl LocalFileHashes  {
    pub fn new() -> LocalFileHashes {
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
    /// Done in parallel
    pub fn hash_size_all_files(path: &Path) -> MapHashPaths {
        use rayon::prelude::*;
        let mut paths = LocalFileHashes::all_paths(path);
        let mut old_meta = LocalFileHashes::load(path);

        let mut paths_old_meta: Vec<(PathBuf, Option<FileMetaData>)> = Vec::new();
        for p in paths.clone().drain(..) {
            if let Some((_key, meta)) = old_meta.map.remove_entry(&p) {
                paths_old_meta.push((p, Some(meta)));
            }
            else{
                paths_old_meta.push((p, None));
            }
        }

        //let mut path_hash_size: Vec<(PathBuf, String, u64)> = Vec::new();
        //for p in paths.drain(..) {
        //    let mut f = match File::open(&p) {
        //        Err(e) => {
        //            error!("Failed to read path while hashing.  Skipping.");
        //            error!("Path: {:?}\nError: {:?}", p, e);
        //            continue;
        //        }
        //        Ok(f) => f,
        //    };
        //    let hash = crate::util::hash_file(&f);
        //    let size = f.seek(SeekFrom::End(0)).unwrap();
        //    //let (size, : Option<Metadata> = match std::fs::metadata(&p){
        //    //    Err(_) => None,
        //    //    Ok(m) => Some(m),
        //    //};
        //    //let modified = metadata.modified();
        //    path_hash_size.push((p, hash, size));
        //}


        let path_hash_size: Vec<(PathBuf, String, u64)> = paths
            .par_drain(..)
            .filter_map(|p| match File::open(&p) {
                Ok(f) => {
                    Some((p, f))
                }
                Err(e) => {
                    error!("Failed to read path while hashing.  Skipping.");
                    error!("Path: {:?}\nError: {:?}", p, e);
                    None
                }
            })
            .filter_map(|(p, f)| match std::fs::metadata(&p){
                    Ok(meta) => Some((p,f,meta)),
                    Err(e) => {
                        error!("Failed to extract metadata while hashing.  Skipping.");
                        error!("Path: {:?}\nError: {:?}", p, e);
                        None
                    }
                }
            )
            .filter_map(|(p, f, meta)| match meta.modified(){
                    Ok(modified) => Some((p,f,modified, meta.len())),
                    Err(e) => {
                        error!("Failed to extract modified date while hashing.  Skipping.");
                        error!("Path: {:?}\nError: {:?}", p, e);
                        None
                    }
                }
            )
            .map(|(p, mut f, modified, len)| {
                let hash = crate::util::hash_file(&f);
                //let size = f.seek(SeekFrom::End(0)).unwrap();
                (p, hash, len)
            })
            .collect();

        let mut file_hashes: MapHashPaths = HashMap::new();
        for (path, hash, size) in path_hash_size.iter().cloned() {
            if let Some((_size, paths)) = file_hashes.get_mut(&hash) {
                paths.push(path);
            } else {
                file_hashes.insert(hash, (size, vec![path; 1]));
            }
        }
        file_hashes
    }
}
