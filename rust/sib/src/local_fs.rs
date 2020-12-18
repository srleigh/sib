use crate::file_tree::FileTree;
use crate::blob::{Blob, Blobs};
use std::collections::HashMap;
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
    pub fn stage(&self, path: &Path) {
        // 1. Calculate hash of all files
        // 2. Remove duplicates
        // 3. Stage all unique
//        WalkDir::new(&path)
//            .into_iter()
//            .filter_map(Result::ok)
//            .filter(|x| !x.file_type().is_dir())
//            .map()



        let mut file_tree = FileTree::new();
        for entry in WalkDir::new(&path)
            .into_iter()
            .filter_map(Result::ok)
            .filter(|x| !x.file_type().is_dir())
        {
           self.blobs.stage(entry.path()); 
        }
        todo!();
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use std::error::Error;
    use std::result::Result;

    #[test]
    fn init() -> Result<(), Box<dyn Error>> {
        let _l = LocalFS::new();
        Ok(())
    }
}
