use crate::blob::Blob;
use std::collections::HashMap;
use std::path::PathBuf;

pub struct LocalFS {
    blobs: HashMap<PathBuf, Blob>,
}

impl LocalFS {
    pub fn new() -> LocalFS {
        LocalFS {
            blobs: HashMap::new(),
        }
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
