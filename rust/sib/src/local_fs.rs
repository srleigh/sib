use crate::blob::Blob;
use std::collections::HashMap;
use std::path::PathBuf;

pub struct LocalFS{
    blobs: HashMap<PathBuf, Blob>,
}

impl LocalFS{
    pub fn new() -> LocalFS{
        LocalFS{blobs: HashMap::new()}
    }
}


#[cfg(test)]
mod test{
    use super::*;
    use std::result::Result;
    use std::error::Error;

    #[test]
    fn init() -> Result<(), Box<dyn Error>> {
        let _l = LocalFS::new();
        Ok(())
    }
}

