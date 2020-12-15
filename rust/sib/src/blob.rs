use std::path::{Path, PathBuf};
use std::fs::File;
use crate::chunker::Chunker;


pub struct Blob{
    path: PathBuf,
    chunk: Chunker,
    file: Option<File>,
}


impl Blob{
    pub fn new(path : &Path) -> Blob {
        Blob{path: PathBuf::from(path), chunk: Chunker::new(0), file: None}
    }

    pub fn open(&mut self) -> std::io::Result<()> {
        self.file = Some(File::open(&self.path)?);
        Ok(())
    }

    pub fn close(&mut self) {
        self.file = None;
    }
}


#[cfg(test)]
mod test{
    use super::*;

    #[test]
    fn init(){
        let p = Path::new("src/temp/test.txt");
        let mut b = Blob::new(&p);
        assert!(b.open().is_ok());
        b.close();
        assert!(true);
    }
}

