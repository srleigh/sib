use crate::chunker::Chunker;
use std::fs::{create_dir_all, remove_dir_all, File};
use std::path::{Path, PathBuf};

pub struct Blob {
    path: PathBuf,
    chunk: Chunker,
    file: Option<File>,
}

impl Blob {
    pub fn new(path: &Path) -> Blob {
        Blob {
            path: PathBuf::from(path),
            chunk: Chunker::new(0),
            file: None,
        }
    }

    pub fn open(&mut self) {
        match File::open(&self.path) {
            Ok(f) => self.file = Some(f),
            Err(_) => panic!("Could not open blob file: {}", self.path.to_str().unwrap()),
        };
    }

    pub fn close(&mut self) {
        self.file = None;
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use std::error::Error;
    use std::result::Result;

    #[test]
    fn init() -> Result<(), Box<dyn Error>> {
        let p = Path::new("./temp_Blob/test.txt");
        create_dir_all(p.parent().ok_or("")?)?;
        File::create(p).expect("");
        let mut b = Blob::new(&p);
        b.open();
        b.close();
        remove_dir_all(p.parent().ok_or("")?)?;
        Ok(())
    }
}
