use std::path::{Path, PathBuf};
use crate::chunker::Chunker;


pub struct Blob{
    path : PathBuf,
    chunk : Chunker,
}


impl Blob{
    pub fn new(path : &Path) -> Blob {
        Blob{path: PathBuf::from(path), chunk: Chunker::new(0)}
    }

    pub fn open(&self){
        todo!();
    }
}


#[cfg(test)]
mod test{
    use super::*;

    #[test]
    fn init(){
        let p = Path::new("src/temp");
        let b = Blob::new(&p);
        assert!(true);
    }
}

