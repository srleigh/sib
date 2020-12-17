pub struct Chunker {
    chunks: Vec<bool>,
}

impl Chunker {
    pub fn new(size: usize) -> Chunker {
        Chunker {
            chunks: vec![false; size],
        }
    }

    pub fn set(&mut self, idx: usize) {
        self.chunks[idx] = true;
    }

    pub fn get(&self, idx: usize) -> bool {
        self.chunks[idx]
    }

    //    pub fn all_true(&self) -> bool{
    //        todo!();
    //    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn get_set() {
        let mut c = Chunker::new(5);
        assert!(!c.get(3));
        c.set(3);
        assert!(c.get(3));
    }
}
