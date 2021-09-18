
/// A read trait similar to std::io::Read, except much simpler
pub trait SimpleReader {
    fn read(&mut self, but: &mut [u8]) -> std::io::Result<usize>;
}


