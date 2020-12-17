
struct FileTree{}

#[cfg(test)]
mod test {
    use super::*;
    use std::error::Error;
    use std::result::Result;

    #[test]
    fn init() -> Result<(), Box<dyn Error>> {
        Ok(())
    }
}
