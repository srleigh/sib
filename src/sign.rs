

pub struct Sign {

}


impl Sign {
    pub fn new() -> Sign {
        Sign{}
    }
}



#[cfg(test)]
mod test {
    use super::*;
    use std::error::Error;
    use std::fs::*;
    use std::path::*;
    use std::result::Result;
    use std::io::*;

    #[test]
    fn sign_verify() -> Result<(), Box<dyn Error>> {
        Ok(())
    }
}
