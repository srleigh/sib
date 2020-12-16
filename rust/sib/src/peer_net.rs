
pub struct Net{
}

impl Net {
    pub fn new() -> Net {
        Net{}
    }
}


#[cfg(test)]
mod test{
    use super::*;
    use std::result::Result;
    use std::error::Error;

    #[test]
    fn init() -> Result<(), Box<dyn Error>> {
        let _n = Net::new();
        Ok(())
    }
}

