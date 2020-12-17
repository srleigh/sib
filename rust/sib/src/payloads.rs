enum Command {
    None(),
    Ping(),
    Pong(),
}

pub struct GeneralPayload {
    command: Command,
}

impl GeneralPayload {
    pub fn new() -> GeneralPayload {
        GeneralPayload {
            command: Command::None(),
        }
    }

    //    pub fn to_raw() -> Vec<u8> {
    //
    //    }
}

#[cfg(test)]
mod test {
    use super::*;
    use std::error::Error;
    use std::result::Result;
    use std::{thread, time};

    #[test]
    fn init() -> Result<(), Box<dyn Error>> {
        let _p = GeneralPayload::new();
        Ok(())
    }
}
