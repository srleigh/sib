//use quinn::generic::EndpointBuilder;
use quinn::Endpoint;
use quiche::Config;
use quiche::{connect, accept};

struct Quiche{

}

impl Quiche {
    pub fn new() -> Quiche {
        Quiche {}
    }
}

struct Quinn{

}

impl Quinn {
    pub fn new() -> Quinn{
        Quinn{}
    }

    fn bind() {
        let builder = quinn::Endpoint::builder();
        let (_endpoint, _) = builder.bind(&"[::]:0".parse().unwrap()).unwrap();
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use std::error::Error;
    use std::fs::*;
    use std::net::*;
    use std::result::Result;

    #[test]
    fn init() -> Result<(), Box<dyn Error>> {
        //let mut quinn = Quinn::new();
        let mut quiche = Quiche::new();
        Ok(())
    }
}

