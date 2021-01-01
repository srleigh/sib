use flate2::read::ZlibDecoder;
use flate2::write::ZlibEncoder;
use flate2::Compression;
use log::{debug, info, trace, warn};
use std::io::prelude::*;

pub struct Compress {}

impl Compress {
    pub fn compress(data_in: &Vec<u8>) -> Vec<u8> {
        let mut e = ZlibEncoder::new(Vec::new(), Compression::best());
        e.write_all(&data_in).expect("Failed to compress bytes");
        let compressed_bytes = e.finish().expect("Failed to finalize compression");
        compressed_bytes
    }

    pub fn decompress(compressed_bytes: &Vec<u8>) -> Vec<u8> {
        let mut data_out: Vec<u8> = Vec::new();
        let mut d = ZlibDecoder::new(&compressed_bytes[..]);
        d.read_to_end(&mut data_out).expect("Failed to decompress bytes");
        data_out
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::util::*;
    use std::error::Error;
    use std::fs::*;
    use std::result::Result;

    #[test]
    fn compress_decompress() -> Result<(), Box<dyn Error>> {
        //setup_logger(log::LevelFilter::Trace);
        let data_in: Vec<u8> = vec![1, 2, 3];
        let data_compressed = Compress::compress(&data_in);
        trace!("{:?}", data_compressed);
        let data_decompressed = Compress::decompress(&data_compressed);
        assert_eq!(data_in, data_decompressed);
        Ok(())
    }
}
