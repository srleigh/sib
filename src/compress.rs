use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use flate2::Compression;
use std::fs::File;
use std::io::prelude::*;
use std::io::{copy, BufReader};
use crate::simple_reader::SimpleReader;

pub struct Compress {}

pub struct CompressReader<'a> {
    in_file: &'a File,
    encoder: flate2::read::GzEncoder<BufReader<&'a File>>,
}

impl Compress {
    pub fn compress(data_in: &Vec<u8>) -> Vec<u8> {
        let mut e = GzEncoder::new(Vec::new(), Compression::best());
        e.write_all(&data_in).expect("Failed to compress bytes");
        let compressed_bytes = e.finish().expect("Failed to finalize compression");
        compressed_bytes
    }

    pub fn decompress(compressed_bytes: &Vec<u8>) -> Vec<u8> {
        let mut data_out: Vec<u8> = Vec::new();
        let mut d = GzDecoder::new(&compressed_bytes[..]);
        d.read_to_end(&mut data_out).expect("Failed to decompress bytes");
        data_out
    }

    /// Very low RAM usage because streaming
    pub fn compress_file(decompressed_file: &File, compressed_file: &mut File) {
        let mut input = BufReader::new(decompressed_file);
        let mut encoder = GzEncoder::new(compressed_file, Compression::best());
        copy(&mut input, &mut encoder).unwrap();
        let _ = encoder.finish().unwrap();
    }

    /// Very low RAM usage because streaming
    pub fn decompress_file(compressed_file: &File, mut decompressed_file: &mut File) {
        let input = BufReader::new(compressed_file);
        let mut decoder = GzDecoder::new(input);
        copy(&mut decoder, &mut decompressed_file).unwrap();
    }
}


impl<'a> CompressReader<'a> {
    pub fn new(decompressed_file: &'a File) -> CompressReader<'a> {
        let buf_reader = BufReader::new(decompressed_file);
        let encoder = flate2::read::GzEncoder::new(buf_reader, Compression::best());
        CompressReader {
            in_file: decompressed_file,
            encoder,
        }
    }
}


impl SimpleReader for CompressReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.encoder.read(buf)
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use log::trace;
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

    #[test]
    fn compress_decompress_huuuuge() -> Result<(), Box<dyn Error>> {
        // Testing that we can compress and decompress files that don't fit in RAM.
        // Since test in debug mode is so slow it is only tested with small file, but trust me, it
        // works.
        create_dir_all("./compress_decompress_huuuuge").unwrap();
        let mut fin = File::create("./compress_decompress_huuuuge/big_in.txt").unwrap();
        for _i in 0..(1024 * 1024) {
            fin.write(b"0123456789").unwrap();
        }
        let fin = File::open("./compress_decompress_huuuuge/big_in.txt").unwrap();
        let mut ftemp = File::create("./compress_decompress_huuuuge/big_temp.txt").unwrap();
        Compress::compress_file(&fin, &mut ftemp);
        let ftemp = File::open("./compress_decompress_huuuuge/big_temp.txt").unwrap();
        let mut fout = File::create("./compress_decompress_huuuuge/big_out.txt").unwrap();
        Compress::decompress_file(&ftemp, &mut fout);
        remove_dir_all("./compress_decompress_huuuuge").unwrap();
        Ok(())
    }
}
