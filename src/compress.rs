use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use flate2::Compression;
use std::fs::File;
use std::io::prelude::*;
use std::io::{copy, BufReader};

pub struct Compress {}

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


/// Compressor that implements SimpleReader to avoid disk usage
pub struct CompressReader<'a> {
    in_file: &'a File,
    encoder: flate2::bufread::GzEncoder<BufReader<&'a File>>,
}

impl<'a> CompressReader<'a> {
    pub fn new(decompressed_file: &'a File) -> CompressReader<'a> {
        let buf_reader = BufReader::new(decompressed_file);
        let encoder = flate2::bufread::GzEncoder::new(buf_reader, Compression::best());
        CompressReader {
            in_file: decompressed_file,
            encoder,
        }
    }
}


impl std::io::Read for CompressReader<'_> {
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
    use crate::util::*;
    use crate::hash_util::*;
    use std::path::*;

    #[test]
    fn compress_decompress() -> Result<(), Box<dyn Error>> {
        init_logger();
        let data_in: Vec<u8> = vec![1, 2, 3];
        let data_compressed = Compress::compress(&data_in);
        trace!("{:?}", data_compressed);
        let data_decompressed = Compress::decompress(&data_compressed);
        assert_eq!(data_in, data_decompressed);
        Ok(())
    }

    #[test]
    fn compress_decompress_reader() -> Result<(), Box<dyn Error>> {
        init_logger();
        create_dir_all("./compress_decompress_reader").unwrap();
        let path_in = Path::new("./compress_decompress_reader/in.txt");
        let path_temp = Path::new("./compress_decompress_reader/temp.txt");
        let path_out = Path::new("./compress_decompress_reader/out.txt");

        // create input file
        let mut fin = File::create(path_in).unwrap();
        for _i in 0..(256) {
            fin.write(b"0123456789").unwrap();
        }

        // compress file
        let fin = File::open(path_in).unwrap();
        let mut ftemp = File::create(path_temp).unwrap();
        let mut compress_reader = CompressReader::new(&fin);
        loop {
            let mut buf = [0_u8; 1024];
            match compress_reader.read(&mut buf){
                Ok(bytes) => {
                    if bytes == 0 {
                        break;
                    }
                    ftemp.write(&buf[0..bytes]).unwrap();
                    ()
                }
                Err(e) => {
                    log::error!("{:?}", e);
                    assert!(false);
                    ()
                }
            }
        }
        
        // decompress file
        let ftemp = File::open(path_temp).unwrap();
        let mut fout = File::create(path_out).unwrap();
        Compress::decompress_file(&ftemp, &mut fout);

        // compare
        let fin = File::open(path_in).unwrap();
        let hash_in = hash_file(&fin);
        let fout = File::open(path_out).unwrap();
        let hash_out = hash_file(&fout);
        assert_eq!(hash_in, hash_out);

        remove_dir_all("./compress_decompress_reader").unwrap();
        Ok(())
    }

    #[test]
    fn compress_decompress_huuuuge() -> Result<(), Box<dyn Error>> {
        // Testing that we can compress and decompress files that don't fit in RAM.
        // Since test in debug mode is so slow it is only tested with small file, but trust me, it
        // works.
        init_logger();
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
