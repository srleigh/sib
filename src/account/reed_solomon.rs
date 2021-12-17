use crate::tune::{DATA_SHARDS, MAX_ENCODING_SECTION_SIZE, MAX_ENCODING_SHARD_SIZE, PARITY_SHARDS};
use log::error;
use reed_solomon_erasure::galois_8::ReedSolomon;
use std::fs::File;
use std::io::{BufReader, Error, ErrorKind, Read, Seek, SeekFrom, Write};

pub struct RSEnoder {
    encoder: ReedSolomon,
}

impl RSEnoder {
    pub fn new() -> RSEnoder {
        RSEnoder {
            encoder: ReedSolomon::new(DATA_SHARDS, PARITY_SHARDS).unwrap(),
        }
    }

    pub fn encode(&self, v_in: &Vec<u8>) -> Vec<Vec<u8>> {
        let mut v_with_parity = v_in.clone();
        v_with_parity.append(&mut vec![0; v_in.len()]);
        let mut shards: Vec<Vec<u8>> = v_with_parity
            .chunks(v_with_parity.len() / (DATA_SHARDS + PARITY_SHARDS))
            .map(|v| v.to_vec())
            .collect();
        self.encoder.encode(&mut shards).unwrap();
        shards
    }

    /// Encode from a reader into several writers (one for each shard)
    ///
    /// Will pad the input with 0 to have even size shards (depends on DATA_SHARDS)
    pub fn encode_reader_writers<Reader, Writer>(&self, reader_in: &mut Reader, shard_writers: &mut Vec<Writer>)
    where
        Reader: std::io::Read,
        Writer: std::io::Write,
    {
        let mut buf = [0_u8; MAX_ENCODING_SECTION_SIZE];
        loop {
            let mut block_bytes_read = 0_usize;
            loop {
                let bytes_read = match reader_in.read(&mut buf[block_bytes_read..MAX_ENCODING_SECTION_SIZE]) {
                    Ok(bytes_read) => bytes_read,
                    Err(e) => {
                        error!("{}", e);
                        return;
                    }
                };
                block_bytes_read += bytes_read;
                if block_bytes_read == MAX_ENCODING_SECTION_SIZE || bytes_read == 0 {
                    break;
                }
            }
            if block_bytes_read == 0 {
                break;
            }
            let mut file_section = buf[0..block_bytes_read].to_vec();
            if block_bytes_read < MAX_ENCODING_SECTION_SIZE && (block_bytes_read % DATA_SHARDS) != 0 {
                // pad with 0 so shards are all same size
                file_section.extend(vec![0_u8; DATA_SHARDS - block_bytes_read % DATA_SHARDS]);
            }
            let encoded_shards = self.encode(&file_section);
            for (idx, shard) in encoded_shards.iter().enumerate() {
                shard_writers[idx].write(shard).unwrap();
            }
        }
    }

    fn decode(&self, shards_in: &Vec<Option<Vec<u8>>>) -> Result<Vec<u8>, reed_solomon_erasure::Error> {
        let mut shards = shards_in.clone();
        let missing_shards = shards.iter().filter(|x| !x.is_some()).count();
        if missing_shards > PARITY_SHARDS {
            error!("Critical ReedSolomon decoding failure.");
            error!("Too few shards to reconstruct.");
            error!("Parity shards: {}, missing shards: {}", PARITY_SHARDS, missing_shards);
            return Err(reed_solomon_erasure::Error::TooFewShards);
        }
        self.encoder.reconstruct(&mut shards)?;
        let result: Vec<_> = shards.into_iter().filter_map(|x| x).collect();
        let out: Vec<u8> = result[0..DATA_SHARDS].iter().flatten().map(|x| *x).collect();
        Ok(out)
    }

    /// Decode a set of shard files into one output file
    ///
    /// Breaks the decoding into sections.  Should only need
    /// about max 2*MAX_ENCODING_SECTION_SIZE bytes of RAM.
    pub fn decode_file(&self, shard_files: &mut Vec<Option<File>>, f_out: &mut File) -> std::io::Result<()> {
        let shard_size = {
            let mut len = 0_usize;
            for maybe_f in shard_files.iter_mut() {
                if let Some(ref mut f) = maybe_f {
                    len = f.seek(SeekFrom::End(0)).unwrap() as usize;
                    f.seek(SeekFrom::Start(0)).unwrap();
                    break;
                }
            }
            if len == 0 {
                let err_msg = "Tried decoding but no data to decode";
                error!("{}", err_msg);
                return Err(Error::new(ErrorKind::InvalidData, err_msg));
            }
            len
        };

        let mut shard_readers: Vec<Option<BufReader<File>>> = shard_files
            .drain(..)
            .map(|x| match x {
                Some(f) => Some(BufReader::new(f)),
                None => None,
            })
            .collect();

        let sections = (shard_size + MAX_ENCODING_SHARD_SIZE - 1) / MAX_ENCODING_SHARD_SIZE;
        let mut temp_shard_sections: Vec<Option<Vec<u8>>> = vec![None; DATA_SHARDS + PARITY_SHARDS];
        let mut buf = [0_u8; MAX_ENCODING_SHARD_SIZE];
        for _section in 0..sections {
            for (idx, maybe_shard_reader) in shard_readers.iter_mut().enumerate() {
                let shard_reader = match maybe_shard_reader {
                    Some(s) => s,
                    None => continue,
                };
                let bytes_read = match shard_reader.read(&mut buf) {
                    Ok(b) => b,
                    Err(e) => {
                        error!("Error reading shard: {:?}.  Skipping.", e);
                        continue;
                    }
                };
                if bytes_read > 0 {
                    let mut temp_vec = buf.to_vec();
                    temp_vec.resize(bytes_read, 0);
                    temp_shard_sections[idx] = Some(temp_vec);
                }
            }
            let decoded_section = match self.decode(&temp_shard_sections) {
                Ok(d) => d,
                Err(e) => {
                    return Err(Error::new(ErrorKind::InvalidData, format!("{:?}", e)));
                }
            };
            f_out.write(&decoded_section)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use reed_solomon_erasure::shards;

    #[test]
    fn encode_decode_simple() {
        let _encoder = RSEnoder::new();
        let test_vec = vec![0, 1, 2, 3, 4, 5, 6, 7, 0, 1, 2, 3, 4, 5, 6, 7];
        let shards_encoded = _encoder.encode(&test_vec);
        let shards: Vec<_> = shards_encoded.iter().cloned().map(Some).collect();
        let out_vec = _encoder.decode(&shards).unwrap();
        assert_eq!(test_vec, out_vec);
    }

    #[test]
    fn example_test() {
        // copied almost exactly from lib doc example
        let r = ReedSolomon::new(3, 2).unwrap(); // 3 data shards, 2 parity shards

        let mut master_copy = shards!(
            [0, 1, 2, 3],
            [4, 5, 6, 7],
            [8, 9, 10, 11],
            [0, 0, 0, 0], // last 2 rows are parity hards
            [0, 0, 0, 0]
        );

        // Construct the parity shards
        r.encode(&mut master_copy).unwrap();

        // Make a copy and transform it into option shards arrangement
        // for feeding into reconstruct_shards
        let mut shards: Vec<_> = master_copy.iter().cloned().map(Some).collect();

        // We can remove up to 2 shards, which may be data or parity shards
        shards[0] = None;
        shards[4] = None;

        // Try to reconstruct missing shards
        r.reconstruct(&mut shards).unwrap();

        // Convert back to normal shard arrangement
        let result: Vec<_> = shards.into_iter().filter_map(|x| x).collect();

        assert!(r.verify(&result).unwrap());
        assert_eq!(master_copy, result);
    }
}
