use crate::chunker::Chunker;
use crate::payloads::SaveChunk;
use crate::reed_solomon::RSEnoder;
use crate::util::{sha256_hash, ShardHash, CHUNK_SIZE};
use log::{info, trace, warn};
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::fs::{create_dir_all, metadata, read, remove_dir_all, write, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
extern crate hex;

pub struct Blob {
    path: PathBuf,
    chunker: Chunker,
    file: Option<File>,
}

impl Blob {
    pub fn new(shard_size: u64, path: &Path) -> Blob {
        let mut actual_shard_size = shard_size;
        if shard_size == 0 {
            let metadata = metadata(&path).expect("");
            actual_shard_size = metadata.len();
        }
        Blob {
            path: PathBuf::from(path),
            chunker: Chunker::new(actual_shard_size as usize, path),
            file: None,
        }
    }

    pub fn open(&mut self) {
        self.file = None; // close in case already open
        match OpenOptions::new().read(true).write(true).create(true).open(&self.path) {
            Ok(f) => self.file = Some(f),
            Err(e) => panic!(
                "Could not open blob file: {}, Error: {:?}",
                self.path.to_str().unwrap(),
                e
            ),
        }
    }

    fn ensure_open(&mut self) {
        match self.file {
            None => self.open(),
            _ => {}
        }
    }

    pub fn close(&mut self) {
        self.file = None;
    }

    pub fn save_chunk(&mut self, shard_size: u64, data: Vec<u8>, chunk_idx: u64) {
        self.ensure_open();
        match self.file {
            Some(ref mut f) => {
                let first_byte = chunk_idx * (CHUNK_SIZE as u64);
                f.seek(SeekFrom::Start(first_byte)).expect("Seek error");
                let mut to_write = data.clone();
                if to_write.len() as u64 + first_byte > shard_size {
                    to_write.resize((shard_size - first_byte) as usize, 0);
                }
                f.write(&to_write).expect("Write error");
                self.chunker.set(chunk_idx);
            }
            None => {
                panic!("Save chunk failed")
            }
        }
    }

    pub fn get_chunk(&mut self, chunk_idx: u64) -> Vec<u8> {
        self.ensure_open();
        match self.file {
            Some(ref mut f) => {
                f.seek(SeekFrom::Start(chunk_idx * (CHUNK_SIZE as u64)))
                    .expect("Seek error");
                let mut buffer = [0_u8; CHUNK_SIZE];
                f.read(&mut buffer).expect("Read error");
                buffer.to_vec()
            }
            None => {
                panic!("Get chunk failed")
            }
        }
    }

    pub fn read_all(&mut self) -> String {
        self.ensure_open();
        match self.file {
            Some(ref mut f) => {
                f.seek(SeekFrom::Start(0)).expect("Seek error");
                let mut buffer = String::new();
                f.read_to_string(&mut buffer).expect("Read error");
                buffer
            }
            None => {
                panic!("Reading whole blob failed")
            }
        }
    }

    pub fn get_size(&mut self) -> u64 {
        self.ensure_open();
        match self.file {
            Some(ref mut f) => f.seek(SeekFrom::End(0)).expect("Seek error"),
            None => {
                panic!("Reading whole blob failed")
            }
        }
    }

    pub fn get_num_chunks(&mut self) -> u64 {
        self.chunker.get_size()
    }

    pub fn is_chunk_received(&mut self, chunk_idx: u64) -> bool {
        self.chunker.get(chunk_idx)
    }

    pub fn all_chunks_received(&self) -> bool {
        self.chunker.all_received()
    }
}

pub struct Blobs {
    blobs: HashMap<ShardHash, Blob>,
}

impl Blobs {
    pub fn new() -> Blobs {
        Blobs { blobs: HashMap::new() }
    }

    /// Compress, encrypt, encode, and move to stage_path
    pub fn stage(&self, in_path: &Path, stage_path: &Path) -> (usize, Vec<String>) {
        let mut file_contents: Vec<u8> = vec![];
        {
            let mut f = File::open(in_path).expect("Failed to open path while staging blob");
            f.read_to_end(&mut file_contents)
                .expect("Failed to read path while staging blob");
        }
        let size = file_contents.len();
        file_contents.extend(vec![0; 4 - size % 4]); // pad with 0 so chunks are all same size
        let rs_encoder = RSEnoder::new();
        let encoded_shards = rs_encoder.encode(&file_contents);
        let shard_hashes = encoded_shards
            .iter()
            .map(|x| {
                let hash = sha256_hash(x);
                let mut shard_path = PathBuf::from(stage_path);
                shard_path.push(&hash);
                write(&shard_path, x).expect("Failed to write shard to file");
                hash
            })
            .collect();
        (size, shard_hashes)
    }

    pub fn checkout(
        &self,
        sync_path: &Path,
        hash: String,
        size: usize,
        shard_hashes: Vec<String>,
        out_paths: Vec<PathBuf>,
    ) {
        let mut store_path = PathBuf::from(sync_path);
        store_path.push(".sib/store");
        let rs_encoder = RSEnoder::new();
        let shards = shard_hashes
            .iter()
            .map(|hash| {
                let mut shard_path = PathBuf::from(&store_path);
                shard_path.push(hash);
                read(shard_path).expect("Failed reading shard file")
            })
            .collect();
        let mut decoded_file = rs_encoder.decode(&shards);
        decoded_file.resize(size, 0);
        assert!(
            sha256_hash(&decoded_file) == hash,
            "Decoded file does not match encoded file"
        );
        for p in out_paths {
            let mut out_path_absolute = PathBuf::from(sync_path);
            out_path_absolute.push(p);
            write(out_path_absolute, &decoded_file).expect("Failed to write decoded file");
        }
    }

    fn get_or_insert_blob(&mut self, shard_size: u64, sync_path: &Path, hash: ShardHash) -> &mut Blob {
        let blob = self.blobs.entry(hash.clone()).or_insert_with(|| {
            let mut blob_path = PathBuf::from(sync_path);
            blob_path.push(".sib/store");
            blob_path.push(hash.clone());
            Blob::new(shard_size, &blob_path)
        });
        blob
    }

    pub fn save_chunk(&mut self, sync_path: &Path, chunk: SaveChunk) {
        let blob = self.get_or_insert_blob(chunk.shard_size, sync_path, chunk.hash.clone());
        blob.save_chunk(chunk.shard_size, chunk.data, chunk.chunk_idx);
    }

    pub fn read_all(&mut self, sync_path: &Path, hash: ShardHash) -> String {
        let blob = self.get_or_insert_blob(0, sync_path, hash.clone());
        blob.read_all()
    }

    pub fn get_size(&mut self, sync_path: &Path, hash: ShardHash) -> u64 {
        let blob = self.get_or_insert_blob(0, sync_path, hash.clone());
        blob.get_size()
    }

    pub fn get_num_chunks(&mut self, sync_path: &Path, hash: ShardHash) -> u64 {
        let blob = self.get_or_insert_blob(0, sync_path, hash.clone());
        blob.get_num_chunks()
    }

    pub fn is_chunk_received(&mut self, sync_path: &Path, hash: ShardHash, chunk_idx: u64) -> bool {
        let blob = self.get_or_insert_blob(0, sync_path, hash.clone());
        blob.is_chunk_received(chunk_idx)
    }

    pub fn all_chunks_received(&mut self, sync_path: &Path, hash: ShardHash) -> bool {
        let blob = self.get_or_insert_blob(0, sync_path, hash.clone());
        blob.all_chunks_received()
    }

    pub fn get_chunk(&mut self, sync_path: &Path, hash: ShardHash, chunk_idx: u64) -> SaveChunk {
        let blob = self.get_or_insert_blob(0, sync_path, hash.clone());
        let data: Vec<u8> = blob.get_chunk(chunk_idx);
        let shard_size = blob.get_size();
        SaveChunk {
            hash,
            shard_size,
            chunk_idx,
            data,
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use std::error::Error;
    use std::fs::*;
    use std::result::Result;

    #[test]
    fn open_close() -> Result<(), Box<dyn Error>> {
        let p = Path::new("./temp_blob_open_close/test.txt");
        create_dir_all(p.parent().ok_or("")?)?;
        File::create(p).expect("");
        let mut b = Blob::new(0, &p);
        b.open();
        b.close();
        remove_dir_all(p.parent().ok_or("")?)?;
        Ok(())
    }

    #[test]
    fn stage() -> Result<(), Box<dyn Error>> {
        let b = Blobs::new();
        let p_in = Path::new("./temp_blobs_stage/test.txt");
        let p_stage = Path::new("./temp_blobs_stage");
        create_dir_all(p_in.parent().ok_or("")?)?;
        write(p_in, "testing123")?;
        let hash = b.stage(p_in, p_stage);
        println!("hash: {:?}", hash);
        remove_dir_all(p_in.parent().ok_or("")?)?;
        Ok(())
    }
}
