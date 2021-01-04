use crate::chunker::Chunker;
use crate::compress::Compress;
use crate::payloads::SaveChunk;
use crate::reed_solomon::RSEnoder;
use crate::util::{
    random_string, sha256_file, sha256_hash, ShardHash, CHUNK_SIZE, DATA_SHARDS, MAX_ENCODING_SECTION_SIZE,
    MAX_ENCODING_SHARD_SIZE, PARITY_SHARDS,
};
use log::{debug, info, trace, warn};
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::fs::{create_dir_all, metadata, read, remove_dir_all, remove_file, write, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
extern crate hex;

pub struct Shard {
    path: PathBuf,
    chunker: Chunker,
    file: Option<File>,
}

impl Shard {
    pub fn new(shard_size: u64, path: &Path) -> Shard {
        let mut actual_shard_size = shard_size;
        if shard_size == 0 {
            let metadata = metadata(&path).expect(&format!("{:?}", path));
            actual_shard_size = metadata.len();
        }
        Shard {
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
                "Could not open shard file: {}, Error: {:?}",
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

    pub fn write_all(&mut self, data: &Vec<u8>, offset: u64) {
        self.ensure_open();
        match self.file {
            Some(ref mut f) => {
                f.seek(SeekFrom::Start(offset)).expect("Seek error");
                f.write(data).expect("Write error");
                self.chunker.set_all();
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

    pub fn read_to_string(&mut self) -> String {
        self.ensure_open();
        match self.file {
            Some(ref mut f) => {
                f.seek(SeekFrom::Start(0)).expect("Seek error");
                let mut buffer = String::new();
                f.read_to_string(&mut buffer).expect("Read error");
                buffer
            }
            None => {
                panic!("Reading whole shard failed")
            }
        }
    }

    pub fn read_to_end(&mut self) -> Vec<u8> {
        self.ensure_open();
        match self.file {
            Some(ref mut f) => {
                f.seek(SeekFrom::Start(0)).expect("Seek error");
                let mut buffer = Vec::new();
                f.read_to_end(&mut buffer).expect("Read error");
                buffer
            }
            None => {
                panic!("Reading whole shard failed")
            }
        }
    }

    pub fn get_size(&mut self) -> u64 {
        self.ensure_open();
        match self.file {
            Some(ref mut f) => f.seek(SeekFrom::End(0)).expect("Seek error"),
            None => {
                panic!("Reading whole shard failed")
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

pub struct Shards {
    shards: HashMap<ShardHash, Shard>,
    sync_path: PathBuf,
}

impl Shards {
    pub fn new(sync_path: &Path) -> Shards {
        Shards {
            shards: HashMap::new(),
            sync_path: PathBuf::from(sync_path),
        }
    }

    /// Compress, (encrypt?), encode, and move to store folder
    pub fn stage(&mut self, in_path: &Path) -> (usize, Vec<String>) {
        let temp_folder = Path::new(&self.sync_path).join(".sib/temp");
        create_dir_all(&temp_folder).unwrap();

        let temp_file_name = random_string(0.02);
        let (temp_path_compressed, mut temp_file_compressed) = self.temp_io_file(&(temp_file_name + "_compressed"));
        let f_in = File::open(in_path).expect("Failed to open path while staging shard");
        Compress::compress_file(&f_in, &mut temp_file_compressed);
        temp_file_compressed.seek(SeekFrom::Start(0)).expect("Seek error");
        let mut file_contents: Vec<u8> = vec![];
        temp_file_compressed
            .read_to_end(&mut file_contents)
            .expect("Failed to read path while staging shard");

        //let mut file_contents =
        let size = file_contents.len();
        let file_sections = (size + MAX_ENCODING_SECTION_SIZE - 1) / MAX_ENCODING_SECTION_SIZE;
        file_contents.extend(vec![0; DATA_SHARDS - size % DATA_SHARDS]); // pad with 0 so shards are all same size
        let mut temp_shards: Vec<Vec<u8>> = vec![Vec::new(); DATA_SHARDS + PARITY_SHARDS];
        let rs_encoder = RSEnoder::new();
        for section in 0..file_sections {
            let end = std::cmp::min(file_contents.len(), (section + 1) * MAX_ENCODING_SECTION_SIZE);
            let start = section * MAX_ENCODING_SECTION_SIZE;
            let file_section = file_contents[start..end].to_vec();
            let encoded_shards = rs_encoder.encode(&file_section);
            for (idx, shard) in encoded_shards.iter().enumerate() {
                temp_shards[idx].extend(shard);
            }
        }
        let shard_hashes = temp_shards
            .iter()
            .map(|x| {
                let hash = sha256_hash(x);
                self.write_all(hash.clone(), x, 0);
                hash
            })
            .collect();
        let _ = remove_file(temp_path_compressed);
        (size, shard_hashes)
    }

    pub fn temp_io_file(&self, name: &str) -> (PathBuf, File) {
        let temp_path = PathBuf::from(&self.sync_path).join(String::from(".sib/temp/") + name);
        let temp_file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .open(&temp_path)
            .unwrap();
        (PathBuf::from(temp_path), temp_file)
    }

    /// Checkout a single "blob"
    ///
    /// Decode shards, decompres, and copy output to sync folder.
    /// All based on file streaming so should be able to checkout huge files.
    pub fn checkout(&mut self, hash: String, size: usize, shard_hashes: Vec<String>, out_paths: Vec<PathBuf>) {
        trace!("Checking out {}", hash);
        let temp_folder = Path::new(&self.sync_path).join(".sib/temp");
        create_dir_all(&temp_folder).unwrap();
        let rs_encoder = RSEnoder::new();

        let mut shard_files: Vec<Option<File>> = Vec::new();
        for shard_hash in shard_hashes {
            if !self.all_chunks_received(&shard_hash) {
                shard_files.push(None);
                continue;
            }
            // This circumvents the shard management kinda.  Possible to get file reference from
            // shard?
            self.flush(&shard_hash);
            let shard_path = Path::new(&self.sync_path).join(String::from(".sib/store/") + &shard_hash);
            shard_files.push(Some(File::open(shard_path).unwrap()));
        }
        let (temp_path_decoded, mut temp_file_decoded) = self.temp_io_file(&(hash.clone() + "_decoded"));
        rs_encoder.decode_file(&mut shard_files, &mut temp_file_decoded);
        temp_file_decoded.set_len(size as u64).unwrap();

        temp_file_decoded.seek(SeekFrom::Start(0)).expect("Seek error");
        let (temp_path_decompressed, mut temp_file_decompressed) = self.temp_io_file(&(hash.clone() + "_decompressed"));
        Compress::decompress_file(&temp_file_decoded, &mut temp_file_decompressed);

        temp_file_decompressed.seek(SeekFrom::Start(0)).expect("Seek error");
        assert!(sha256_file(&temp_file_decompressed) == hash);

        for p in out_paths {
            let out_path_absolute = Path::new(&self.sync_path).join(p);
            let _ = create_dir_all(out_path_absolute.parent().unwrap());
            std::fs::copy(&temp_path_decompressed, &out_path_absolute).expect(&format!(
                "Failed to write decoded file {:?}, blob: {:?}",
                out_path_absolute, hash
            ));
        }
        let _ = remove_file(temp_path_decoded);
        let _ = remove_file(temp_path_decompressed);
    }

    fn get_or_insert_shard(&mut self, shard_size: u64, hash: ShardHash) -> &mut Shard {
        let mut shard_path = PathBuf::from(&self.sync_path);
        let shard = self.shards.entry(hash.clone()).or_insert_with(|| {
            shard_path.push(".sib/store");
            shard_path.push(hash.clone());
            Shard::new(shard_size, &shard_path)
        });
        shard
    }

    pub fn init_shard(&mut self, shard_size: u64, hash: ShardHash) {
        self.get_or_insert_shard(shard_size, hash);
    }

    pub fn write_all(&mut self, hash: ShardHash, data: &Vec<u8>, offset: u64) {
        let shard = self.get_or_insert_shard(data.len() as u64, hash.clone());
        shard.write_all(data, offset);
    }

    pub fn save_chunk(&mut self, chunk: SaveChunk) {
        let shard = self.get_or_insert_shard(chunk.shard_size, chunk.hash.clone());
        shard.save_chunk(chunk.shard_size, chunk.data, chunk.chunk_idx);
    }

    pub fn exists(&mut self, hash: ShardHash) -> bool {
        if self.shards.get(&hash).is_some() {
            return true;
        }
        let mut shard_path = PathBuf::from(&self.sync_path);
        shard_path.push(".sib/store");
        shard_path.push(hash);
        if shard_path.exists() {
            return true;
        }
        false
    }

    pub fn read_to_string(&mut self, hash: ShardHash) -> String {
        let shard = self.get_or_insert_shard(0, hash.clone());
        shard.read_to_string()
    }

    pub fn read_to_end(&mut self, hash: ShardHash) -> Vec<u8> {
        let shard = self.get_or_insert_shard(0, hash.clone());
        shard.read_to_end()
    }

    pub fn get_size(&mut self, hash: ShardHash) -> u64 {
        let shard = self.get_or_insert_shard(0, hash.clone());
        shard.get_size()
    }

    pub fn flush(&mut self, hash: &ShardHash) {
        if let Some(shard) = self.shards.get_mut(hash) {
            shard.close()
        }
    }

    pub fn get_num_chunks(&mut self, hash: ShardHash) -> u64 {
        let shard = self.get_or_insert_shard(0, hash.clone());
        shard.get_num_chunks()
    }

    pub fn is_chunk_received(&mut self, hash: ShardHash, chunk_idx: u64) -> bool {
        match self.shards.get_mut(&hash.clone()) {
            Some(s) => s.is_chunk_received(chunk_idx),
            None => false,
        }
    }

    pub fn delete(&mut self, hash: &ShardHash) {
        self.shards.remove(hash);
        let mut shard_path = PathBuf::from(&self.sync_path);
        shard_path.push(".sib/store");
        shard_path.push(hash.clone());
        remove_file(shard_path).unwrap_or(());
        let mut chunk_path = PathBuf::from(&self.sync_path);
        chunk_path.push(".sib/store");
        chunk_path.push(hash.clone() + "_c");
        remove_file(chunk_path).unwrap_or(());
    }

    pub fn all_chunks_received(&self, hash: &ShardHash) -> bool {
        match self.shards.get(hash) {
            Some(s) => s.all_chunks_received(),
            None => false,
        }
    }

    pub fn get_chunk(&mut self, hash: ShardHash, chunk_idx: u64) -> SaveChunk {
        let shard = self.get_or_insert_shard(0, hash.clone());
        let data: Vec<u8> = shard.get_chunk(chunk_idx);
        let shard_size = shard.get_size();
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
        let p = Path::new("./temp_shard_open_close/test.txt");
        create_dir_all(p.parent().ok_or("")?)?;
        File::create(p).expect("");
        let mut b = Shard::new(0, &p);
        b.open();
        b.close();
        drop(b);
        remove_dir_all(p.parent().ok_or("")?)?;
        Ok(())
    }

    #[test]
    fn stage() -> Result<(), Box<dyn Error>> {
        let p_in = Path::new("./temp_shards_stage/test.txt");
        let p_sync = Path::new("./temp_shards_stage");
        let p_store = Path::new("./temp_shards_stage/.sib/store");
        let mut b = Shards::new(&p_sync);
        create_dir_all(p_in.parent().ok_or("")?)?;
        create_dir_all(p_store)?;
        write(p_in, "testing123")?;
        let hash = b.stage(p_in);
        println!("hash: {:?}", hash);
        drop(b);
        remove_dir_all(p_in.parent().ok_or("")?)?;
        Ok(())
    }
}
