use crate::chunker::Chunker;
use crate::crypto::Crypto;
use crate::payloads::SaveChunk;
use crate::tune::CHUNK_SIZE;
use crate::util::ShardHash;
use log::{debug, error, info, trace, warn};
use std::collections::HashMap;
use std::fs::{create_dir_all, read, remove_dir_all, remove_file, write, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};


/// Part of a shard that can be sent to another peer
pub struct DataChunk {
    pub hash: ShardHash,
    pub shard_size: u64,
    pub chunk_idx: u64,
    pub data: Vec<u8>, // serde can't do arrays??
}

/// One ReedSolomon shard that a peer will store
///
/// Has a Chunker to keep track of which parts of the shard
/// are available because it is transfered between peers in
/// pieces.
pub struct Shard {
    path: PathBuf,
    chunker: Chunker,
    file: Option<File>,
}

impl Shard {
    /// Set shard_size = 0 to read size from shard at path
    pub fn new(shard_size: u64, path: &Path) -> Shard {
        use std::fs::metadata;
        let mut chunker;
        if shard_size == 0 {
            let metadata = metadata(&path).expect(&format!("Tried to init new shard from file, but: {:?}", path));
            let chunk_file_existed = Chunker::chunk_file_exists(path);
            chunker = Chunker::new(metadata.len() as usize, path);
            if !chunk_file_existed {
                // Shard file existed without chunk file.
                // Assume it didn't come over network and we have all chunks.
                chunker.set_all();
            }
        } else {
            chunker = Chunker::new(shard_size as usize, path);
        }
        Shard {
            path: PathBuf::from(path),
            chunker: chunker,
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

    pub fn is_open(&self) -> bool {
        self.file.is_some()
    }

    fn ensure_open(&mut self) {
        match self.file {
            None => self.open(),
            _ => {}
        }
    }

    pub fn close(&mut self) {
        self.file = None;
        self.chunker.flush();
    }

    pub fn save_chunk(&mut self, shard_size: u64, data: Vec<u8>, chunk_idx: u64) {
        self.ensure_open();
        match self.file {
            Some(ref mut f) => {
                let first_byte = chunk_idx * (CHUNK_SIZE as u64);
                f.seek(SeekFrom::Start(first_byte)).expect("Seek error");
                let mut to_write = data.clone();
                if to_write.len() as u64 + first_byte > shard_size {
                    // Too much data, usually because we get it as chunks over network.  Truncate it.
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

    /// Write data to shard starting from given offset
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

    /// Get a single chunk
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

    /// Read whole shard into a string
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

    /// Read whole shard into a Vec<u8>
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

    /// How many bytes is the shard currently
    pub fn get_size(&mut self) -> u64 {
        self.ensure_open();
        match self.file {
            Some(ref mut f) => f.seek(SeekFrom::End(0)).expect("Seek error"),
            None => {
                panic!("Reading whole shard failed")
            }
        }
    }

    /// Does the shard content match its hash
    pub fn verify_hash(&mut self) -> bool {
        if self.chunker.is_hash_verified(){
            return true;
        }
        self.ensure_open();
        let ref mut f = match &self.file {
            Some(f) => f,
            None => {return false;},
        };
        f.seek(SeekFrom::Start(0)).expect("Seek error");
        if let Some(fname) = self.path.file_name() {
            let filename_hash: ShardHash = fname.to_string_lossy().to_string();
            let content_hash = crate::util::sha256_file(f);
            if content_hash == filename_hash{
                self.chunker.set_hash_verified();
                return true;
            }
        }
        false
    }

    pub fn get_num_chunks(&mut self) -> u64 {
        self.chunker.get_size()
    }

    pub fn is_chunk_received(&mut self, chunk_idx: u64) -> bool {
        self.chunker.get(chunk_idx)
    }

    /// Check that we have all chunks of this shard
    ///
    /// This is a very fast check and does verify the data
    /// in the shards is actually correct.
    pub fn all_chunks_received(&self) -> bool {
        self.chunker.all_received()
    }

    pub fn fraction_chunks_received(&self) -> (u64, u64) {
        self.chunker.fraction_chunks_received()
    }

}

/// A collection of shards of an account
///
/// Stored in a (crude) concurrent hashmap so accesses are relatively fast
/// and threadsafe.
#[derive(Clone)]
pub struct Shards {
    // Maybe use better concurrent hashmap impl here in future
    shards: Arc<RwLock<HashMap<ShardHash, Shard>>>,
    account_path: PathBuf,
}

impl Shards {
    pub fn new(account_path: &Path) -> Shards {
        let mut shards = Shards {
            shards: Arc::new(RwLock::new(HashMap::new())),
            account_path: PathBuf::from(account_path),
        };
        shards.load_all_from_store(account_path);
        shards
    }

    /// Try to load any shards from store folder
    fn load_all_from_store(&mut self, account_path: &Path) {
        let store_path = Path::new(&account_path).join("store");
        if !store_path.exists() {
            return;
        }
        let shard_paths: Vec<PathBuf> = std::fs::read_dir(store_path)
            .unwrap()
            .filter_map(Result::ok)
            .filter(|x| !x.path().ends_with("_c")) // ignore chunk files
            .map(|x| x.path())
            .collect();
        for path in shard_paths {
            if let Some(fname) = path.file_name() {
                let hash: ShardHash = fname.to_string_lossy().to_string();
                self.init_shard(0, hash);
            }
        }
    }

    /// Compress, encrypt, encode, and move to store folder
    ///
    /// Return size of file before encoding.  This is necessary because file may be padded for
    /// encoding.
    /// Return hashes of all shards
    pub fn stage(&mut self, in_paths: &Vec<PathBuf>, key: &Crypto) -> (usize, Vec<String>) {
        let temp_folder = Path::new(&self.account_path).join("temp");
        create_dir_all(&temp_folder).unwrap();

        // Compress
        let temp_file_name = crate::util::random_string(0.02);
        let (temp_path_compressed, mut temp_file_compressed) =
            self.temp_io_file(&(temp_file_name.clone() + "_compressed"));
        let f_in = File::open(&in_paths[0]).expect("Failed to open path while staging shard");
        crate::compress::Compress::compress_file(&f_in, &mut temp_file_compressed);
        temp_file_compressed.seek(SeekFrom::Start(0)).expect("Seek error");

        // Encrypt
        let (temp_path_encrypt, mut temp_file_encrypt) = self.temp_io_file(&(temp_file_name.clone() + "_encrypt"));
        key.encrypt_file(&mut temp_file_compressed, &mut temp_file_encrypt);
        let size = temp_file_encrypt.seek(SeekFrom::End(0)).expect("Seek error");
        temp_file_encrypt.seek(SeekFrom::Start(0)).expect("Seek error");
        temp_file_compressed.seek(SeekFrom::Start(0)).expect("Seek error");
        temp_file_compressed.set_len(0).unwrap(); // try to not actually write anything to disk
        let _ = remove_file(temp_path_compressed);

        // RS-encode
        let mut temp_shard_paths: Vec<PathBuf> = Vec::new();
        let mut temp_shard_files: Vec<File> = Vec::new();
        for i in 0..(crate::tune::DATA_SHARDS + crate::tune::PARITY_SHARDS) {
            let temp_shard_f_name = temp_file_name.clone() + "_" + &i.to_string();
            let (temp_shard_path, temp_shard_file) = self.temp_io_file(&temp_shard_f_name);
            temp_shard_paths.push(temp_shard_path);
            temp_shard_files.push(temp_shard_file);
        }
        let rs_encoder = crate::reed_solomon::RSEnoder::new();
        rs_encoder.encode_file(&mut temp_file_encrypt, &mut temp_shard_files);
        temp_file_encrypt.seek(SeekFrom::Start(0)).expect("Seek error");
        temp_file_encrypt.set_len(0).unwrap(); // try to not actually write anything to disk
        let _ = remove_file(temp_path_encrypt);

        // Move to store folder
        let shard_hashes = temp_shard_files
            .drain(..)
            .enumerate()
            .map(|(idx, mut f)| {
                f.seek(SeekFrom::Start(0)).expect("Seek error");
                let hash = crate::util::sha256_file(&f);
                drop(f);
                self.delete(&hash);
                let store_path = Path::new(&self.account_path).join("store/").join(hash.clone());
                std::fs::rename(&temp_shard_paths[idx], &store_path).expect(&format!(
                    "Failed to move staging shard file.  From {:?} \nTo: {:?}\nSync file{:?}",
                    temp_shard_paths[idx], store_path, in_paths
                ));
                self.init_shard(0, hash.clone());
                hash
            })
            .collect();

        (size as usize, shard_hashes)
    }

    /// Checkout a single "blob"
    ///
    /// Decode shards, decrypt, decompres, and copy output to sync folder.
    /// All based on file streaming so should be able to checkout huge files.
    pub fn checkout(&mut self, hash: String, shard_hashes: Vec<String>, size_paths: Vec<(u64, Vec<PathBuf>)>, key: &Crypto) {
        let total_size: u64 = size_paths.iter().map(|(s,_)| s).sum();
        trace!("Checking out {}", hash);
        let temp_folder = Path::new(&self.account_path).join("temp");
        create_dir_all(&temp_folder).unwrap();

        // RS-decode
        let rs_encoder = crate::reed_solomon::RSEnoder::new();
        let mut shard_files: Vec<Option<File>> = Vec::new();
        for shard_hash in shard_hashes {
            if !self.all_chunks_received(&shard_hash) {
                shard_files.push(None);
                continue;
            }
            // TODO This circumvents the shard management kinda.  Eg. someone could delete this shard in
            // the mean time.  Possible to get file reference from shard?
            self.flush(&shard_hash);
            if !self.verify_hash(&shard_hash){
                warn!("Checkout with corrupt shard\nBlob: {}\nShard: {}", hash, shard_hash);
                shard_files.push(None);
                continue;
            }
            let shard_path = Path::new(&self.account_path).join(String::from("store/") + &shard_hash);
            shard_files.push(Some(File::open(shard_path).unwrap()));
        }
        let (temp_path_decoded, mut temp_file_decoded) = self.temp_io_file(&(hash.clone() + "_decoded"));
        rs_encoder.decode_file(&mut shard_files, &mut temp_file_decoded);
        temp_file_decoded.set_len(total_size as u64).unwrap();
        temp_file_decoded.seek(SeekFrom::Start(0)).expect("Seek error");

        // Decrypt
        let (temp_path_decrypt, mut temp_file_decrypt) = self.temp_io_file(&(hash.clone() + "_decrypt"));
        key.decrypt_file(&mut temp_file_decoded, &mut temp_file_decrypt);
        temp_file_decrypt.seek(SeekFrom::Start(0)).expect("Seek error");
        temp_file_decoded.seek(SeekFrom::Start(0)).expect("Seek error");
        temp_file_decoded.set_len(0).unwrap(); // try to not actually write anything to disk
        let _ = remove_file(temp_path_decoded);

        // Decompress
        let (temp_path_decompressed, mut temp_file_decompressed) = self.temp_io_file(&(hash.clone() + "_decompressed"));
        crate::compress::Compress::decompress_file(&temp_file_decrypt, &mut temp_file_decompressed);
        temp_file_decompressed.seek(SeekFrom::Start(0)).expect("Seek error");
        temp_file_decrypt.seek(SeekFrom::Start(0)).expect("Seek error");
        temp_file_decrypt.set_len(0).unwrap(); // try to not actually write anything to disk
        let _ = remove_file(temp_path_decrypt);

        assert!(crate::util::sha256_file(&temp_file_decompressed) == hash);

        if size_paths.len() == 1 {
            self.checkout_copy_to_outpaths(&temp_path_decompressed, &size_paths[0].1, &hash);
        }
        else {
            let mut offset_from_start = 0;
            for (idx, (size, out_paths)) in size_paths.iter().enumerate(){
                let temp_fname = format!("{}_{}", hash, idx);
                let (temp_path, mut temp_file) = self.temp_io_file(&temp_fname);
                if let Err(e) = crate::util::copy_file_section(&mut temp_file_decompressed, &mut temp_file, offset_from_start, 0, *size){
                    error!("Error checking out files. Error: {:?}\nBlob: {:?}\nFiles: {:?}", e, hash, out_paths);
                    offset_from_start += size;
                    continue;
                }
                drop(temp_file);
                self.checkout_copy_to_outpaths(&temp_path, out_paths, &hash);
                offset_from_start += size;
            }
        }
    }

    /// Copy/Move reconstructed blob to output path(s)
    fn checkout_copy_to_outpaths(&self, from_path: &Path, out_paths: &Vec<PathBuf>, hash: &String) {
        let out_paths_len = out_paths.len();
        for (idx, p) in out_paths.iter().enumerate() {
            let real_account_path = self.account_path.parent().unwrap().parent().unwrap();
            let out_path_absolute = Path::new(real_account_path).join(p);
            let _ = create_dir_all(out_path_absolute.parent().unwrap());
            if idx == out_paths_len - 1 {
                // Last file will not be copied, but moved.  This case is hit a lot when no
                // duplicates exist
                if let Err(e) = std::fs::rename(from_path, &out_path_absolute){
                    error!("Failed to rename decoded file {:?}, blob: {:?}.\nError: {:?}",
                    out_path_absolute, hash, e);
                }
            } else {
                if let Err(e) = std::fs::copy(from_path, &out_path_absolute){
                    error!("Failed to copy decoded file {:?}, blob: {:?}.\nError: {:?}",
                    out_path_absolute, hash, e);
                }
            }
        }
    }

    /// Helper to create a temporary file
    ///
    /// Caller is responsible to cleanup
    fn temp_io_file(&self, name: &str) -> (PathBuf, File) {
        let temp_path = PathBuf::from(&self.account_path).join(String::from("temp/") + name);
        let temp_file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .open(&temp_path)
            .expect(&format!("Failed to create temp file at {:?}", temp_path));
        (PathBuf::from(temp_path), temp_file)
    }

    fn init_shard_if_not_exist(&mut self, shard_size: u64, hash: &ShardHash) {
        if self.exists(&hash) {
            return;
        }
        self.init_shard(shard_size, hash.clone());
    }

    /// Initialize a new shard
    ///
    /// If file in store is found with same hash that will be used
    pub fn init_shard(&mut self, shard_size: u64, hash: ShardHash) {
        let shard_path = Path::new(&self.account_path).join("store").join(&hash);
        let shard = Shard::new(shard_size, &shard_path);
        self.shards.write().unwrap().insert(hash, shard);
    }

    /// Write whole vector into shard file
    pub fn write_all(&mut self, hash: ShardHash, data: &Vec<u8>, offset: u64) {
        self.init_shard_if_not_exist(data.len() as u64, &hash);
        if let Some(shard) = self.shards.write().unwrap().get_mut(&hash) {
            shard.write_all(data, offset);
        }
    }

    /// Save a chunk of data to shard file
    pub fn save_chunk(&mut self, chunk: SaveChunk) {
        self.flush_all_if_too_many_files();
        self.init_shard_if_not_exist(chunk.shard_size, &chunk.hash);
        if let Some(shard) = self.shards.write().unwrap().get_mut(&chunk.hash) {
            shard.save_chunk(chunk.shard_size, chunk.data, chunk.chunk_idx);
        }
    }

    /// Does the shard exist
    ///
    /// Also checks the store
    pub fn exists(&mut self, hash: &ShardHash) -> bool {
        if self.shards.read().unwrap().get(hash).is_some() {
            return true;
        }
        let shard_path = Path::new(&self.account_path).join("store").join(hash.clone());
        if shard_path.exists() {
            return true;
        }
        false
    }

    /// Read shard contents into a string
    pub fn read_to_string(&mut self, hash: &ShardHash) -> String {
        self.flush_all_if_too_many_files();
        if let Some(shard) = self.shards.write().unwrap().get_mut(hash) {
            return shard.read_to_string();
        }
        return String::from(""); // todo return option instead
    }

    /// Read all of shard contents into vec
    pub fn read_to_end(&mut self, hash: &ShardHash) -> Vec<u8> {
        self.flush_all_if_too_many_files();
        if let Some(shard) = self.shards.write().unwrap().get_mut(hash) {
            return shard.read_to_end();
        }
        return Vec::new(); // todo return option instead
    }

    /// Get size of shard in bytes
    pub fn get_size(&mut self, hash: &ShardHash) -> u64 {
        self.flush_all_if_too_many_files();
        if let Some(shard) = self.shards.write().unwrap().get_mut(hash) {
            return shard.get_size();
        }
        return 0; // todo return option instead
    }

    pub fn flush_all(&mut self) {
        for (_, shard) in self.shards.write().unwrap().iter_mut() {
            shard.close();
        }
    }

    /// Flush buffered shard data into shard file
    pub fn flush(&mut self, hash: &ShardHash) {
        if let Some(shard) = self.shards.write().unwrap().get_mut(hash) {
            shard.close()
        }
    }

    /// Get total number of chunks that makeup this shard
    pub fn get_num_chunks(&mut self, hash: &ShardHash) -> u64 {
        self.flush_all_if_too_many_files();
        if let Some(shard) = self.shards.write().unwrap().get_mut(hash) {
            return shard.get_num_chunks();
        }
        return 0; // todo return option instead
    }

    /// Was this chunk received over the network yet?
    pub fn is_chunk_received(&mut self, hash: ShardHash, chunk_idx: u64) -> bool {
        self.flush_all_if_too_many_files();
        match self.shards.write().unwrap().get_mut(&hash.clone()) {
            Some(s) => s.is_chunk_received(chunk_idx),
            None => false,
        }
    }

    /// Delete a shard
    pub fn delete(&mut self, hash: &ShardHash) {
        self.shards.write().unwrap().remove(hash);
        let shard_path = Path::new(&self.account_path).join("store").join(hash.clone());
        remove_file(shard_path).unwrap_or(());
        let chunk_path = Path::new(&self.account_path).join("store").join(hash.clone() + "_c");
        remove_file(chunk_path).unwrap_or(());
    }

    /// Were all chunks for this shard received yet?
    pub fn all_chunks_received(&self, hash: &ShardHash) -> bool {
        match self.shards.read().unwrap().get(hash) {
            Some(s) => s.all_chunks_received(),
            None => false,
        }
    }

    /// Verifies contexts of shard match its hash (filename)
    pub fn verify_hash(&mut self, hash: &ShardHash) -> bool {
        self.flush_all_if_too_many_files();
        match self.shards.write().unwrap().get_mut(hash) {
            Some(s) => s.verify_hash(),
            None => false,
        }
    }

    /// What fraction of all chunks are recieved
    /// 
    /// (received, total)
    /// -1 total if shard size not known
    pub fn fraction_chunks_received(&mut self, hash: &ShardHash) -> (i64, i64) {
        match self.shards.read().unwrap().get(hash) {
            Some(s) => {
                let (r, t) = s.fraction_chunks_received();
                (r as i64, t as i64)
            },
            None => (0,-1),
        }
    }

    /// Get one chunk of data from the shard
    pub fn get_chunk(&mut self, hash: ShardHash, chunk_idx: u64) -> Option<DataChunk> {
        self.flush_all_if_too_many_files();
        if let Some(shard) = self.shards.write().unwrap().get_mut(&hash) {
            let data: Vec<u8> = shard.get_chunk(chunk_idx);
            let shard_size = shard.get_size();
            let chunk = DataChunk {
                hash,
                shard_size,
                chunk_idx,
                data,
            };
            return Some(chunk);
        }
        return None;
    }

    /// If too many shards have files open WSL gets angry
    ///
    /// Close all shards if too many are open.
    /// An LRU cache is probably a lot smarter here, but also quite a lot more complex.
    /// Current strategy doesn't seem to impact benchmarks.
    fn flush_all_if_too_many_files(&mut self) {
        let num_files_open = self.shards.read().unwrap().iter().filter(|(_k, shard)| {shard.is_open()}).count();
        if num_files_open > 100 {
            self.flush_all();
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use std::error::Error;
    use std::fs::*;
    use std::result::Result;
    use crate::util::*;

    #[test]
    fn open_close() -> Result<(), Box<dyn Error>> {
        init_logger();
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

    struct Fixture {
        pub p: PathBuf,
        pub p_in: PathBuf,
        pub p_in_compare: PathBuf,
        pub p_account: PathBuf,
        pub key: Crypto,
        pub shards: Shards,
    }

    impl Fixture {
        pub fn new(test_folder: &str) -> Fixture {
            init_logger();
            let p = Path::new("./").join(test_folder);
            let _ = remove_dir_all(&p);
            let p_in = Path::new(&p).join("sync/test.txt");
            let p_in_compare = Path::new(&p).join("compare/test.txt");
            let p_account = Path::new(&p).join("sync/.sib/0");
            let p_store = Path::new(&p).join("sync/.sib/0/store");
            let shards = Shards::new(&p_account);
            create_dir_all(&p_store).unwrap();
            write_random_file(&p_in, 10.0);
            create_dir_all(&p_in_compare.parent().unwrap()).unwrap();
            copy(&p_in, &p_in_compare).unwrap();
            let key = Crypto::new("hunter2");

            Fixture{
                p: PathBuf::from(p),
                p_in: PathBuf::from(p_in),
                p_in_compare: PathBuf::from(p_in_compare),
                p_account: PathBuf::from(p_account),
                key,
                shards,

            }
        }

        /// Check file back out and compare that it is same with original
        pub fn checkout_compare(&mut self, f_size: usize, shard_hashes: Vec<ShardHash>) {
            let mut out_paths :Vec<PathBuf> = Vec::new();
            out_paths.push(PathBuf::from("test.txt"));
            let hash = sha256_file(&File::open(&self.p_in).unwrap());
            remove_file(&self.p_in).unwrap();

            let mut size_paths: Vec<(u64, Vec<PathBuf>)> = Vec::new();
            size_paths.push((f_size as u64, out_paths));
            self.shards.checkout(hash, shard_hashes, size_paths, &self.key);

            self.shards.flush_all();
            tree_compare(self.p_in.parent().unwrap(), self.p_in_compare.parent().unwrap());
        }
    }

    #[test]
    fn stage_checkout_normal() -> Result<(), Box<dyn Error>> {
        let mut base = Fixture::new("stage_checkout_normal");
        let mut in_paths: Vec<PathBuf> = Vec::new();
        in_paths.push(base.p_in.clone());
        let (f_size, shard_hashes) = base.shards.stage(&in_paths, &base.key);
        base.checkout_compare(f_size, shard_hashes);
        let p = base.p.clone();
        drop(base);
        remove_dir_all(&p).unwrap();
        Ok(())
    }

    #[test]
    fn stage_checkout_missing_shard() -> Result<(), Box<dyn Error>> {
        let mut base = Fixture::new("stage_checkout_missing_shard");
        let mut in_paths: Vec<PathBuf> = Vec::new();
        in_paths.push(base.p_in.clone());
        let (f_size, mut shard_hashes) = base.shards.stage(&in_paths, &base.key);

        // incorrect shard hash that doesn't exist
        shard_hashes[0] = String::from("1234");

        base.checkout_compare(f_size, shard_hashes);
        let p = base.p.clone();
        drop(base);
        remove_dir_all(&p).unwrap();
        Ok(())
    }

    #[test]
    fn stage_checkout_corrupt_shard() -> Result<(), Box<dyn Error>> {
        let mut base = Fixture::new("stage_checkout_corrupt_shard");
        let mut in_paths: Vec<PathBuf> = Vec::new();
        in_paths.push(base.p_in.clone());
        let (f_size, shard_hashes) = base.shards.stage(&in_paths, &base.key);

        // write incorrect contents to shard
        base.shards.flush_all();
        let p_shard = Path::new(&base.p_account).join("store").join(&shard_hashes[0]);
        info!("{:?}", &p_shard);
        write(p_shard, "incorrect_contents_oasdsdkjf").unwrap();

        base.checkout_compare(f_size, shard_hashes);
        let p = base.p.clone();
        drop(base);
        remove_dir_all(&p).unwrap();
        Ok(())
    }
}

