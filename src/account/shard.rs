use super::chunker::Chunker;
use super::file_tree::FileSizePaths;
use crate::crypto::Crypto;
use crate::hash_util::{hash_file, Hash};
use crate::payloads::SaveChunk;
use crate::tune::CHUNK_SIZE;
use crate::util::{new_io_file, MapHashPaths, ShardHash};
use log::{error, warn};
use std::collections::{HashMap, HashSet};
use std::fs::{create_dir_all, remove_file, File};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

const CHUNK_CACHE_SIZE: u64 = 8;

/// One ReedSolomon shard that a peer will store
///
/// Has a Chunker to keep track of which parts of the shard
/// are available because it is transfered between peers in
/// pieces.
pub struct Shard {
    path: PathBuf,
    chunker: Chunker,
    file: Option<File>,
    // Cache extra chunks every time we read shard from disk.
    // This helps reduce seek times on HDD.
    // Can't use a BufReader because we may seek around the file.
    chunk_cache: Vec<(u64, usize, [u8; CHUNK_SIZE])>,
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
                chunker.set_hash_verified();
            }
        } else {
            chunker = Chunker::new(shard_size as usize, path);
        }
        Shard {
            path: PathBuf::from(path),
            chunker: chunker,
            file: None,
            chunk_cache: Vec::new(),
        }
    }

    pub fn open(&mut self) {
        self.file = None; // close in case already open
        match new_io_file(&self.path) {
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
        self.clear_chunk_cache();
    }

    pub fn save_chunk(&mut self, shard_size: u64, data: &[u8], chunk_idx: u64) {
        self.clear_chunk_cache();
        self.ensure_open();
        match self.file {
            Some(ref mut f) => {
                let first_byte = chunk_idx * (CHUNK_SIZE as u64);
                f.seek(SeekFrom::Start(first_byte)).expect("Seek error");
                let to_write = std::cmp::min((shard_size - first_byte) as usize, data.len());
                f.write(&data[0..to_write]).expect("Write error");
                self.chunker.set(chunk_idx);
            }
            None => {
                panic!("Save chunk failed")
            }
        }
    }

    /// Write data to shard starting from given offset
    pub fn write_all(&mut self, data: &Vec<u8>, offset: u64) {
        self.clear_chunk_cache();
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

    fn clear_chunk_cache(&mut self) {
        self.chunk_cache.clear();
    }

    /// Reads several chunks into the cache starting from given index
    fn fill_chunk_cache(&mut self, base_chunk_idx: u64) {
        self.ensure_open();
        self.clear_chunk_cache();
        let ref mut f = match &mut self.file {
            Some(f) => f,
            None => {
                error!("Fill chunk cache failed.  Could not open file");
                return;
            }
        };

        f.seek(SeekFrom::Start(base_chunk_idx * (CHUNK_SIZE as u64)))
            .expect("fill chunk cache seek error");
        for chunk in 0..CHUNK_CACHE_SIZE {
            let mut chunk_data = [0_u8; CHUNK_SIZE];
            match f.read(&mut chunk_data) {
                Ok(size) => {
                    if size == 0 {
                        return; // end of file
                    }
                    self.chunk_cache.push((base_chunk_idx + chunk, size, chunk_data));
                }
                Err(e) => {
                    error!("Chunk read error: {}", e);
                    return;
                }
            }
        }
    }

    /// Try to read a chunk from the RAM cache
    ///
    /// Returns 0 when not found in cache
    fn try_read_chunk_cache(&self, chunk_idx: u64, buf: &mut [u8]) -> usize {
        for (cache_idx, cache_size, cache_buf) in self.chunk_cache.iter() {
            if *cache_idx == chunk_idx {
                buf[0..(*cache_size)].copy_from_slice(&cache_buf[0..(*cache_size)]);
                return *cache_size;
            }
        }
        0
    }

    /// Read single chunk into buf
    ///
    /// Return bytes in chunk.
    /// Won't read more than CHUNK_SIZE
    pub fn get_chunk(&mut self, chunk_idx: u64, buf: &mut [u8]) -> usize {
        let size = self.try_read_chunk_cache(chunk_idx, buf);
        if size > 0 {
            return size;
        }
        self.fill_chunk_cache(chunk_idx);
        self.try_read_chunk_cache(chunk_idx, buf)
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
        if self.chunker.is_hash_verified() {
            return true;
        }
        self.ensure_open();
        let ref mut f = match &self.file {
            Some(f) => f,
            None => {
                return false;
            }
        };
        f.seek(SeekFrom::Start(0)).expect("Seek error");
        if let Some(fname) = self.path.file_name() {
            let filename_hash: ShardHash = fname.to_string_lossy().to_string();
            let content_hash = hash_file(f);
            if content_hash == filename_hash {
                self.chunker.set_hash_verified();
                return true;
            } else {
                self.chunker.clear_hash_verified();
            }
        }
        false
    }

    fn clear_verification_cache(&mut self) {
        self.chunker.clear_hash_verified();
    }

    fn is_hash_verified(&self) -> bool {
        self.chunker.is_hash_verified()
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
    /// Return hashes of all shards.
    /// Return sizes of files before encoding.
    /// This is necessary because file may be padded for encoding.
    pub fn stage(&mut self, in_paths: &Vec<PathBuf>, key: &Crypto, nonce: u128) -> (Vec<usize>, Vec<ShardHash>) {
        let temp_path = Path::new(&self.account_path).join("temp");
        create_dir_all(&temp_path).unwrap();
        let temp_fname = nonce.to_string();

        let mut compression_encryption_reader = CompressionEncryptionReader::new(in_paths.clone(), key);
        let mut p_shards: Vec<PathBuf> = Vec::new();
        let mut shard_hashes: Vec<ShardHash> = Vec::new();
        Shards::stage_encode(
            &self.account_path,
            &mut compression_encryption_reader,
            &temp_fname,
            &mut p_shards,
            &mut shard_hashes,
        );
        let sizes = compression_encryption_reader.take_sizes();

        // Move to store folder
        for (idx, hash) in shard_hashes.iter().enumerate() {
            self.overwrite(hash, &p_shards[idx]);
        }

        (sizes, shard_hashes)
    }

    /// Stage RS encode
    ///
    /// Returns resulting temp files where shards were writen, and the hashes of those files.
    fn stage_encode<Reader>(
        account_path: &Path,
        from: &mut Reader,
        temp_fname: &String,
        shard_paths: &mut Vec<PathBuf>,
        shard_hashes: &mut Vec<ShardHash>,
    )
        where
            Reader: std::io::Read,
        {
        use crate::hash_util::HashingFileWriter;
        let mut shard_writers: Vec<HashingFileWriter> = Vec::new();
        for i in 0..(crate::tune::DATA_SHARDS + crate::tune::PARITY_SHARDS) {
            let temp_shard_f_name = temp_fname.clone() + "_" + &i.to_string();
            let temp_path = Path::new(account_path).join("temp").join(temp_shard_f_name);
            let temp_file = new_io_file(&temp_path).expect(&format!("Failed to create temp file at {:?}", temp_path));
            shard_paths.push(temp_path);
            shard_writers.push(HashingFileWriter::new(temp_file));
        }
        let rs_encoder = super::reed_solomon::RSEnoder::new();
        rs_encoder.encode_reader_writers(from, &mut shard_writers);

        for mut hashing_file_writer in shard_writers.drain(..) {
            hashing_file_writer.flush().expect("Error flushing encoded shard file");
            shard_hashes.push(hashing_file_writer.finalize_hash());
        }
    }

    /// Checkout a single "blob"
    ///
    /// Decode shards, decrypt, decompress, and copy output to sync folder.
    pub fn checkout(
        &mut self,
        shard_hashes: Vec<String>,
        size_paths: Vec<FileSizePaths>,
        key: &Crypto,
        file_hashes: &mut MapHashPaths,
    ) {
        use crate::util::copy_file_section;
        let sync_path = PathBuf::from(&(self.account_path.parent().unwrap().parent().unwrap()));
        let total_size: u64 = size_paths.iter().map(|x| x.size).sum();
        let random_string = size_paths[0].hash.clone();
        let temp_folder = Path::new(&self.account_path).join("temp");
        create_dir_all(&temp_folder).unwrap();
        let mut temp_file = Shards::temp_io_file(&self.account_path, &(random_string.clone() + "_temp"));
        let mut temp_decoded = Shards::temp_io_file(&self.account_path, &(random_string.clone() + "_decoded"));
        let mut decoded = false;
        let mut offset_from_start = 0;
        let mut sp_idx = 0;
        for sp in size_paths.clone().drain(..) {
            if let Some((_, mut old_paths)) = file_hashes.remove(&sp.hash) {
                // File with given hash already exists in sync folder so no need to decrypt, decompress.
                let one_old_path = old_paths[0].clone();
                let mut new_paths_map: HashSet<PathBuf> = sp.paths.clone().drain(..).collect();
                let mut not_in_checkout: Vec<PathBuf> = Vec::new();
                for old_path in old_paths.drain(..) {
                    let old_path_relative = PathBuf::from(old_path.strip_prefix(&sync_path).unwrap());
                    if new_paths_map.contains(&old_path_relative) {
                        new_paths_map.remove(&old_path_relative);
                    } else {
                        not_in_checkout.push(old_path);
                    }
                }
                file_hashes.insert(sp.hash.clone(), (0_u64, not_in_checkout));
                if new_paths_map.len() != 0 {
                    let out_paths: Vec<PathBuf> = new_paths_map.drain().collect();
                    self.checkout_copy_to_outpaths(&one_old_path, &out_paths, &sp.hash);
                }
                offset_from_start += sp.size;
                continue;
            }
            if !decoded {
                // Only decode if we need too.  If all outpaths already exist in sync folder then
                // no need to decode.
                let thorough_verification = false;
                if let Err(e) =
                    self.checkout_decode(&shard_hashes, total_size, &mut temp_decoded.file, thorough_verification)
                {
                    warn!("Error decoding a blob!");
                    warn!("Error: {:?}", e);
                    warn!("shard_hashes: {:?}", shard_hashes);
                    warn!("Retrying with thorough verification");
                    let thorough_verification = true;
                    if let Err(e) =
                        self.checkout_decode(&shard_hashes, total_size, &mut temp_decoded.file, thorough_verification)
                    {
                        error!("Critical error decoding a blob!");
                        error!("Error: {:?}", e);
                        error!("shard_hashes: {:?}", shard_hashes);
                        error!("Failed to decode these paths: {:?}", size_paths);
                        return;
                    }
                }
                decoded = true;
            }

            let temp_out_filename = String::from(random_string.clone() + "_" + &sp_idx.to_string() + "_out");
            let temp_out_path = Path::new(&self.account_path).join("temp").join(temp_out_filename);
            let mut temp_out_file =
                new_io_file(&temp_out_path).expect(&format!("Failed to create temp file at {:?}", temp_out_path));
            // TODO this section copy is not needed if we decrypt with an offset
            if let Err(e) = copy_file_section(
                &mut temp_decoded.file,
                &mut temp_out_file,
                offset_from_start,
                0,
                sp.size,
            ) {
                error!("Error checking out files.\nError: {:?}", e);
                error!("Decrypted hash: {:?}\nFiles:\n{:?}", sp.hash, sp.paths);
                offset_from_start += sp.size;
                continue;
            }
            offset_from_start += sp.size;
            Shards::checkout_decrypt(key, &mut temp_out_file, &mut temp_file.file);
            Shards::checkout_decompress(&mut temp_file.file, &mut temp_out_file);
            let out_hash = hash_file(&temp_out_file);
            drop(temp_out_file);
            if sp.hash != out_hash {
                error!("Checkout failure.  Hash of decrypted file does not match.");
                error!("Expected:\n{}", sp.hash);
                error!("Actual:\n{}", out_hash);
                error!("Affected paths: \n{:?}", sp.paths);
                error!("Above paths will not be checked out");
                continue;
            }
            self.checkout_copy_to_outpaths(&temp_out_path, &sp.paths, &out_hash);
            sp_idx += 1;
        }
    }

    /// Decode one blob and re-encode it.
    ///
    /// Useful to recover some shards if any are missing.
    pub fn re_encode(&mut self, shard_hashes: &Vec<String>){
        // Blob size doesn't actually matter because we will be re-encoding it.
        let mut total_size = 0;
        for hash in shard_hashes{
            if self.exists(hash){
                total_size = self.get_size(hash);
            }
        }
        if total_size == 0 {
            error!("tried to re-encode shards, but not enough to decode");
            return;
        }
        total_size *= crate::tune::DATA_SHARDS as u64;
        let mut temp_file = Shards::temp_io_file(&self.account_path, &(shard_hashes[0].clone() + "_temp"));
        let result = self.checkout_decode(shard_hashes, total_size, &mut temp_file.file, true);
        if let Err(result) = result{
            error!("re-encoding decoding failed: {:?}", result);
            return;
        }

        let mut shard_paths: Vec<PathBuf> = Vec::new();
        let mut new_shard_hashes: Vec<ShardHash> = Vec::new();
        Shards::stage_encode(&self.account_path, &mut temp_file.file, &String::from("reencode"), &mut shard_paths, &mut new_shard_hashes);

        for idx in 0..shard_hashes.len(){
            if shard_hashes[idx] != new_shard_hashes[idx]{
                error!("Re-encoding failure.  New shard and old shard hashes do not match");
                error!("new: {:?}", new_shard_hashes[idx]);
                error!("old: {:?}", shard_hashes[idx]);
                return;
            }
        }

        for (idx, hash) in new_shard_hashes.iter().enumerate(){
            self.overwrite(&hash, &shard_paths[idx]);
        }
    }

    /// Checkout RS decoding step
    ///
    /// thorough_verification: If true then data of all shards will be read from disk and verified.
    ///                        Otherwise cached verification info may be used.
    fn checkout_decode(
        &mut self,
        shard_hashes: &Vec<String>,
        total_size: u64,
        file_out: &mut File,
        thorough_verification: bool,
    ) -> std::io::Result<()> {
        let rs_encoder = super::reed_solomon::RSEnoder::new();
        let mut shard_files: Vec<Option<File>> = Vec::new();
        for shard_hash in shard_hashes {
            if !self.all_chunks_received(&shard_hash) {
                shard_files.push(None);
                continue;
            }
            // TODO This circumvents the shard management kinda.  Eg. someone could delete this shard in
            // the mean time.  Possible to get file reference from shard, or lock the shard?
            self.flush(&shard_hash);
            if thorough_verification {
                // Removed cache and do a full verification of actual data to be extra sure shard is
                // not corrupt because one bad shard will ruin decoding.
                self.clear_verification_cache(&shard_hash);
            }
            if !self.verify_hash(&shard_hash) {
                warn!("Checkout with corrupt shard\nShard: {}", shard_hash);
                shard_files.push(None);
                continue;
            }
            let shard_path = Path::new(&self.account_path).join(String::from("store/") + &shard_hash);
            if let Ok(f) = File::open(shard_path) {
                shard_files.push(Some(f));
            } else {
                warn!("Could not open shard path for checkout.\nShard: {}", shard_hash);
                shard_files.push(None);
            }
        }
        rs_encoder.decode_file(&mut shard_files, file_out)?;
        file_out.set_len(total_size)?;
        file_out.seek(SeekFrom::Start(0))?;
        Ok(())
    }

    /// Checkout decryption step
    fn checkout_decrypt(key: &Crypto, from: &mut File, to: &mut File) {
        from.seek(SeekFrom::Start(0)).unwrap();
        to.seek(SeekFrom::Start(0)).unwrap();
        to.set_len(0).unwrap();
        key.decrypt_file(from, to);
        from.seek(SeekFrom::Start(0)).unwrap();
        from.set_len(0).unwrap(); // try to not actually write anything to disk
    }

    /// Checkout decompression step
    fn checkout_decompress(from: &mut File, to: &mut File) {
        from.seek(SeekFrom::Start(0)).unwrap();
        to.seek(SeekFrom::Start(0)).unwrap();
        to.set_len(0).unwrap();
        super::compress::Compress::decompress_file(from, to);
        to.seek(SeekFrom::Start(0)).unwrap();
        from.seek(SeekFrom::Start(0)).unwrap();
        from.set_len(0).unwrap(); // try to not actually write anything to disk
    }

    /// Copy/Move reconstructed blob to output path(s)
    ///
    /// If the output path already exists then the old path will be renamed with _old suffix.
    fn checkout_copy_to_outpaths(&self, from_path: &Path, out_paths: &Vec<PathBuf>, hash: &Hash) {
        let out_paths_len = out_paths.len();
        let sync_path = self.account_path.parent().unwrap().parent().unwrap();
        for (idx, p) in out_paths.iter().enumerate() {
            let out_path_absolute = Path::new(sync_path).join(p);
            let _ = create_dir_all(out_path_absolute.parent().unwrap());
            // rename old file if we would overwrite it
            if out_path_absolute.exists() {
                let parent = out_path_absolute.parent().unwrap();
                let mut idx = 1;
                // keep adding number to end if renaming already exists
                loop {
                    let ext = out_path_absolute.extension().unwrap().to_str().unwrap();
                    let stem = out_path_absolute.file_stem().unwrap().to_str().unwrap();
                    let old = parent.join(String::new() + stem + "_old" + &idx.to_string() + "." + ext);
                    if old.exists() {
                        idx += 1;
                        continue;
                    }
                    if let Err(e) = std::fs::rename(&out_path_absolute, &old) {
                        error!("Error renaming conflicting checkout file {:?}", out_path_absolute);
                        error!("Error: {:?}", e);
                    }
                    break;
                }
            }
            if idx == out_paths_len - 1 {
                // Last file will not be copied, but moved.  This case is hit a lot when no
                // duplicates exist
                if let Err(e) = std::fs::rename(from_path, &out_path_absolute) {
                    error!("Failed to rename decoded file {:?}", out_path_absolute);
                    error!("Decoded hash: {:?}.\nError: {:?}", hash, e);
                }
            } else {
                if let Err(e) = std::fs::copy(from_path, &out_path_absolute) {
                    error!("Failed to copy decoded file {:?}", out_path_absolute);
                    error!("Decoded hash: {:?}.\nError: {:?}", hash, e);
                }
            }
        }
    }

    /// Helper to create a temporary file
    ///
    /// Caller is responsible to cleanup
    fn temp_io_file(account_path: &Path, name: &str) -> TempFile {
        let path = Path::new(account_path).join("temp").join(name);
        let file = new_io_file(&path).expect(&format!("Failed to create temp file at {:?}", path));
        TempFile { file, path }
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
            shard.save_chunk(chunk.shard_size, &chunk.data, chunk.chunk_idx);
        }
    }

    /// Overwrite a shard with an existing file.
    ///
    /// Moves the existing file.
    fn overwrite(&mut self, hash: &ShardHash, from: &Path){
        self.delete(&hash);
        let store_path = Path::new(&self.account_path).join("store/").join(hash.clone());
        std::fs::rename(from, &store_path).expect(&format!(
                "Failed to move shard file.  From {:?} \nTo: {:?}",
                from, store_path
                ));
        self.init_shard(0, hash.clone());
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
    pub fn is_chunk_received(&mut self, hash: &ShardHash, chunk_idx: u64) -> bool {
        self.flush_all_if_too_many_files();
        match self.shards.write().unwrap().get_mut(hash) {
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

    /// Has the contents of this shard already been verified before
    ///
    /// Can be slightly faster than calling verify_hash directly because this only uses a read lock
    pub fn is_hash_verified(&self, hash: &ShardHash) -> bool {
        match self.shards.read().unwrap().get(hash) {
            Some(s) => s.is_hash_verified(),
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

    fn clear_verification_cache(&mut self, hash: &ShardHash) {
        self.flush_all_if_too_many_files();
        if let Some(s) = self.shards.write().unwrap().get_mut(hash) {
            s.clear_verification_cache();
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
            }
            None => (0, -1),
        }
    }

    /// Get one chunk of data from the shard
    ///
    /// Return size of chunk, and size of whole shard
    /// Return 0 on error
    pub fn get_chunk(&mut self, hash: &ShardHash, chunk_idx: u64, buf: &mut [u8]) -> (u64, u64) {
        self.flush_all_if_too_many_files();
        if let Some(shard) = self.shards.write().unwrap().get_mut(hash) {
            let size = shard.get_chunk(chunk_idx, buf);
            if size == 0 {
                return (0, 0);
            }
            let shard_size = shard.get_size();
            return (size as u64, shard_size);
        }
        return (0, 0);
    }

    /// If too many shards have files open WSL gets angry
    ///
    /// Close all shards if too many are open.
    /// An LRU cache is probably a lot smarter here, but also quite a lot more complex.
    /// Current strategy doesn't seem to impact benchmarks.
    fn flush_all_if_too_many_files(&mut self) {
        let num_files_open = self
            .shards
            .read()
            .unwrap()
            .iter()
            .filter(|(_k, shard)| shard.is_open())
            .count();
        if num_files_open > 100 {
            self.flush_all();
        }
    }
}

/// Temporary file that closes and deletes itself when going out of scope
struct TempFile {
    pub file: File,
    pub path: PathBuf,
}

impl Drop for TempFile {
    fn drop(&mut self) {
        let _ = self.file.set_len(0);
        let path = self.path.clone();
        drop(self);
        if path.exists() {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// Read wrapper over compression and encryption for staging
///
/// Done together to avoid any disk IO.
/// Reads data from several input paths.  Output stream is compress, encrypted, concatenated.
struct CompressionEncryptionReader<'a> {
    in_paths: Vec<PathBuf>,
    key: &'a Crypto,
    encrypt_reader: crate::crypto::EncryptReader<'a, super::compress::CompressReader>,
    sizes: Vec<usize>,
}

impl<'a> CompressionEncryptionReader<'a> {
    pub fn new(mut in_paths: Vec<PathBuf>, key: &'a Crypto) -> CompressionEncryptionReader<'a> {
        in_paths.reverse(); // reversed so we can just pop while iterating
        let compress_reader = super::compress::CompressReader::new(&in_paths.pop().unwrap());
        let encrypt_reader = crate::crypto::EncryptReader::new(key, compress_reader);
        let mut sizes = Vec::new();
        sizes.push(0_usize);
        CompressionEncryptionReader {
            in_paths,
            key,
            encrypt_reader,
            sizes,
        }
    }

    fn read_next_path(&mut self) {
        let compress_reader = super::compress::CompressReader::new(&self.in_paths.pop().unwrap());
        self.encrypt_reader = crate::crypto::EncryptReader::new(&self.key, compress_reader);
        self.sizes.push(0);
    }

    /// Sizes of all encrypted input paths recorded during reading
    pub fn take_sizes(self) -> Vec<usize> {
        self.sizes
    }
}

impl std::io::Read for CompressionEncryptionReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        loop {
            match self.encrypt_reader.read(buf) {
                Ok(size) => {
                    if size == 0 && self.in_paths.len() > 0 {
                        self.read_next_path();
                        continue;
                    }
                    let last_size = self.sizes.len() - 1;
                    self.sizes[last_size] += size;
                    return Ok(size); // finished reading all in_paths
                }
                Err(e) => {
                    error!("Error reading compression/encryption: {}", e);
                }
            }
            return Ok(0);
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::util::*;
    use log::info;
    use std::error::Error;
    use std::fs::*;
    use std::result::Result;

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
            //write_random_file(&p_in, 10.0);  // DBG
            write_random_file(&p_in, 1.0);
            create_dir_all(&p_in_compare.parent().unwrap()).unwrap();
            copy(&p_in, &p_in_compare).unwrap();
            let key = Crypto::new("hunter2");

            Fixture {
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
            let mut out_paths: Vec<PathBuf> = Vec::new();
            out_paths.push(PathBuf::from("test.txt"));
            let hash = hash_file(&File::open(&self.p_in).unwrap());
            remove_file(&self.p_in).unwrap();

            let mut size_paths: Vec<FileSizePaths> = Vec::new();
            size_paths.push(FileSizePaths {
                size: f_size as u64,
                hash: hash.clone(),
                paths: out_paths,
            });
            let mut file_hashes: HashMap<Hash, (u64, Vec<PathBuf>)> = HashMap::new();
            self.shards
                .checkout(shard_hashes, size_paths, &self.key, &mut file_hashes);

            self.shards.flush_all();
            tree_compare(self.p_in.parent().unwrap(), self.p_in_compare.parent().unwrap());
        }
    }

    #[test]
    fn stage_checkout_normal() -> Result<(), Box<dyn Error>> {
        init_logger();
        let mut base = Fixture::new("stage_checkout_normal");
        let mut in_paths: Vec<PathBuf> = Vec::new();
        in_paths.push(base.p_in.clone());
        let (f_sizes, shard_hashes) = base.shards.stage(&in_paths, &base.key, 0);
        base.checkout_compare(f_sizes[0], shard_hashes);
        let p = base.p.clone();
        drop(base);
        remove_dir_all(&p).unwrap();
        Ok(())
    }

    // Make sure shards hashes are deterministic.
    // Hash same file two times and compare.
    #[test]
    fn stage_deterministic_hash() -> Result<(), Box<dyn Error>> {
        init_logger();
        let mut base = Fixture::new("stage_deterministic_hash");
        let mut in_paths: Vec<PathBuf> = Vec::new();
        in_paths.push(base.p_in.clone());

        let f_sizes1;
        let shard_hashes1;
        {
            let (f_sizes, shard_hashes) = base.shards.stage(&in_paths, &base.key, 0);
            f_sizes1 = f_sizes.clone();
            shard_hashes1 = shard_hashes.clone();
            base.checkout_compare(f_sizes[0], shard_hashes);
        }

        let f_sizes2;
        let shard_hashes2;
        {
            let (f_sizes, shard_hashes) = base.shards.stage(&in_paths, &base.key, 0);
            f_sizes2 = f_sizes.clone();
            shard_hashes2 = shard_hashes.clone();
            base.checkout_compare(f_sizes[0], shard_hashes);
        }

        assert_eq!(f_sizes1, f_sizes2);
        assert_eq!(shard_hashes1, shard_hashes2);

        let p = base.p.clone();
        drop(base);
        remove_dir_all(&p).unwrap();
        Ok(())
    }

    #[test]
    fn stage_checkout_missing_shard() -> Result<(), Box<dyn Error>> {
        init_logger();
        let mut base = Fixture::new("stage_checkout_missing_shard");
        let mut in_paths: Vec<PathBuf> = Vec::new();
        in_paths.push(base.p_in.clone());
        let (f_sizes, mut shard_hashes) = base.shards.stage(&in_paths, &base.key, 0);

        // incorrect shard hash that doesn't exist
        shard_hashes[0] = String::from("1234");

        base.checkout_compare(f_sizes[0], shard_hashes);
        let p = base.p.clone();
        drop(base);
        remove_dir_all(&p).unwrap();
        Ok(())
    }

    #[test]
    fn stage_checkout_corrupt_shard() -> Result<(), Box<dyn Error>> {
        init_logger();
        let mut base = Fixture::new("stage_checkout_corrupt_shard");
        let mut in_paths: Vec<PathBuf> = Vec::new();
        in_paths.push(base.p_in.clone());
        let (f_sizes, shard_hashes) = base.shards.stage(&in_paths, &base.key, 0);

        // write incorrect contents to shard
        base.shards.flush_all();
        let p_shard = Path::new(&base.p_account).join("store").join(&shard_hashes[0]);
        info!("{:?}", &p_shard);
        write(p_shard, "incorrect_contents_oasdsdkjf").unwrap();

        base.checkout_compare(f_sizes[0], shard_hashes);
        let p = base.p.clone();
        drop(base);
        remove_dir_all(&p).unwrap();
        Ok(())
    }

    /// Stage and checkout multiple files combined into one blob
    #[test]
    fn stage_checkout_multi_file() -> Result<(), Box<dyn Error>> {
        init_logger();
        let mut base = Fixture::new("stage_checkout_multi_file");
        let mut in_paths: Vec<PathBuf> = Vec::new();
        in_paths.push(base.p_in.clone());
        let p_in2 = Path::new(&base.p).join("sync/test2.txt");
        write_random_file(&p_in2, 1.0);
        let p_in_compare2 = Path::new(&base.p).join("compare/test2.txt");
        copy(&p_in2, &p_in_compare2).unwrap();
        in_paths.push(p_in2.clone());

        let (f_sizes, shard_hashes) = base.shards.stage(&in_paths, &base.key, 0);

        let mut size_paths: Vec<FileSizePaths> = Vec::new();
        {
            let mut paths: Vec<PathBuf> = Vec::new();
            paths.push(PathBuf::from("test.txt"));
            let hash = hash_file(&File::open(&base.p_in).unwrap());
            size_paths.push(FileSizePaths {
                size: f_sizes[0] as u64,
                hash,
                paths,
            });
        }
        {
            let mut paths: Vec<PathBuf> = Vec::new();
            paths.push(PathBuf::from("test2.txt"));
            let hash = hash_file(&File::open(&p_in2).unwrap());
            size_paths.push(FileSizePaths {
                size: f_sizes[1] as u64,
                hash,
                paths,
            });
        }
        remove_file(&base.p_in).unwrap();
        remove_file(&p_in2).unwrap();

        let mut file_hashes: HashMap<Hash, (u64, Vec<PathBuf>)> = HashMap::new();
        base.shards
            .checkout(shard_hashes, size_paths, &base.key, &mut file_hashes);
        base.shards.flush_all();
        tree_compare(base.p_in.parent().unwrap(), base.p_in_compare.parent().unwrap());

        let p = base.p.clone();
        drop(base);
        remove_dir_all(&p).unwrap();
        Ok(())
    }
}
