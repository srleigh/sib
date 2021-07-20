use blake2::{Blake2b, Digest};
use data_encoding::BASE32_NOPAD;
use log::error;
use serde::Serialize;
use std::collections::HashMap;
use std::fs::{create_dir_all, write, File, OpenOptions};
use std::io::{BufReader, Error, ErrorKind, Read, Seek, SeekFrom, Write};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};

pub type ShardHash = String;  // Hash of a shard
pub type AccountId = String;  // Public ID for an account (public key)
pub type PeerId = String;     // Public ID for a peer (public key)
pub type Hash = String;       // General hash

/// A hashmap where keys: file hash, paths: all files with that hash, u64: file size
pub type MapHashPaths = HashMap<Hash, (u64, Vec<PathBuf>)>;

/// Global mutable ports
///
/// Ensures ports aren't reused between tests.  Should fetch_add with more than 10 because peer
/// discovery uses current_port+10
pub static TEST_PORT: std::sync::atomic::AtomicU16 = std::sync::atomic::AtomicU16::new(20000);

/// Integration tests are run in separate process, so need separate port counter
pub static TEST_PORT_INTEGRATION: std::sync::atomic::AtomicU16 = std::sync::atomic::AtomicU16::new(40000);

pub struct Fraction<T> {
    pub num: T,
    pub den: T,
}

pub fn none_addr() -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(0, 0, 0, 0)), 0)
}

/// Create socket address from string
///
/// Eg. addr("127.0.0.1:123")
pub fn addr(a: &str) -> SocketAddr {
    a.parse().unwrap()
}

/// Write an object to json file
///
/// Any errors will be logged
pub fn write_to_json<Obj: Serialize>(obj: &Obj, path: &Path) -> std::io::Result<()> {
    let json_str = match serde_json::to_string_pretty(obj) {
        Ok(s) => s,
        Err(e) => {
            let msg = format!("Could not encode to json.\nPath: {:?}.\nError: {:?}", path, e);
            error!("{}", msg);
            return Err(Error::new(ErrorKind::InvalidInput, msg));
        }
    };
    let _ = create_dir_all(path.parent().unwrap());
    if let Err(e) = std::fs::write(&path, json_str) {
        error!("Could not write json file.\nPath: {:?}.\nError: {:?}", path, e);
        return Err(e);
    }
    Ok(())
}

/// Read an object from a json file
///
/// Any errors will be logged
pub fn read_from_json<Obj: serde::de::DeserializeOwned>(path: &Path) -> std::io::Result<Obj> {
    if !path.exists() {
        let msg = format!("Json deserialization path does not exist.\nPath: {:?}", path);
        error!("{}", msg);
        return Err(Error::new(ErrorKind::NotFound, msg));
    }
    let json_str = match std::fs::read_to_string(path.clone()) {
        Ok(s) => s,
        Err(e) => {
            let msg = format!("Could not read json file.\nPath: {:?}\nError: {:?}", path, e);
            error!("{}", msg);
            return Err(e);
        }
    };
    let obj: Obj = match serde_json::from_str(&json_str) {
        Ok(x) => x,
        Err(e) => {
            let msg = format!("Could not deserialized json file.\nPath: {:?}\nError: {:?}", path, e);
            error!("{}", msg);
            return Err(Error::new(ErrorKind::InvalidInput, msg));
        }
    };
    Ok(obj)
}

/// Create new file with both in and out permissions
pub fn new_io_file(path: &Path) -> std::io::Result<File> {
    OpenOptions::new().read(true).write(true).create(true).open(path)
}

/// Compute a cryptgraphic hash of a file
///
/// Very low RAM usage because file is streamed
/// Currently uses Blake2
pub fn hash_file(file: &File) -> String {
    let mut input = BufReader::new(file);
    let mut hasher = Blake2b::new();
    let mut buf = [0_u8; 1024];
    loop {
        let bytes_read = input.read(&mut buf).unwrap();
        if bytes_read == 0 {
            break;
        }
        hasher.update(&buf[0..bytes_read]);
    }
    let result_arr = hasher.finalize();
    BASE32_NOPAD.encode(&result_arr[..])
}

pub fn hash_slice(data: &[u8]) -> String {
    let mut hasher = Blake2b::new();
    hasher.update(data);
    let result_arr = hasher.finalize();
    BASE32_NOPAD.encode(&result_arr[..])
}

pub fn hash_strings(strs: &Vec<String>) -> String {
    let mut hasher = Blake2b::new();
    for s in strs {
        hasher.update(s);
    }
    let result_arr = hasher.finalize();
    BASE32_NOPAD.encode(&result_arr[..])
}

/// Compute hashes and sizes of all files in sync folder
///
/// Done in parallel
pub fn hash_size_all_files(path: &Path) -> MapHashPaths {
    use rayon::prelude::*;
    let sib_path = Path::new(path).join(".sib");
    let mut paths: Vec<PathBuf> = walkdir::WalkDir::new(path)
        .into_iter()
        .filter_map(Result::ok)
        .filter(|entry| !entry.path().is_dir())
        .filter(|entry| !entry.path().starts_with(&sib_path))
        .map(|entry| PathBuf::from(entry.path()))
        .collect();

    let path_hash_size: Vec<(PathBuf, String, u64)> = paths
        .par_drain(..)
        .filter_map(|p| match File::open(&p) {
            Ok(mut f) => {
                let hash = crate::util::hash_file(&f);
                let size = f.seek(SeekFrom::End(0)).unwrap();
                Some((p, hash, size))
            }
            Err(e) => {
                error!("Failed to read path while staging.  Skipping.");
                error!("Path: {:?}\nError: {:?}", p, e);
                None
            }
        })
        .collect();

    let mut file_hashes: MapHashPaths = HashMap::new();
    for (path, hash, size) in path_hash_size.iter().cloned() {
        if let Some((_size, paths)) = file_hashes.get_mut(&hash) {
            paths.push(path);
        } else {
            file_hashes.insert(hash, (size, vec![path; 1]));
        }
    }
    file_hashes
}

/// Convert and string to a vector of bool
///
/// Useful for shard configuration.
pub fn string_to_vec_bool(s: &str) -> Vec<bool> {
    s.chars()
        .into_iter()
        .map(|c| match c {
            '1' => true,
            '0' => false,
            _ => panic!("only use 1 or 0"),
        })
        .collect()
}

/// Or operation on two vec of bools
pub fn vec_bool_or(in_out_vec: &mut Vec<bool>, in_vec: &Vec<bool>) {
    for idx in 0..in_out_vec.len() {
        in_out_vec[idx] |= in_vec[idx];
    }
}

/// Compare folders and files between two paths
///
/// Ignores .sib folder
pub fn tree_compare<P: AsRef<Path>>(path1: P, path2: P) {
    use walkdir::WalkDir;
    // Return all file names with relative paths to given path.
    // Return all hashes of files.
    let all_files_hashes = |path: P| -> (Vec<String>, Vec<String>) {
        let mut sib_path = PathBuf::from(path.as_ref());
        sib_path.push(".sib");
        let paths: Vec<PathBuf> = WalkDir::new(&path)
            .into_iter()
            .filter_map(Result::ok)
            .filter(|x| !x.path().starts_with(&sib_path)) // ignore sib folder
            .map(|x| PathBuf::from(x.path()))
            .collect();
        let hashes: Vec<String> = paths
            .iter()
            .filter(|x| x.is_file())
            .map(|x| {
                let file = File::open(x).expect("Failed to read path while staging shard");
                hash_file(&file)
            })
            .collect();
        let names: Vec<String> = paths
            .into_iter()
            .map(|x| {
                String::from(
                    x.strip_prefix(&path)
                        .expect("Failed to find root source path")
                        .to_str()
                        .unwrap(),
                )
            })
            .collect();
        (names, hashes)
    };
    let (names1, hashes1) = all_files_hashes(path1);
    let (names2, hashes2) = all_files_hashes(path2);
    assert_eq!(names1, names2, "\nTree compare, files names not matching.");
    assert_eq!(hashes1, hashes2, "\n Tree compare, file contents not matching.");
}

/// Copy part of a file to another
pub fn copy_file_section(
    from: &mut File,
    to: &mut File,
    offset_from: u64,
    offset_to: u64,
    size: u64,
) -> std::io::Result<()> {
    from.seek(SeekFrom::Start(offset_from))?;
    to.seek(SeekFrom::Start(offset_to))?;
    let mut buf = [0_u8; 1024];
    let mut total_bytes_written = 0_u64;
    loop {
        let bytes_read = from.read(&mut buf)?;
        let bytes_to_write = std::cmp::min(size - total_bytes_written, bytes_read as u64) as usize;
        let bytes_written = to.write(&buf[0..bytes_to_write])?;
        if bytes_written != bytes_to_write {
            return Err(Error::new(ErrorKind::Other, "Could not write enough bytes to file"));
        }
        total_bytes_written += bytes_written as u64;
        if total_bytes_written == size {
            return Ok(());
        } else if bytes_read == 0 {
            return Err(Error::new(
                ErrorKind::Other,
                "Could not read enough bytes from source file",
            ));
        }
    }
}

/// Convert all paths to paths relative to a root path
pub fn relative_paths(paths: &Vec<PathBuf>, root: &Path) -> Vec<PathBuf> {
    paths
        .iter()
        .map(|p| PathBuf::from(p.strip_prefix(root).expect("Failed to find root source path")))
        .collect()
}

/// Create a string of random alphanumeric characters
///
/// 100 characters per line
pub fn random_string(kilo_bytes: f32) -> String {
    use rand::distributions::Alphanumeric;
    use rand::Rng;
    let mut large_string = String::new();
    let mut rng = rand::thread_rng();
    let bytes = (kilo_bytes * 1024.0) as u64;
    for i in 1..bytes {
        large_string.push_str(&String::from(char::from(rng.sample(Alphanumeric))));
        if i % 100 == 0 {
            large_string.push('\n');
        }
    }
    large_string
}

/// Write random data to file
pub fn write_random_file<P: AsRef<Path>>(path: P, kilo_bytes: f32) {
    let p = std::env::current_dir().unwrap();
    let mut p = PathBuf::from(p);
    p.push(path);
    let _ = create_dir_all(p.parent().unwrap());
    write(p, random_string(kilo_bytes)).unwrap();
}

/// Initialize logger
///
/// Log level is configured by env var RUST_LOG
/// Eg. $ RUST_LOG=info ./sib -s
/// Eg. $ RUST_LOG=debug cargo test
pub fn init_logger() {
    let logger = env_logger::Builder::new().parse_env("RUST_LOG").build();
    let _ = async_log::Logger::wrap(logger, || 0) // should capture thread id instead of 0
        .start(log::LevelFilter::Trace);
}

/// Manages a testing directory that cleans itself up when going out of scope
pub struct TestDir {
    pub path: PathBuf,
}

impl TestDir {
    pub fn new(path: &Path) -> TestDir {
        let t = TestDir{path: PathBuf::from(path)};
        t.reset();
        t
    }

    pub fn from_cur_dir(s: &str) -> TestDir {
        let curr_dir = std::env::current_dir().unwrap();
        let p = curr_dir.join(s);
        TestDir::new(&p)
    }

    pub fn reset(&self) {
        let _ = std::fs::remove_dir_all(&self.path);
        create_dir_all(&self.path).unwrap();
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.path).unwrap();
    }
}
