use data_encoding::BASE32_NOPAD;
use log::error;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use blake2::Blake2b;
use std::convert::TryInto;
use std::fs::{create_dir_all, read_dir, write, File};
use std::io::{BufReader, Error, ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};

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
            let msg = format!(
                "Could not encode object to json format.\nPath: {:?}.\nError: {:?}",
                path, e
            );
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

/// Compute a sha256 digest of a file
///
/// Very low RAM usage because file is streamed
pub fn sha256_file1(file: &File) -> String {
    let mut input = BufReader::new(file);
    let mut hasher = Sha256::new();
    let mut buf = [0_u8; 1024];
    loop {
        let bytes_read = input.read(&mut buf).unwrap();
        if bytes_read == 0 {
            break;
        }
        hasher.update(&buf[0..bytes_read]);
    }
    let result_arr: [u8; 32] = hasher.finalize().try_into().expect("Could not compute file hash");
    BASE32_NOPAD.encode(&result_arr)
}

/// Compute a sha256 digest of a file
///
/// Very low RAM usage because file is streamed
pub fn sha256_file(file: &File) -> String {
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

pub fn sha256_hash1(data: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(data);
    let result_arr: [u8; 32] = hasher.finalize().try_into().expect("Could not compute file hash");
    BASE32_NOPAD.encode(&result_arr)
}

pub fn sha256_hash(data: &[u8]) -> String {
    let mut hasher = Blake2b::new();
    hasher.update(data);
    let result_arr = hasher.finalize();
    BASE32_NOPAD.encode(&result_arr[..])
}

pub fn sha256_strings1(strs: &Vec<String>) -> String {
    let mut hasher = Sha256::new();
    for s in strs {
        hasher.update(s);
    }
    let result_arr: [u8; 32] = hasher.finalize().try_into().expect("Could not compute file hash");
    BASE32_NOPAD.encode(&result_arr)
}

pub fn sha256_strings(strs: &Vec<String>) -> String {
    let mut hasher = Blake2b::new();
    for s in strs {
        hasher.update(s);
    }
    let result_arr = hasher.finalize();
    BASE32_NOPAD.encode(&result_arr[..])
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

/// Compare folders and files between two paths
///
/// Ignores .sib folder
pub fn tree_compare<P: AsRef<Path>>(path1: P, path2: P) {
    use walkdir::WalkDir;
    let all_file_paths = |path: P| -> Vec<String> {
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
                sha256_file(&file)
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
        let mut out = Vec::<String>::new();
        out.extend(names);
        out.extend(hashes);
        out
    };
    assert_eq!(all_file_paths(path1), all_file_paths(path2));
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

pub fn write_random_file<P: AsRef<Path>>(path: P, kilo_bytes: f32) {
    let p = std::env::current_dir().unwrap();
    let mut p = PathBuf::from(p);
    p.push(path);
    let _ = create_dir_all(p.parent().unwrap());
    write(p, random_string(kilo_bytes)).unwrap();
}

/// Setup logger with given log level
///
/// Log level is configured by env var RUST_LOG
/// Eg. $ RUST_LOG=info ./sib -s
/// Eg. $ RUST_LOG=debug cargo test
pub fn setup_logger(level: log::LevelFilter) {
    let logger = env_logger::Builder::new()
        .filter(None, level)
        .parse_env("RUST_LOG")
        .build();
    // Fails if async_log is already running
    let _ = async_log::Logger::wrap(logger, || 0) // should capture thread id instead of 0
        .start(log::LevelFilter::Trace);
}

/// Setup logger
///
/// Log level is configured by env var RUST_LOG
/// Eg. $ RUST_LOG=info ./sib -s
/// Eg. $ RUST_LOG=debug cargo test
pub fn init_logger() {
    let logger = env_logger::Builder::new().parse_env("RUST_LOG").build();
    let _ = async_log::Logger::wrap(logger, || 0) // should capture thread id instead of 0
        .start(log::LevelFilter::Trace);
}

pub type ShardHash = String; // hash of a shard
pub type AccountKey = String; // public key for an account
pub type PeerKey = String; // public key for a peer

// Global mutable ports
//
// Ensures ports aren't reused between tests.  Should fetch_add with more than 10 because peer
// discovery uses current_port+10
pub static TEST_PORT: std::sync::atomic::AtomicU16 = std::sync::atomic::AtomicU16::new(20000);
// Integration tests are run in separate process, so need separate port counter
pub static TEST_PORT_INTEGRATION: std::sync::atomic::AtomicU16 = std::sync::atomic::AtomicU16::new(40000);
