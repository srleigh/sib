use bkt;
use bkt::crypto::*;
use bkt::payloads::*;
use bkt::swarm::*;
use bkt::tune::*;
use bkt::util::*;
use criterion::*;
use std::fs::*;
use std::net::*;
use std::time::*;

fn default_account() -> String {
    Crypto::new("hunter2").pub_hex()
}

fn default_crypto() -> Crypto {
    Crypto::new("hunter2")
}

/// Measure how long it takes to simply start and stop some peers
fn create_destroy(c: &mut Criterion) {
    init_logger();
    let mut group = c.benchmark_group("create_destroy");
    let twenty_sec = Duration::new(20, 0);
    group.measurement_time(twenty_sec);
    group.sampling_mode(SamplingMode::Flat);
    group.sample_size(10);
    group.bench_function("bench", |b| {
        b.iter(|| {
            let mut swarm = Swarm::new("create_destroy", 8);
            let large_string = random_string(1.0);
            write("./create_destroy/sync0/test.txt", large_string).unwrap();
            let mut packet_buffer = [0_u8; PACKET_BUFFER_LEN];
            swarm.peers[0].cycle(&mut packet_buffer);
        })
    });
    group.finish();
}

fn stage(c: &mut Criterion) {
    init_logger();
    let mut group = c.benchmark_group("stage");
    group.throughput(Throughput::Bytes(1024 * 10 * 1024));
    let twenty_sec = Duration::new(20, 0);
    group.measurement_time(twenty_sec);
    group.sampling_mode(SamplingMode::Flat);
    group.sample_size(10);

    let mut swarm = Swarm::new("bench_stage", 8);
    let large_string = random_string(1024.0 * 10.0);
    write("./bench_stage/sync0/test.txt", large_string).unwrap();
    let key = default_crypto();
    let mut nonce = 10_u64;
    group.bench_function("bench", |b| {
        b.iter(|| {
            let mut upload = Upload {
                account: key.pub_hex().clone(),
                signature: Vec::new(),
                nonce,
            };
            upload.sign(&key);
            nonce += 10;
            swarm.peers[0].process_upload(upload);
            swarm.cycle_until_staging_done();
        })
    });
    group.finish();
}

fn upload_two_peers_many_files(c: &mut Criterion) {
    init_logger();
    let name = String::from("upload_two_peers_many_files");
    let num_peers = 2;
    let measure_upload = true;
    let measure_download = false;
    let num_files = 50;
    let kilo_bytes = 10 * 1024;
    transfer_parameterized(
        c,
        &name,
        num_peers,
        measure_upload,
        measure_download,
        num_files,
        kilo_bytes,
    );
}

fn download_two_peers_many_files(c: &mut Criterion) {
    init_logger();
    let name = String::from("download_two_peers_many_files");
    let num_peers = 2;
    let measure_upload = false;
    let measure_download = true;
    let num_files = 50;
    let kilo_bytes = 10 * 1024;
    transfer_parameterized(
        c,
        &name,
        num_peers,
        measure_upload,
        measure_download,
        num_files,
        kilo_bytes,
    );
}

/// Download one 4GB file (so OS can't cache temp files in RAM)
fn download_huge(c: &mut Criterion) {
    init_logger();
    let name = String::from("download_huge");
    let num_peers = 2;
    let measure_upload = false;
    let measure_download = true;
    let num_files = 1;
    let kilo_bytes = 4 * 1024 * 1024;
    transfer_parameterized(
        c,
        &name,
        num_peers,
        measure_upload,
        measure_download,
        num_files,
        kilo_bytes,
    );
}

/// Download one 4GB file (so OS can't cache temp files in RAM)
fn upload_huge(c: &mut Criterion) {
    init_logger();
    let name = String::from("upload_huge");
    let num_peers = 2;
    let measure_upload = true;
    let measure_download = false;
    let num_files = 1;
    let kilo_bytes = 4 * 1024 * 1024;
    transfer_parameterized(
        c,
        &name,
        num_peers,
        measure_upload,
        measure_download,
        num_files,
        kilo_bytes,
    );
}

fn download_basic(c: &mut Criterion) {
    init_logger();
    let name = String::from("download_basic");
    let num_peers = 8;
    let measure_upload = false;
    let measure_download = true;
    let num_files = 1;
    let kilo_bytes = 1024;
    transfer_parameterized(
        c,
        &name,
        num_peers,
        measure_upload,
        measure_download,
        num_files,
        kilo_bytes,
    );
}

/// Parametrized benchmark helper
fn transfer_parameterized(
    c: &mut Criterion,
    name: &String,
    num_peers: u8,
    measure_upload: bool,
    measure_download: bool,
    num_files: i32,
    kilo_bytes: u64,
) {
    let mut group = c.benchmark_group(String::from("group_") + &name);
    group.throughput(Throughput::Bytes(num_files as u64 * kilo_bytes * 1024));
    let twenty_sec = Duration::new(20, 0);
    group.measurement_time(twenty_sec);
    group.sampling_mode(SamplingMode::Flat);
    group.sample_size(10);
    let account = default_account();
    let key = default_crypto();
    let mut swarm = Swarm::new(&(String::from("bench_") + &name), num_peers);
    for i in 0..num_files {
        write_random_file_fast(
            String::from("./bench_") + &name + "/sync0/test" + &i.to_string() + ".txt",
            kilo_bytes as i32,
        );
    }
    let mut nonce = 10_u64;
    if !measure_upload {
        let mut upload = Upload {
            account: key.pub_hex().clone(),
            signature: Vec::new(),
            nonce,
        };
        nonce += 10;
        upload.sign(&key);
        swarm.peers[0].process_upload(upload);
        swarm.cycle_until_verify(account.clone());
    }
    let mut packet_buffer = [0_u8; PACKET_BUFFER_LEN];
    group.bench_function(name, |b| {
        b.iter(|| {
            if measure_upload {
                let mut upload = Upload {
                    account: key.pub_hex().clone(),
                    signature: Vec::new(),
                    nonce,
                };
                nonce += 10;
                upload.sign(&key);
                swarm.peers[0].process_upload(upload);
                swarm.cycle_until_verify(account.clone());
            }
            if measure_download {
                let arbitrary_socket = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 10101);
                let partial_folder = String::new();
                let payload = Download::Init(account.clone(), partial_folder);
                swarm.peers[1].process_download(payload, arbitrary_socket, &mut packet_buffer);
                swarm.cycle_until_download();
            }
            //tree_compare("./bench_upload_download/sync0", "./bench_upload_download/sync2");
        })
    });
    drop(swarm);
    group.finish();
}

criterion_group!(
    benches,
    create_destroy,
    stage,
    download_basic,
    download_huge,
    download_two_peers_many_files,
    upload_two_peers_many_files,
    upload_huge,
);
criterion_main!(benches);
