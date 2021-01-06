use criterion::*;
use sib;
use sib::swarm::*;
use sib::util::*;
use std::fs::*;
use std::time::*;
//use log::*;

/// Measure how long it takes to simply start and stop some peers
fn create_destroy(c: &mut Criterion) {
    //setup_logger(LevelFilter::Info);
    let mut group = c.benchmark_group("create_destroy");
    let twenty_sec = Duration::new(20, 0);
    group.measurement_time(twenty_sec);
    group.sampling_mode(SamplingMode::Flat);
    group.sample_size(10);
    group.bench_function("bench", |b| {
        b.iter(|| {
            let mut swarm = Swarm::new("create_destroy", 8, 7200);
            let large_string = random_string(1.0);
            write("./create_destroy/sync0/test.txt", large_string).unwrap();
            swarm.peers[0].cycle();
        })
    });
    group.finish();
}

fn stage(c: &mut Criterion) {
    let mut group = c.benchmark_group("stage");
    group.throughput(Throughput::Bytes(1024*1024*10));
    let twenty_sec = Duration::new(20, 0);
    group.measurement_time(twenty_sec);
    group.sampling_mode(SamplingMode::Flat);
    group.sample_size(10);

    let mut swarm = Swarm::new("bench_stage", 8, 7210);
    let large_string = random_string(1024.0*10.0);
    write("./bench_stage/sync0/test.txt", large_string).unwrap();
    group.bench_function("bench", |b| {
        b.iter(|| {
            swarm.peers[0].process_upload();
            swarm.cycle_until_staging_done();
        })
    });
    group.finish();
}

fn upload_two_peers_many_files(c: &mut Criterion) {
    let name = String::from("upload_two_peers_many_files");
    let base_port = 7220;
    let num_peers = 2;
    let measure_upload = true;
    let measure_download = false;
    let num_files = 50;
    let kilo_bytes = 1024;
    transfer_parameterized(
        c,
        &name,
        base_port,
        num_peers,
        measure_upload,
        measure_download,
        num_files,
        kilo_bytes,
    );
}

fn download_two_peers_many_files(c: &mut Criterion) {
    let name = String::from("download_two_peers_many_files");
    let base_port = 7230;
    let num_peers = 2;
    let measure_upload = false;
    let measure_download = true;
    let num_files = 50;
    let kilo_bytes = 1024;
    transfer_parameterized(
        c,
        &name,
        base_port,
        num_peers,
        measure_upload,
        measure_download,
        num_files,
        kilo_bytes,
    );
}

/// Download 100MB
fn download_huge(c: &mut Criterion) {
    let name = String::from("download_huge");
    let base_port = 7240;
    let num_peers = 2;
    let measure_upload = false;
    let measure_download = true;
    let num_files = 1;
    let kilo_bytes = 100 * 1024;
    transfer_parameterized(
        c,
        &name,
        base_port,
        num_peers,
        measure_upload,
        measure_download,
        num_files,
        kilo_bytes,
    );
}

fn download_basic(c: &mut Criterion) {
    let name = String::from("download_basic");
    let base_port = 7250;
    let num_peers = 8;
    let measure_upload = false;
    let measure_download = true;
    let num_files = 1;
    let kilo_bytes = 1024;
    transfer_parameterized(
        c,
        &name,
        base_port,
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
    base_port: u16,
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

    let mut swarm = Swarm::new(&(String::from("bench_") + &name), num_peers, base_port);
    for i in 0..num_files {
        write_random_file(
            String::from("./bench_") + &name + "/sync0/test" + &i.to_string() + ".txt",
            kilo_bytes as f32,
        );
    }
    if !measure_upload {
        swarm.peers[0].process_upload();
        swarm.cycle_until_verify();
    }
    group.bench_function(name, |b| {
        b.iter(|| {
            if measure_upload {
                swarm.peers[0].process_upload();
                swarm.cycle_until_verify();
            }
            if measure_download {
                swarm.peers[1].process_download();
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
    upload_two_peers_many_files
);
criterion_main!(benches);
