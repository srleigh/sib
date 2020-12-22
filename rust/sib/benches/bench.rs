use criterion::*;
use sib;
use sib::swarm::*;
use sib::util::*;
use std::fs::*;

fn create_destroy(c: &mut Criterion) {
    c.bench_function("create_destroy", |b| {
        b.iter(|| {
            let mut swarm = Swarm::new("create_destroy", 8, 7240);
            let large_string = random_string(1.0);
            write("./create_destroy/sync0/test.txt", large_string).unwrap();
            swarm.peers[0].cycle();
        })
    });
}

fn upload(c: &mut Criterion) {
    let mut group = c.benchmark_group("upload");
    group.throughput(Throughput::Bytes(1000));
    group.bench_function("upload", |b| {
        b.iter(|| {
            let mut swarm = Swarm::new("bench_upload", 8, 7250);
            let large_string = random_string(1.0);
            write("./bench_upload/sync0/test.txt", large_string).unwrap();
            swarm.peers[0].process_upload();
        })
    });
    group.finish();
}

fn upload_download(c: &mut Criterion) {
    let mut group = c.benchmark_group("upload_download");
    group.throughput(Throughput::Bytes(1000));
    group.bench_function("upload_download", |b| {
        b.iter(|| {
            let mut swarm = Swarm::new("bench_upload_download", 8, 7260);
            let large_string = random_string(1.0);
            write("./bench_upload_download/sync0/test.txt", large_string).unwrap();
            swarm.peers[0].process_upload();
            swarm.cycle(500);
            swarm.peers[2].process_download();
            swarm.cycle(500);
            tree_compare("./bench_upload_download/sync0", "./bench_upload_download/sync2");
        })
    });
    group.finish();
}

criterion_group!(benches, create_destroy, upload, upload_download);
criterion_main!(benches);
