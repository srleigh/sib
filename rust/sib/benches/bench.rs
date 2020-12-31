use criterion::*;
use sib;
use sib::swarm::*;
use sib::util::*;
use std::fs::*;

fn create_destroy(c: &mut Criterion) {
    let mut group = c.benchmark_group("create_destroy");
    group.sample_size(10);
    group.bench_function("create_destroy", |b| {
        b.iter(|| {
            let mut swarm = Swarm::new("create_destroy", 8, 7240);
            let large_string = random_string(1.0);
            write("./create_destroy/sync0/test.txt", large_string).unwrap();
            swarm.peers[0].cycle();
        })
    });
    group.finish();
}

fn stage(c: &mut Criterion) {
    let mut swarm = Swarm::new("bench_stage", 8, 7270);
    let large_string = random_string(1.0);
    write("./bench_stage/sync0/test.txt", large_string).unwrap();

    let mut group = c.benchmark_group("stage");
    group.throughput(Throughput::Bytes(1000));
    group.sample_size(10);
    group.bench_function("stage", |b| {
        b.iter(|| {
            swarm.peers[0].process_upload();
        })
    });
    group.finish();
}

fn upload(c: &mut Criterion) {
    let mut swarm = Swarm::new("bench_upload", 8, 7250);
    let large_string = random_string(500.0);
    write("./bench_upload/sync0/test.txt", large_string).unwrap();

    let mut group = c.benchmark_group("upload");
    group.throughput(Throughput::Bytes(100_000));
    group.sample_size(10);
    group.bench_function("upload", |b| {
        b.iter(|| {
            swarm.peers[0].process_upload();
            swarm.cycle(5000);
        })
    });
    group.finish();
}

fn download(c: &mut Criterion) {
    let mut swarm = Swarm::new("bench_download", 8, 7260);
    let large_string = random_string(1000.0);
    write("./bench_download/sync0/test.txt", large_string).unwrap();
    swarm.peers[0].process_upload();
    swarm.cycle(10000);

    let mut group = c.benchmark_group("download");
    group.throughput(Throughput::Bytes(1_000_000));
    group.sample_size(10);
    group.bench_function("download", |b| {
        b.iter(|| {
            swarm.peers[2].process_download();
            loop{
                for pnum in 0..8{
                    if swarm.peers[pnum].cycle() == sib::peer::CycleEvent::DownloadFinished{
                        return;
                    }
                }
            }
            //tree_compare("./bench_upload_download/sync0", "./bench_upload_download/sync2");
        })
    });
    group.finish();
}

criterion_group!(benches, create_destroy, stage, upload, download);
criterion_main!(benches);
