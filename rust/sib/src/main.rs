
#[macro_use(shards)]
extern crate reed_solomon_erasure;

mod chunker;
use chunker::Chunker;
mod reed_solomon;
use reed_solomon::RSEnoder;
mod blob;


fn main() {
    let _c = Chunker::new(1);
    let _rs = RSEnoder::new();
    println!("Hello, world!");
}
