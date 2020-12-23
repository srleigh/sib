use sib::peer::Peer;
use clap::App;
use sib::cli::Cli;

fn main() {
    let matches = App::new("sib")
        .version("0.1.0")
        .author("author: me")
        .about("Does awesome things")
        .arg("-s, --server 'Start server'")
        .arg("-n, --number 'Peer number'")
        .arg("-p, --port=[PORT] 'Server port'")
        .arg("-e, --exit 'Exit command'")
        .arg("-u, --upload 'Upload command'")
        .arg("-d, --download 'Download command'")
        .arg("-v, --verify 'Verify command'")
        .arg("-c, --clean 'Clean command'")
        .arg("-n, --notify 'Ping command'")
        .get_matches();

    println!("{:?}", matches);

    if matches.is_present("exit") {
        println!("exit");
        let cli = Cli::new();
        let port :u16 = matches.value_of_t("port").unwrap_or_else(|e| e.exit());
        cli.exit(port);
    }

    let cwd = std::env::current_dir().unwrap();
    let mut peer = Peer::new_default_test(&cwd, 0, 2, 8090);
    peer.cycle();
    println!("Hello, world!");
}
