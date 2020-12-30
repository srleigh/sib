Generate flamegraph eg.
$ sudo sysctl -w kernel.perf_event_paranoid=1
$ cargo flamegraph --bench bench -- --bench --sample-size=3000 download

#### Todo
 A
[ ] Fix broadcast
 B
[ ] clean command cleans all peers
[ ] chunk file actually write
[ ] encrypt (rust crate: snow)
[ ] compress
[ ] multiple peers store same shards
[ ] move socket recv_form to separate thread.  System call is really really slow
[ ] Quic protocol encryption
[ ] use irc channel as STUN server
 C
[ ] integration tests
[ ] accounts
[ ] relay
[ ] hole punch
[ ] rebalance shards on peer change
[ ] gui
[ ] small files are really inefficient
[ ] update program automatically
[ ] give user estimation on likelihood of total file loss
[ ] write log to circular file
[ ] split file tree in to list of shards and encrypt the rest
[ ] ipv6
[ ] show progress info (eg. upload/download)

#### Done
[x] Quic protocol (rust create: quiche)
    [x] congestion control
[x] Fix cli. Should use quic
[x] reconstruct from missing shards
[x] broadcast to discover local peers
[x] command to add/change/update peer info
