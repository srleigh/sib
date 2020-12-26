Generate flamegraph eg.
$ cargo flamegraph --bench bench -- --bench --sample-size=3000 download

#### Todo
 A
[ ] reconstruct from missing shards
 B
[ ] clean command cleans all peers
[ ] chunk file actually write
[ ] encrypt
[ ] compress
[ ] Quic protocol
    [ ] congestion control
[ ] multiple peers store same shards
[ ] move socket recv_form to separate thread.  System call is really really slow
 C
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
[x] broadcast to discover local peers
[x] command to add/change/update peer info
