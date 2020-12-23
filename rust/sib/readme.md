Generate flamegraph eg.
$ cargo flamegraph --bench bench -- --bench --sample-size=3000 download

# todo
 A
[ ] broadcast to discover local peers
[ ] command to add/change/update peer info
[ ] clean command cleans all peers
[ ] chunk file actually write
[ ] reconstruct from missing shards
[ ] encrypt
[ ] compress
[ ] Quic protocol
[ ] multiple peers store same shards
[ ] congestion control
 B
[ ] relay
[ ] hole punch
[ ] rebalance shards on peer change
[ ] gui
