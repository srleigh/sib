Generate flamegraph eg.
$ sudo sysctl -w kernel.perf_event_paranoid=1
$ cargo flamegraph --bench bench -- --bench --sample-size=10 download

#### Todo
 A
[ ] clean command cleans all peers
[ ] chunk file actually write
[ ] compress
[ ] multiple peers store same shards
[ ] test error cases
 B
[ ] STUN server.  (Use irc channel as backup STUN server)
[ ] move socket recv_form to separate thread.  System call is really really slow (better: use Mio)
[ ] encrypt (rust crate: snow)
[ ] Quic protocol encryption
[ ] integration tests
[ ] accounts
[ ] relay
[ ] hole punch
[ ] rebalance shards on peer change
[ ] split file tree in to list of shards and encrypt the rest
 C
[ ] gui
[ ] small files are really inefficient
[ ] update program automatically
[ ] give user estimation on likelihood of total file loss
[ ] write log to circular file
[ ] ipv6
[ ] show progress info (eg. upload/download)
[ ] test on windows/mac/pi?

#### Done
[x] new payload: HEAD, used to indicate new head hash
[x] able to connect and reconnect with quic
[x] Fix broadcast
[x] Quic protocol (rust create: quiche)
    [x] congestion control
[x] Fix cli. Should use quic
[x] reconstruct from missing shards
[x] broadcast to discover local peers
[x] command to add/change/update peer info
