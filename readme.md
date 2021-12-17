## Scratch
How to recover missing shards?
- easy to happen if uploading peer dies partway through upload
- process:
- first detect that there is a problem by doing a verify
### New:
- Send head again to trigger peers to being downloading again
- If we get request for a shard we don't have then add them to repair list
- For all shards in repair list:
 - Reconstruct shard
 - After some number are reconstructed send head again
 - Repeat...

### Old: 
- if verification fails then start blob repair process
  - query all peers for failing shards
  - peers return number of failing shards and hash of one failed shard
  - for one failing shard:
      - find parent blob
      - download all available shards of that blob
      - when enough shards are available (wont be all) then decode to temp folder and immediately re-encode
  - resend head when done re-encoding

- new payloads
  - RepairInit:                   Sent by CLI to start repair process
  - RepairStatusQuery:            Sent by CLI to ask for status of repair process
  - RepairStatusResponse:         Sent by peer to update CLI on status of the repair
  - RepairMissingShardsQuery:     Ask all peers for any missing shards
  - RepairMissingShardsResponse:  List of all missing shards
  - RepairShardsUpdate:           Tell peers that these new shards are available


## How to do verification better?

## Basic User Startup Guide
#### First Setup Config
1. Add bkt exe to path (not necessary, but convenient)
1. Make new folder to use as sync folder
1. Add new account `$ bkt --account --pwd {yourAccountPassword}`
1. Start server: `$ bkt --server -n {yourPeerPassword}`
1. Close server to save default config: `$ bkt --exit` 
1. To accept new account add the corresponding empty fold in .sib folder
1. To add new peers to existing account add them to .sib/${accountKey}/config.json
1. After config modifications are complete start bkt server again
#### Add First Files
1. Add files to your new sync folder
1. Upload files when ready: `$ bkt --upload --pwd {yourAccountPassword}`
1. Verify the files have been synced with all peers: `$ bkt --verify --pwd {yourAccountPassword}`
1. Download files from peers back into your sync folder: `$ bkt --download --pwd {yourAccountPassword}`

## Autostart Server
Windows: add shortcut here `C:\Users\Steve\AppData\Roaming\Microsoft\Windows\Start Menu\Programs\Startup`

## Folder Structure
```
- sync
  |- .sib                          // Hidden folder with where all Baskelty info is kept
  |  |- peers.json                 // IP address and public keys of each known peer
  |  |- checkoutHead.json          // Current checked out head
  |  |- partialFolder.json         // Contains partial folder being downloaded and checked out
  |  |- stats.json                 // Peer statistics, like uptime
  |  |- addr.json                  // Local IP/port of server so client can quickly connect if .sib folder is known
  |  |- account1                   // All info for this account.  Named by public account hash.
  |  |  |- head.json               // Latest head of this account.  Points to latest FileTree.
  |  |  |- seed.json               // Optional.  Stores private keys to control account
  |  |  |- config.json             // Which shards should which peer store
  |  |  |- store
  |  |     |- shard1               // Actual shard of data
  |  |     |- shard1_c             // Array of bools indicating which shard chunks have been downloaded already
  |  |     |- ...
  |  |     |- shardN
  |  |     |- shardN_c
  |  |- ...
  |  |- accountN                   // Can store info for many accounts
  |- synced_files                  // User puts all files here they want to backup
     |- FluffyTheCat.jpg
     |- Diary.txt
```

## Partial Folders
It is possible to download/checkout/upload only part of the whole sync folder to save space/time.  This is done using the `--partial_folder` option when initiating a new download.  The argument should be the folder you want to checkout.  Only the files needed will be downloaded and checked out.  A subsequent upload will only update files in the partial\_folder.

## Accounts
- Each account has private key to sign commands to peers
- Each peer maintains one big list of all peers
- Each account.json will have public master key, and list of peers and shards
- How does peer accept new account?
  - Each peer maintains a whitelist of allowable accounts
  - Current whitelist is just a directory listing of account folders.  Add new account by adding new folder

## Routing
How do peers know eachother's IP and port?  What about NAT?
- A DHT maps peer key to IP/port
- Each peer also shares its connections to all connected peers for relaying
- Currently only NAT traversal is relay, maybe stun/upnp/etc. in future

## Multithreading
- Local shard stores are concurrent hash maps so many threads/connections can access at once
- Checkout and staging happends in own thread
- Each peer connection gets his own tokio task?
- Making separate thread just for socket io would reduce transfer cpu bottleneck by almost 50%

## CPU Profiling
Generate flamegraph eg.
```
$ sudo sysctl -w kernel.perf_event_paranoid=1
$ cargo flamegraph --bench bench -- --profile-time=30 --bench -- two_peers
```
Also generates perf data to view with `$ perf report`

## Heap Profiling
Setup representative scenario and run sib with Heaptrack:
```
$ heaptrack sib --server -n0
$ heaptrack_gui
```

## Testing with Latency
Add 10 ms to loopback `$ tc qdisc add dev lo root netem delay 10ms`
Set rules back to default `$ tc qdisc del dev lo root netem`

## FAQ
#### Checkout
**How are checkout conflicts handled?**
> If paths conflict then old files are renamed to filename\_old.  If the last checkout was from another account the checkout will not start unless the sync folder is empty.
#### Uploads
**Are uploads incremental?**
> All files/blobs are reused.  Currently all file names and paths are copied every upload

## Todo
Goal 1: Run home setup
Goal 2: Allow family/friends to save files on my machines
#### A
- [ ] Missing shard recovery process
Bugs:
    - [ ] download status hangs sometimes.  Workaround is to restart server
    - [ ] how to handle peer requesting shard that doesn't exist?
          - Currently just keeps sending requests forever
    - [ ] during checkout "critical error decoding blob" will delete local file?
    - [ ] discovery not working properly.  Tries to add a relay when a direct connection is fine
    - [ ] storing same shard in multiple peers does not work
- [ ] cli needs better status
      - [ ] during staging currently just shows upload=0% whole time.  Should always show approx staging percent.
      - [ ] upload and download and verify should show rate
- [ ] setup home backup
      3 machines
        - gigabyte box (Ubuntu)
        - 13" laptop (Windows)
        - desktop (Windows)
      3 4TB external drives ($80 each)
      1TB external = $45
      2TB external = $57
      4TB external = $80
- [ ] setup real relay peer on holtzner vps? 
- [ ] switch quic streams regularly so we can recover from corrupt streams (or reset connection on error)
- [ ] checkout conflicts should be returned on cli to notify user

#### B
- [ ] download should stop downloading once we have enough shards for checkout
- [ ] Upload kinda slow on HDD
      - has to read/write all data in sync folder approx 6 times.  On typical HDD this takes ~60 sec per GB
      - reads/writes: hash all files, compress, write encoding x2, read to send on network x2
- [ ] Checkout slow on HDD because of multiple reads/writes to disk while decompressing/decoding/decrypting
- [ ] switch all staging to be Read trait based to save HDD throughput.  Currently 6 passed over HDD need to be made.
- [ ] Better verification process
      - Current problem that verification can take a really long time because it has to read whole HDD and can block main thread
      - Best solution would:
        - do verification in separate thread
        - special verification that deletes all cached verification data (hard vs soft verification?)
- [ ] chunker data never leaves memory
- [ ] exe uses ~50MB RAM on startup but stays at ~200MB after big upload
- [ ] Fix nonces, they broken.  Perhaps just use random nonces for now
- [ ] switch partial\_folder to PathBuf
- [ ] put chunk file as beginning of shard file to save space
- [ ] increase data and parity shard counts to 8 and 8
- [ ] interactive first time setup
- [ ] Fix benchmarks, they are going way to fast now, something must be caching
- [ ] release as source available (Business Source License or same as SQLite?)
- [ ] verify outputs redundancy calculation to cli
      - [ ] give user estimation on likelihood of total file loss
- [ ] robustness tests.  Upload/download/clean/verify/exit/restart/latency many many times.  Also lot of files.
- [ ] authenticate more important payload commands
      - [ ] verify
      - [ ] download
- [ ] STUN server.  (Use irc channel as backup STUN signal server?)
- [ ] DHT
      - [ ] Find peers automatic on internet
      - [ ] codable local peer discovery to test DHT
      - [ ] integration tests peer discovery
      - [ ] auto-switch peers if low uptime
- [ ] Clean out temp folder once file gets older than 1 day
- [ ] add option to donate coffee

#### C
- [ ] Make autostart option work on more OSes
- [ ] Create separate web server that communicates with bkt server and can download files (for easy sharing)
- [ ] What happens to threads when checkout/staging fails?  Can we cancel/restart them?
- [ ] Can stage/checkout multiple accounts at once.  This is not right
- [ ] When uploading a peer may report a verification of (?, -1) because it doesn't know how many total chunks because it recently got a new partial head.  That makes overall calculation show as ???.  Can it be better?
- [ ] Handle "out of disk space" errors, instead of panicing.  Currently workaround is to free up space and restart server.  Corrupt shards will be detected and removed.
- [ ] split large files into smaller blobs
- [ ] cli searches for local peers if no ip/port provided
      - [ ] save found peers somewhere so next time is fast
- [ ] make threaded socket class.  That will be about 45% speedup for cpu bound transfers based on profiling
- [ ] Auto restart server on crash which I'm sure will never happen
- [ ] fix 80 million todos I left behind
- [ ] can select how many parity/data shards for each account
- [ ] broadcast channel safer
- [ ] Quic protocol encryption
- [ ] automatic download
- [ ] gui
- [ ] update program automatically
- [ ] write log to circular file
- [ ] ipv6
- [ ] test on mac/pi?
- [ ] Create documentation in HTML with diagrams (in Mermaid, or Draw.io?)
- [ ] Partial upload
- [ ] configurable upload/download bandwidth limits
- [ ] Handle multiple uploads and downloads (non-concurrent)
- [ ] Handle two peers both uploading changes
- [ ] Add chaos monkey for testing
- [ ] Over 128 peers (>8 bit RS codes)
- [ ] Watch for file changes (eg. inotify)
- [ ] Version control.  Each file tree points to the previous
- [ ] Diff file changes to save space
- [ ] Code coverage
- [ ] Run unit tests and coverage on github
- [ ] Chunks and shards should be purged from memory once in a while
- [ ] uploading same file tree causes no file transfer (filetree and chunk 0 are always unnesessarily transfered)
- [ ] how to handle nonce authentication failures?  Shall peer request latest accountConfig on fail to get proper nonce?

## Done
- [x] slightly more efficient disk usage during staging
- [x] staging uses half disk during compression-encryption
- [x] shard file use much more efficient when verifying
- [x] after encoding save hash to chunk file so no need to re-read file to re-verify
- [x] somehow got folder called partialFolder.json that was mistaken as account folder
- [x] need to cache hashes of all local files as much as possible
      - reading 1TB of data on HDD rates of 150MB/s takes 2 hrs
      - we need full hash for any upload or download
- [x] checkout with no file changes is way too slow.  Might be Windows issue
- [x] cli needs better status
      - [x] download status to cli is periodically lost.  Just resend instead of quitting
      - [x] during upload can show inaccurate total MB.  Should should ~ to indicate approx
- [x] Decoding robustness: Find median shard length and discard shards not matching.
- [x] update cargo dependencies
- [x] add cli flag to enable starting server on OS startup (eg. on linux add as service)
- [x] support playground with 4 peers
- [x] after upload set checkoutHead
#### v0.1.6
- [x] release
- [x] bug: file conflicts broken.  During checkout old is kept, and new is not written
      - make test for this
- [x] partial folder upload.  Currently after a partial checkout a new upload will remove all non-checked out files.
- [x] Partial checkout.  Can look at curent file tree and pick single folder to download and checkout
- [x] Fix broken benchmark bench\_download\_two\_peers\_many\_files
- [x] Fix test peer::test::congestion.  It is sporadically hanging
- [x] Better naming for keys and ids:
      - All public keys are called "id"
      - All private keys are called "key"
- [x] Cli should move quic closing to separate thread so user doesn't have to wait
- [x] Normal output from CLI should not go through logger
- [x] able to restart server without needing password (store in seed.json file?)
- [x] staging seems to be not incremental.  Add big videos to sync folder and upload.  Only single head is sent and local peers shows 100% verification right away
- [x] still getting some temp files persisting
- [x] permission errors downloading my dropbox folder
- [x] fix temp file leaks in staging/checkout.  Use RAII
- [x] download status sucks.  Show MB downloaded of total.  Show # of files checked out of total.
- [x] Bug: download once, change one file, download again, error
- [x] Download is not efficient
      [x] Does not reuse shards that may be stored from last download
      [x] Somehow checkout is slow with lot of files even through everything is downloaded and sync folder is almost up to date already.  Eg. Just run download twice in a row.  It still takes long time for second attempt.
      [x] Downloads all shards, even though only half are needed (even if self already has half!)
- [x] stage in parallel (always num-cpu-threads StagePackages at once?, or maybe always 500MB)
- [x] if partial head is 60% verified then send the next head
- [x] Checkout should only remove files that file tree says to remove instead of all files
- [x] staging progress bar
      [x] When verifier gets new head from same account it should update all peer verification
- [x] staging should not use more than 1GB if no shards are saved on local peer.
      [x] Save info in head if only partial update
      [x] when/how to incrementally clean?
#### v0.1.5
- [x] move head file to account folder
- [x] on clean don't delete fileTree/blobs related to current checkout
- [x] Checkout should not overwrite local changes (make copy with slightly different name)
    Would need to compare two file trees and only replace file if hash does not match old file tree hash
- [x] on checkout renaming file to "old" can overwrite other old file.  Append number then
- [x] enable nonce, make sure no threading issues (eg. staging in parallel)
- [x] don't re-stage files that are already in store
- [x] peers restart syncing an upload if server is reset
      - [x] sync command that downloads any missing shards
- [x] Upload new PeerId json to all peers
- [x] sha256 calculations are expensive and it seems like we maybe do too many
- [x] authenticate more important payload commands
      - [x] clean
- [x] pick salt for passwords
- [x] output timings for staging, upload, downloading commands
- [x] bug: shard hashes are non-deterministic.  make test for that
- [x] finish nonce.  Should be different value for each encoded shard
- [x] use smallvec crate to simplify crypto functions
- [x] make nonce
- [x] rename project to Basketly
- [x] fix ignored tests
- [x] collect stats on peers (eg. uptime)
- [x] split file tree in to list of shards and encrypt the rest
- [x] RAM usage for staging spikes to approx largest staged file size
    Not that critical because only happens very shortly, but often we want to upload files larger than available RAM
    Probably issue is in encryption/decryption
- [x] small files are really space inefficient
- [x] upload/download cli output chunks in MB, not chunks
- [x] no shard verification repeats from server, only repeats from cli
- [x] fix broken test (probably broken only on WSL)
- [x] bug: flushing chunker is broken because if shard is re-opened chunker will not be
- [x] bug: upload doesn't work with shitty laptop
- [x] bug: sometimes peer verify response to cli has timeout
- [x] show verification of each peer/shard so we know when to switch peers or enough shards are saved to be safe
- [x] handle corrupted shards
- [x] show download status
    Show number of files left to download out of total
- [x] closing server with by pressing "q" save shards and config before shutdown
- [x] show verification status as decimal percent for long uploads
- [x] show upload status
    All peers should return a % for verification status.  Overall upload status is aggregate %.
- [x] periodic reconnect attempts should come from both higher and lower peer_num
- [x] transfer is slow with even a little latency
- [x] peer discovery does not work between laptop and PC
- [x] integration tests: two peers, delete all shards from uploader and re-download.  Should still work.
- [x] verify fileTree sha before trying to read
- [x] cpu usage on crappy laptop really sucks on windows when transfering
- [x] Slow transfer
- [x] Uploads in real testing go way way slower than benchmarks and seem to be CPU limited on crappy laptop.
    Send/recv counts reset to 0 so maybe connection is resetting a lot.
- [x] Also partly attributed to latency because with 20ms latency it takes 45 sec to transfer 100MB on loopback.
    This normally takes 2 seconds without latency.
- [x] when we process a new packet and have something to send then we should cycle again right away
- [x] CPU at 100% just idling on shitty laptop
- [x] fix bug in cycle\_quic\_recv
- [x] user interface too awkward always specifying full addresses
- [x] clean didn't work
- [x] fix windows integration test
- [x] transfer files from all peers at once to maximize bandwidth
- [x] integration tests
      - [x] with 8 peers
      - [x] non standard password
      - [x] relay
      - [x] sporadically connecting/missing peer
- [x] RAM on staging can get temporarily pretty big when staging large files.  Eg. try 2GB videos
- [x] RAM usage while uploading/downloading can be huge.
    Seems to only happen with very big files.  Eg. 0.4GB consumes almost no RAM, but 1.7GB takes up 2GB per peer
- [x] Network transfer of large files is really slow.
    Likely either caused by congestion control or flushing local FS periodically.
- [x] memory usage gets huge with huge files, even after deleting them all.  Purge shards in local_fs?
- [x] RAM gets huge sometimes (2GB).  Think it might be quic congestion window buffer
- [x] Some speed limit on new chunk requests.  In-flight request limit?
    Make in-flight chunk request buffers for each peer.  Only request
    more chunks from from peers that don't have too many in-flight requests.
    In local_fs.get_next_download() will have to track next downloads per peer.
- [x] test more error cases
- [x] Upload and download seems capped at approx 1Mbps
- [x] If staging in progress then verify status sent to cli is: pending
- [x] Upload cli commmand should work like download command.  Continually polls for verification
- [x] crash: send upload, then download command to same peer
- [x] integration clean test
- [x] save all other peer's certificates
- [x] integration restart test
- [x] Add init feature to cli
- [x] integration download test
- [x] integration verify test
- [x] switch peerIds to public key of peer
- [x] switch account num to public key
- [x] sporadic integration test failure
- [x] Unit tests way too slow
- [x] save certificates to .sib folder
- [x] encrypt shards (rust crate: snow or ring)
- [x] rebalance shards on peer change
- [x] read/write account info to file
- [x] test multiple accounts
- [x] accounts
- [x] test relay
- [x] relay
- [x] Also use parallel processing for checkouts
- [x] staging/checkout takes too long and breaks keep-alive/everything else.  Tokio?
- [x] checkout never removes files
- [x] crash: payloads decoding sometimes fails.  Switch to separate streams for each message?
- [x] large files suck.  Uploading 1GB file uses tonnes of RAM.
    breakup large files into chunks.  chunk size is parameter (eg. start with 100MB).  Chunks
    should be able to easily fit into RAM.
- [x] move socket recvform to separate thread.  System call is really really slow (better: use Mio)
- [x] show network status
- [x] test on windows?
- [x] upload should automatically send verification
- [x] only requesting first blob
- [x] test for uploading twice
- [x] clean deletes chunk files
- [x] compress
- [x] uploading same file tree causes little file transfer
- [x] multiple peers store same shards
- [x] chunk file actually write
- [x] clean command cleans all peers
- [x] new payload: HEAD, used to indicate new head hash
- [x] able to connect and reconnect with quic
- [x] Fix broadcast
- [x] Quic protocol (rust create: quiche)
      - [x] congestion control
- [x] Fix cli. Should use quic
- [x] reconstruct from missing shards
- [x] broadcast to discover local peers
- [x] command to add/change/update peer info

