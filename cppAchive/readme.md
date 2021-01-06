# File Sync App
 - zip every file with password
 - ngrok for nat traversal
 - Need to store file renames and moves separately
 - Need to store some file history 
 - Store filenames and folder structures as one separate file with references to file blobs
   - Just take snapshots of directory structure, no need to detect diffs/renames

### Data Structures
#### Peer folder structure
 - syncFolder
    - .sib
        - 2  // peer id file
        - blob
            - peerAccountFolder1
                - 1  // head file
                - hashHex_shardNum
                - hashHex_shardNum_chunks
            - peerAccountFolder2
                - 1  // head file
                - hashHex_shardNum
                - hashHex_shardNum_chunks
#### File tree
Json file storing list of hashes, padding, and paths of all blobs in sync folder
#### Head file
- comma separated file of 3 values in order:
 1. file tree hash
 2. file tree padding
 3. peer number of peer that created head file
- head file is padded with spaces to be 127 bytes

### Alogirthms
- Select folder to store
- Walk whole tree zipping and encrypting every file and storing into blob folder
  - Each file is named with the hash of the original file contents (can eliminate duplicates)
- Walk whole tree and store directory structure and file names.  Also store as encrypted zip.
  - Stored as a json file with relative paths and file names and file hashes
- For every encrypted blob:
  - pass through Reed-Solomon encoder and output encoded blocks
  - each block must be split into however many distributed nodes we have (eg. 4)
  - save each block segment into the corresponding "shard file"
  - shard files are stored also in blob folder and named with the file hash appended with shard number
#### How shall a new PC sync?
 - Download latest filetree (pointed to by file called HEAD)
 - Compare with current filetree
 - Sync differences
 - Each filetree needs to point to previous filetree so we can determine which is newer
#### How shall a PC upload changes?
 - Build local filetree
 - Download latest filetree
 - Compare differences
 - Upload new blobs
 - Update HEAD file
 - Delete old blobs
 - Each filetree needs to point to previous filetree so we can determine which is newer
#### How to deal with two PC make changes at same time?
 - Can solve this problem later
 - Would be something like:
   - Merge two file trees
   - In case of conflicts save both versions and append PC name to each conflicted file
#### How to upload a folder
 1. Compress, sync, encode, shard each file into blob folder
 2. Record file tree structure in fileTree.json
 3. Create head file
 4. Send head file to all peers
 5. Peers will see new head file and request all related shards
#### How to download a folder
 1. Peer gets download command from client
 2. Peer always has head file and fileTree
 3. Peer iterates filesTree and requests all shards for all files
 4. Peer decodes and decompresses when all shards are downloaded
#### Congestion control
 - Object (Decongestor?) between Peer and Net
 - Only manages retries (and total payloads in flight?) between chunk requests
 - LocalFS shall cycle and always return only one chunk request
 - If more chunk requests can be serviced then LocalFS will be cycled more
 - LocalFS will maintian an iterator to keep track of which chunks to request next
 

### Setup
#### Required
In ubuntu 20 LTS: $ sudo apt install cmake build-essential  -y

#### Optional 
 - To analyze benchmark results: $ sudo apt install perf
 - To benchmark against 7z compression: $ sudo apt install p7zip-full -y
 - git subrepo is used for managing library dependencies.  You shouldn't need to install git subrepo, unless you need to change something with the libs

https://github.com/ingydotnet/git-subrepo



### Build
To build and run tests:

cd src && ./runBuild.sh


### Todo
#### Bugs
- [ ] Cannot transfer files bigger than 800KB?  Because receiving UDP buffer gets full
- [ ] Unit tests pass on WSL2 but fail on Virtualbox
- [ ] Why getting many None commands from incomming packets?
#### A
- [ ] File operations are major bottleneck
- [ ] Connect to another PC
- [ ] Packet management (See congestion control above)
    - [ ] Chunk file will have timers?
    - [ ] Max number of packets in flight
    - [ ] Dropped packets
- [ ] Recovery with missing shards
#### B
- [ ] Spread out remainder chunks better.  Currently last shard has all overflow when it could be distributed to more shards
- [ ] Create documentation in HTML with diagrams in Mermaid!
- [ ] Libuv built always in debug mode?
- [ ] Partial folder sync
- [ ] Handle multiple uploads and downloads (non-concurrent)
- [ ] Upload new PeerId json to all peers
- [ ] Handle two peers both uploading changes
- [ ] Add chaos monkey for testing
- [ ] Cleanup accountNum logic
- [ ] UDP message fingerprint
- [ ] UDP hole punching (pwnnat?)
- [ ] Relay (if hole punching fails)
- [ ] Over 128 peers (>8 bit RS codes)
- [ ] Peer discovery
- [ ] Watch for file changes
- [ ] Version control
- [ ] Diff file changes to save space
- [ ] Code coverage
- [ ] Run unit tests and coverage on github
- [ ] DTLS UDP security (Mbed TLS, gnuTLS, openssl?)
#### Done
- [x] Encryption/compression lib instead of 7z from commandline
- [x] Unit tests are getting pretty slow.  Probably not logger
- [x] Profile
- [x] gtest
- [x] Benchmark
    - [x] Reed-Solomon 
    - [x] Network
- [x] Delete unused files on peers (head files also store all blob hashes, and hash to previous head.  one overall head file.  can only update overall head file by referencing your current head file.  Majority rules?)
- [x] Clean command. After verified that peers have all shards then we delete old files
- [x] Don't notify peers of all files, only head files
- [x] All peers need all shards of fileTree?  Otherwise they cannot verify they have all correct shards
- [x] Verify command.  Make sure peer has head file and all related shards (almost done, need test)
- [x] Clean up controller.cpp (name even sucks)
- [x] Can we convert all file notifications to just sending the first file chunk instead?  Peer can see that this is new file and request other chunks
    - [x] Fixes bug where peer requests a file before another peer has it yet?
- [x] Peer management (how to keep track of multiple peers)
    - [x] Save Peer IDs to file
- [x] Peers only keep trace of received data, not sent data
    They only send few number of notifications to tell other peers to pull their data (more like client/server)
    Remove ChunkStatus::Sent
    ProcessRequestFile shall return a notifyNewFile instead of any chunks
- [x] CLI
  - [x] Basic command line arguments
  - [x] Exe command to start peer server
  - [x] Another exe command to send commands as udp packets to local peer server
  - [x] Test client upload command
  - [x] Test client download command
- [x] Threading architecture (server always running, cli requests send UDP commands to local server?)
- [x] Make socket interface to easily switch socket libs
- [x] Encrypt also file name
- [x] fix folderTest
- [x] Cleanup download logic so it can take large files
- [x] Distributed shards to several peers
- [x] Load shards from several peers
- [x] Fix memory corruption in sync 3 peers test
- [x] Use git subrepo
- [x] Save whole dir
- [x] Send whole dir
- [x] Chunk files for upload and download
- [x] Send packet to specific IP/port
- [x] Make test with two peers
- [x] Request whole file
- [x] Respond to udp ping
- [x] Send file chunk
- [x] Save file chunk
- [x] Send whole file
- [x] Save whole file

