## File Sync App
 - zip every file with password
 - ngrok for nat traversal
 - Need to store file renames and moves separately
 - Need to store some file history 
 - Store filenames and folder structures as one separate file with references to file blobs
   - Just take snapshots of directory structure, no need to detect diffs/renames


## Alogirthm
- Select folder to store
- Walk whole tree zipping and encrypting every file and storing into blob folder
  - Each file is named with the hash of the original file contents (can eliminate duplicates)
- Walk whole tree and store directory structure and file names.  Also store as encrypted zip.
  - Stored as a json file with relative paths and file names and file hashes
- For every encrypted blob:
  - pass through Reed-Solomon encoder and output encoded blocks
  - each block must be split into however many distributed nodes we have (eg. 4)
  - save each block segment into the corresponding "node file"
  - node files are stored also in blob folder and named with the file hash appended with node number
- Rsync with remote pc

 
## Questions
 - 

## Setup
// sudo apt install p7zip-full
// sudo apt install libssh2-1
// sudo apt install libssh2-1-dev
sudo apt install g++-8
sudo apt install gcc-8
sudo apt install libcurl4-openssl-dev

single header json lib from https://github.com/nlohmann/json


## Build
To build and run tests:
cd src
mkdir build
cd build
cmake ../
make
./out


## Todo
# A
- [ ] Request whole file
- [ ] Send whole dir
- [ ] Save whole dir
- [ ] Connect to another PC
- [ ] Peer management (how to keep track of multiple peers)
- [ ] Distributed shards to several peers
- [ ] Load shards from several peers
# B
- [ ] DTLS UDP security
- [ ] UDP message fingerprint
- [ ] UDP hole punching (pwnnat?)
- [ ] Congestion
- [ ] Relay (if hole punching fails)
- [ ] Over 128 peers (>8 bit RS codes)
- [ ] Peer discovery
- [ ] Watch for file changes
- [ ] Version control

- [x] Respond to udp ping
- [x] Send file chunk
- [x] Save file chunk
- [x] Send whole file
- [x] Save whole file












