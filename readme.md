# File Sync App #
 - zip every file with password
 - ngrok for nat traversal
 - Need to store file renames and moves separately
 - Need to store some file history 
 - Store filenames and folder structures as one separate file with references to file blobs
   - Just take snapshots of directory structure, no need to detect diffs/renames


# Alogirthm #
1. Walk whole tree zipping every file and storing into .blob folder
2. Walk whole tree and store directory structure and file names.  Also store as encrypted zip.
3. Rsync with remote pc

 
# Questions #
 - 

# Setup #
// sudo apt install p7zip-full
// sudo apt install libssh2-1
// sudo apt install libssh2-1-dev
sudo apt install g++-8
sudo apt install gcc-8
sudo apt install libcurl4-openssl-dev

single header json lib from https://github.com/nlohmann/json



# Build #
To build and run tests:
cd src
mkdir build
cd build
cmake ../
make
./out
