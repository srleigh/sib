rm -rf build
mkdir build
cd build
cmake .. -DCMAKE_BUILD_TYPE=DEBUG -DCMAKE_EXPORT_COMPILE_COMMANDS=TRUE
cp build/compile_commands.json .
make -j
./out
