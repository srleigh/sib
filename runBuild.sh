mkdir -p build
cd build
cmake .. -DCMAKE_BUILD_TYPE=DEBUG -DCMAKE_EXPORT_COMPILE_COMMANDS=TRUE
cp compile_commands.json ..
make -j
cd ..
