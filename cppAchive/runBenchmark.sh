./runBuild.sh
cd build
echo ""
./benchmark
echo ""
echo "To analyze benchmark data in detail:"
echo "sudo perf record --call-graph dwarf ./benchmark"
echo "perf report"
