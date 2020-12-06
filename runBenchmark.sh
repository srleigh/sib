./runBuild.sh
cd build
rm gmon.out
rm analysis.txt
./benchmark --size 500 --upload
gprof benchmark gmon.out > analysis.txt

echo "View analysis in: build/analysis.txt"
