echo "Starting integration test..."

echo "Building targets..."
./runBuild.sh

echo "Removing old sync dirs.."
cd build
rm -rf integrationTest
echo "Creating new sync dirs..."
mkdir -p integrationTest/p0sync/.sib
mkdir -p integrationTest/p1sync/.sib
#mkdir -p integrationTest/p2sync/.sib
#mkdir -p integrationTest/p3sync/.sib

echo "Writing peer ID jsons..."
PEERIDJSON='[
{"ip":"127.0.0.1","peerNum":0,"port":8010,"shards":"11110000"},
{"ip":"127.0.0.1","peerNum":1,"port":8011,"shards":"00001111"}]'
echo $PEERIDJSON > integrationTest/p0sync/.sib/2
echo $PEERIDJSON > integrationTest/p1sync/.sib/2
#echo $PEERIDJSON > integrationTest/p2sync/.sib/2
#echo $PEERIDJSON > integrationTest/p3sync/.sib/2

echo "Writing small test file to p0 sync folder..."
echo "test123" > integrationTest/p0sync/testFile.txt

echo ""
echo "Testing Commands"
echo "----------------"
echo "Commands to start servers:"
#echo "$PWD/integrationTest/p0sync"
echo "./build/sib -s -n 0 -f $PWD/integrationTest/p0sync"
echo "./build/sib -s -n 1 -f $PWD/integrationTest/p1sync"

echo "Commands to test:"
echo "./build/sib -c upload -p 8010"
echo "./build/sib -c verify -p 8010"
echo "./build/sib -c clean -p 8010"

echo "Commands to close servers:"
echo "./build/sib -c exit -p 8010"
echo "./build/sib -c exit -p 8011"
cd ..
