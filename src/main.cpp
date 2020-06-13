#include "hash.hpp"
#include "uploadDownload.hpp"
#include "schifra8BitAdapterTest.hpp"
#include "controller.hpp"


int main() {
//    const auto fileTree = buildFileTree();
//    fileTreeToJson(fileTree);
    assert(testSaveAndLoadDir());
    assert(testDownloadAndUploadFile());
    //comment out becuse slow
//    assert(testSchifra16BitAdapter());
    testSchifra8BitAdapter();
    assert(testController());
    return 0;
}






