#include <cassert>

#include "hash.hpp"
#include "uploadDownload.hpp"
#include "schifra8BitAdapterTest.hpp"
#include "controller.hpp"


int main() {
    assert(testDownloadAndUploadFile());
    testSchifra8BitAdapter();
    testController();
    cout << "=== All Tests passed! ===\n";
    return 0;
}






