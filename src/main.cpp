#include <cassert>

#include "hash.hpp"
#include "uploadDownload.hpp"
#include "schifra8BitAdapterTest.hpp"
#include "controller.hpp"
#include "log.hpp"

std::string Log::_messages;

int main() {
    assert(testDownloadAndUploadFile());
    testSchifra8BitAdapter();
    testController();
    cout << endl;
    cout << "### All Tests passed!\n";
    return 0;
}






