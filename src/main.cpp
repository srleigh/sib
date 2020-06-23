#include <cassert>

#include "hash.hpp"
#include "uploadDownload.hpp"
#include "schifra8BitAdapterTest.hpp"
#include "controller.hpp"
#include "log.hpp"
#include "peer.hpp"

std::string Log::_messages;

int main() {
    assert(testDownloadAndUploadFile());
    testSchifra8BitAdapter();
    testController();
    testPeer();
    cout << "\n### All Tests passed!\n";
    return 0;
}






