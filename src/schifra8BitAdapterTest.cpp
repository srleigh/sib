#include "schifra8BitAdapterTest.hpp"
#include "schifra8BitAdapter.hpp"
#include "log.hpp"

using namespace std;


void compareData(const vector<uint8_t> in, const vector<uint8_t> out){
    if(in.size() != out.size()){
        LOG_ASSERT(false, "Error: data not same size.  in: " + to_string(in.size()) + " out: " + to_string(out.size()));
    }
    if(in != out){
        for (size_t i = 0; i< in.size(); i++)
            cout <<to_string(in[i]) << " -> " << to_string(out[i]) << endl;
        LOG_ASSERT(false,"Data elements not equal");
    }
}

void oneBlockEncodeDecode(){
    cout << "## oneBlockEncodeDecode\n";
    Log::erase();

    LOG_INFO("Initializing...");
    Schifra8BitAdapter schif;
    LOG_ASSERT(schif.init() == Schifra8BitAdapter::Error::None, "initliazation error");

    LOG_INFO("Encoding...");
    vector<uint8_t> dataIn;
    for (int i=0; i<Schifra8BitAdapter::data_length; i++)
        dataIn.push_back(i);
    Schifra8BitAdapter::Error error;
    auto encodedData = schif.encode(dataIn, error);
    LOG_ASSERT(error == Schifra8BitAdapter::Error::None, "encoder failure");

    LOG_INFO("Corrupt half of all data...");
    for(int i = 0; i<Schifra8BitAdapter::data_length; i+=Schifra8BitAdapter::data_length/2)
        encodedData[0][i]=~encodedData[0][i];

    LOG_INFO("Decoding...");
    const vector<uint8_t> decodedData = schif.decode(encodedData, error);
    LOG_ASSERT(error == Schifra8BitAdapter::Error::None, "decoder failure");

    LOG_INFO("Validating reconstructed data");
    compareData(dataIn, decodedData);
        
    cout << "Test passed\n";

}

void multipleBlockEncodeDecode(){
    cout << "## multipleBlockEncodeDecode\n";
    Log::erase();

    LOG_INFO("Initializing...");
    Schifra8BitAdapter schif;
    LOG_ASSERT(schif.init() == Schifra8BitAdapter::Error::None, "initliazation error");

    LOG_INFO("Encoding...");
    vector<uint8_t> dataIn;
    for (int i=0; i<Schifra8BitAdapter::data_length * 10 ; i++)
        dataIn.push_back(i);
    Schifra8BitAdapter::Error error;
    auto encodedData = schif.encode(dataIn, error);
    LOG_ASSERT(error == Schifra8BitAdapter::Error::None, "encoder failure");

    LOG_INFO("Corrupt half of all data...");
    bool skip = true;
    for(vector<uint8_t>& block : encodedData){
        for(uint8_t& val : block){
            if (skip){
                skip != skip;
                continue;
            }
            val != val;
        }
    }

    LOG_INFO("Decoding...");
    const vector<uint8_t> decodedData = schif.decode(encodedData, error);
    LOG_ASSERT(error == Schifra8BitAdapter::Error::None, "decoder failure");

    LOG_INFO("Validating reconstructed data");
    compareData(dataIn, decodedData);
        
    cout << "Test passed\n";

}


void testSchifra8BitAdapter(){
    cout << "\n### testSchifra8BitAdapter\n";
    oneBlockEncodeDecode();
    multipleBlockEncodeDecode();
}
