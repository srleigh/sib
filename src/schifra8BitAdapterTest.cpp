#include "schifra8BitAdapterTest.hpp"
#include "schifra8BitAdapter.hpp"

using namespace std;


void compareData(const vector<uint8_t> in, const vector<uint8_t> out){
    if(in.size() != out.size()){
        cout << "Error: data not same size.  in: " << to_string(in.size()) << " out: " << to_string(out.size()) << endl;
        assert(false);
    }
    if(in != out){
        for (size_t i = 0; i< in.size(); i++)
            cout <<to_string(in[i]) << " -> " << to_string(out[i]) << endl;
        cout << "Data elements not equal\n";
        assert(false);
    }
}

void oneBlockEncodeDecode(){
    cout << "-------------------------\n";
    cout << "oneBlockEncodeDecode\n";
    cout << "-------------------------\n";

    cout << "Initializing...\n";
    Schifra8BitAdapter schif;
    assert(schif.init() == Schifra8BitAdapter::Error::None && "initliazation error");

    cout << "Encoding...\n";
    vector<uint8_t> dataIn;
    for (int i=0; i<Schifra8BitAdapter::data_length; i++)
        dataIn.push_back(i);
    Schifra8BitAdapter::Error error;
    auto encodedData = schif.encode(dataIn, error);
    assert(error == Schifra8BitAdapter::Error::None && "encoder failure");

    cout << "Corrupt half of all data...\n";
    for(int i = 0; i<Schifra8BitAdapter::data_length; i+=Schifra8BitAdapter::data_length/2)
        encodedData[0][i]=~encodedData[0][i];

    cout << "Decoding...\n";
    const vector<uint8_t> decodedData = schif.decode(encodedData, error);
    assert(error == Schifra8BitAdapter::Error::None && "decoder failure");

    cout << "Validating reconstructed data\n";
    compareData(dataIn, decodedData);
        
    cout << "Add data consistent\n";
    cout << "Test Passed\n";

}

void multipleBlockEncodeDecode(){
    cout << "-------------------------\n";
    cout << "multipleBlockEncodeDecode\n";
    cout << "-------------------------\n";

    cout << "Initializing...\n";
    Schifra8BitAdapter schif;
    assert(schif.init() == Schifra8BitAdapter::Error::None && "initliazation error");

    cout << "Encoding...\n";
    vector<uint8_t> dataIn;
    for (int i=0; i<Schifra8BitAdapter::data_length * 10 ; i++)
        dataIn.push_back(i);
    Schifra8BitAdapter::Error error;
    auto encodedData = schif.encode(dataIn, error);
    assert(error == Schifra8BitAdapter::Error::None && "encoder failure");

    cout << "Corrupt half of all data...\n";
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

    cout << "Decoding...\n";
    const vector<uint8_t> decodedData = schif.decode(encodedData, error);
    assert(error == Schifra8BitAdapter::Error::None && "decoder failure");

    cout << "Validating reconstructed data\n";
    compareData(dataIn, decodedData);
        
    cout << "Add data consistent\n";
    cout << "Test Passed\n";

}


void testSchifra8BitAdapter(){
    cout << "-------------------------------------------------\n";
    cout << "testSchifra8BitAdapter\n";
    cout << "-------------------------------------------------\n";
    oneBlockEncodeDecode();
    multipleBlockEncodeDecode();
}
