// Interface for generic Reed-Solomon code

#pragma once

#include <vector>
#include <cstdint>

using namespace std;


class iReedSolomon{

    virtual vector<int> encode(const vector<int>& data) = 0;

    virtual vector<int> decode(const vector<int>& data) = 0;
};
