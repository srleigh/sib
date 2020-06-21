#pragma once

#include <vector>
#include <cstdint>


using RSBlocks = std::vector<std::vector<uint8_t>>;


// Interface for generic Reed-Solomon code
class iReedSolomon{
  public:
    enum class Error: int{
        None,

        InitGeneralError,

        EncoderGeneralError,
        EncoderInvalid,
        EncoderIncompatibleGeneratorPolynomial,

        DecoderGeneralError,
        DecoderInvalid,
        DecoderFailureNonZeroSyndrome,
        DecoderFailureTooManyErrorsAndOrErasures,
        DecoderFailureInvalidSymbolCorrection,
        DecoderFailureInvalidCodewordCorrection,

        InvalidError
    };

    // Initialize encoder/decoder
    virtual Error init() = 0;

    // Encode the data into Reed-Solomon blocks
    //
    // returns empty vector on failure
    virtual RSBlocks encode(const std::vector<uint8_t>& data, Error& errorOut) = 0;

    // returns empty vector on failure
    virtual std::vector<uint8_t> decode(const RSBlocks& data, Error& errorOut) = 0;
};
