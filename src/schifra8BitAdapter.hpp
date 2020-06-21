/*
(**************************************************************************)
(*                                                                        *)
(*                                Schifra                                 *)
(*                Reed-Solomon Error Correcting Code Library              *)
(*                                                                        *)
(* Release Version 0.0.1                                                  *)
(* http://www.schifra.com                                                 *)
(* Copyright (c) 2000-2020 Arash Partow, All Rights Reserved.             *)
(*                                                                        *)
(* The Schifra Reed-Solomon error correcting code library and all its     *)
(* components are supplied under the terms of the General Schifra License *)
(* agreement. The contents of the Schifra Reed-Solomon error correcting   *)
(* code library and all its components may not be copied or disclosed     *)
(* except in accordance with the terms of that agreement.                 *)
(*                                                                        *)
(* URL: http://www.schifra.com/license.html                               *)
(*                                                                        *)
(**************************************************************************)
*/


/*
   Description: This example will demonstrate how to instantiate a 16-bit per
                symbol Reed-Solomon encoder and decoder, add the full amount
                of possible errors, correct the errors, and output the various
                pieces of relevant information. Furthermore this example will
                demonstrate the use of the Reed-Solomon codec without the use
                of LUTs for the finite field computations.
*/
#pragma once

#include <cstddef>
#include <iostream>
#include <string>
#include <memory>
#include <cstdint>
#include <string>

#include "schifra_galois_field.hpp"
#include "schifra_galois_field_polynomial.hpp"
#include "schifra_sequential_root_generator_polynomial_creator.hpp"
#include "schifra_reed_solomon_encoder.hpp"
#include "schifra_reed_solomon_decoder.hpp"
#include "schifra_reed_solomon_block.hpp"
#include "schifra_error_processes.hpp"

#include "iReedSolomon.hpp"

class Schifra8BitAdapter: public iReedSolomon{
  public:

   /* Finite Field Parameters */
   static constexpr std::size_t field_descriptor                =   8;
   static constexpr std::size_t generator_polynomial_index      = 120;
   static constexpr std::size_t generator_polynomial_root_count =  128;

   /* Reed Solomon Code Parameters */
   static constexpr std::size_t code_length = 255;
   static constexpr std::size_t fec_length  =  128;
   static constexpr std::size_t data_length = code_length - fec_length;

    /* Instantiate Encoder and Decoder (Codec) */
    using encoder_t = schifra::reed_solomon::encoder<code_length,fec_length,data_length>;
    using decoder_t = schifra::reed_solomon::decoder<code_length,fec_length,data_length>;

    Schifra8BitAdapter() = default;

    Error init() override final{
        /* Instantiate Finite Field and Generator Polynomials */
         _pField = std::make_unique<schifra::galois::field>(field_descriptor,
                schifra::galois::primitive_polynomial_size06,
                schifra::galois::primitive_polynomial06);

        schifra::galois::field_polynomial generator_polynomial(*_pField);

        if ( !schifra::make_sequential_root_generator_polynomial(*_pField,
                    generator_polynomial_index,
                    generator_polynomial_root_count,
                    generator_polynomial)) {
            std::cout << "Error - Failed to create sequential root generator!" << std::endl;
            return Error::InitGeneralError;
        }

        _pEncoder = std::make_unique<encoder_t>(*_pField, generator_polynomial);
        _pDecoder = std::make_unique<decoder_t>(*_pField, generator_polynomial_index);
        return Error::None;
    }

    std::vector<std::vector<uint8_t>> encode(const std::vector<uint8_t>& data, Error& errorOut) override final
    {
        std::vector<std::vector<uint8_t>> encoded;
        std::vector<uint8_t> toEncodeBlock;
        size_t dataIdx = 0;
        while(dataIdx<data.size()){
            toEncodeBlock.clear();
            toEncodeBlock.resize(255, 0U);
            for (size_t i = 0; i<data_length && dataIdx<data.size(); i++, dataIdx++)
                toEncodeBlock[i] = data[dataIdx];
            encoded.emplace_back(encodeBlock(toEncodeBlock, errorOut));
            if (errorOut!=Error::None)
                return std::vector<std::vector<uint8_t>>{};
        }
        return encoded;
    }

    std::vector<uint8_t> decode(const std::vector<std::vector<uint8_t>>& data, Error& errorOut) override final
    {
        std::vector<uint8_t> decoded;
        for (const auto& block : data){
            const auto decodedBlock = decodeBlock(block, errorOut);
            if (errorOut!=Error::None)
                return std::vector<uint8_t>{};
            for (const auto i : decodedBlock)
                decoded.push_back(i);
        }
        return decoded;
    }

  private:
    std::vector<uint8_t> encodeBlock(const std::vector<uint8_t>& data, Error& errorOut)
    {
        errorOut = Error::EncoderGeneralError;
        std::vector<int> outAsInt;
        std::vector<uint8_t> out;

        // need to convert input bytes into integers
        // convert input bytes into int values that schifra uses
        std::vector<unsigned int> dataAsInt(data_length, 0x0000 & _pField->mask());
        for (size_t i = 0; i<data_length && i<data.size(); i++)
            dataAsInt[i] = data[i];

        schifra::reed_solomon::block<code_length,fec_length> block;
        schifra::reed_solomon::copy(&data[0], data.size(), block);

        /* Transform message into Reed-Solomon encoded codeword */
        if (!_pEncoder->encode(block))
        {
            std::cout << "Error - Critical encoding failure! "
                << "Msg: " << block.error_as_string()  << std::endl;
            return out;
        }
        outAsInt.resize(code_length);
        schifra::reed_solomon::full_copy(block, outAsInt.data());
        
        // convert schifra output from int values back into bytes
        for (size_t i = 0; i<code_length; i++)
            out.push_back(outAsInt[i]);
        errorOut = Error::None;
        return out;
    }


    std::vector<uint8_t> decodeBlock(const std::vector<uint8_t>& data, Error& errorOut)
    {
        errorOut = Error::DecoderGeneralError;
        std::vector<uint8_t> out;
        std::vector<int> outAsInt;
        std::vector<int> dataAsInt;

        for (size_t i = 0; i<code_length && i<data.size(); i++)
            dataAsInt.push_back(data[i]);

        schifra::reed_solomon::block<code_length,fec_length> block;
        schifra::reed_solomon::copy(&dataAsInt[0], dataAsInt.size(), block);

        if (!_pDecoder->decode(block))
        {
            std::cout << "Error - Critical decoding failure! "
                << "Msg: " << block.error_as_string()  << std::endl;
            return out;
        }
        outAsInt.resize(code_length);
        schifra::reed_solomon::full_copy(block, outAsInt.data());
        outAsInt.resize(data_length);

        // convert schifra output from int values back into bytes
        for(const int i : outAsInt)
            out.push_back(i);

        errorOut = Error::None;
        return out;
    }


    // using prts because difficult to construct and default constructors are private
    std::unique_ptr<encoder_t> _pEncoder;
    std::unique_ptr<decoder_t> _pDecoder;
    std::unique_ptr<schifra::galois::field> _pField;
};

