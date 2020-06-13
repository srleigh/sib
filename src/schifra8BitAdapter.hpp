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

    Schifra8BitAdapter(){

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
            return;
        }

        _pEncoder = std::make_unique<encoder_t>(*_pField, generator_polynomial);
        _pDecoder = std::make_unique<decoder_t>(*_pField, generator_polynomial_index);
    }

    vector<int> encode(const vector<int>& data) override final
    {
        std::vector<int> out;
        // need to use field mask?
        //std::vector<unsigned int> data(code_length, 0x0000 & _pField->mask());

        schifra::reed_solomon::block<code_length,fec_length> block;
        schifra::reed_solomon::copy(&data[0], data.size(), block);

        /* Transform message into Reed-Solomon encoded codeword */
        if (!_pEncoder->encode(block))
        {
            std::cout << "Error - Critical encoding failure! "
                << "Msg: " << block.error_as_string()  << std::endl;
            return out;
        }
        out.resize(code_length);
        schifra::reed_solomon::full_copy(block, out.data());
        return out;
    }

    vector<int> decode(const vector<int>& data) override final
    {
        std::vector<int> out;
        schifra::reed_solomon::block<code_length,fec_length> block;
        schifra::reed_solomon::copy(&data[0], data.size(), block);

        if (!_pDecoder->decode(block))
        {
            std::cout << "Error - Critical decoding failure! "
                << "Msg: " << block.error_as_string()  << std::endl;
            return out;
        }
        out.resize(code_length);
        schifra::reed_solomon::full_copy(block, out.data());
        out.resize(data_length);
        return out;
    }

    // using prts because difficult to construct and default constructors are private
    std::unique_ptr<encoder_t> _pEncoder;
    std::unique_ptr<decoder_t> _pDecoder;
    std::unique_ptr<schifra::galois::field> _pField;
};



bool testSchifra8BitAdapter(){
    cout << "-------------------" << endl;
    cout << "testSchifra8BitAdapter" << endl;
    cout << "-------------------" << endl;

    cout << "Initializing..." << endl;
    Schifra8BitAdapter schif;

    cout << "Encoding..." << endl;
    vector<int> dataIn;
    for (int i=0; i<Schifra8BitAdapter::data_length; i++){
        dataIn.push_back(i);
    }
    vector<int> encodedData = schif.encode(dataIn);
    if (encodedData.size() == 0U)
    {
        cout << "encoder failure" << endl;
        return false;
    }

    cout << "Corrupt half of all data..." << endl;
    for(int i = 0; i<Schifra8BitAdapter::data_length; i+=Schifra8BitAdapter::data_length/2){
        encodedData[i]=~encodedData[i];
    }

    cout << "Decoding..." << endl;
    const vector<int> decodedData = schif.decode(encodedData);
    if (decodedData.size() == 0U)
    {
        cout << "decoder failure" << endl;
        return false;
    }

    cout << "Validating reconstructed data" << endl;
    for (int i=0; i<Schifra8BitAdapter::data_length; i++){
        if((dataIn[i] & 0xFF) != (decodedData[i] & 0xFF)){
            cout << "output data is not same as input data" << endl;
            cout << "idx: " << i << ", dataIn[i]: " << dataIn[i] << ", decodedData[i]: " << decodedData[i] << endl;
            return false;
        }
    }

    cout << "Add data consistent.  Test Passed." << endl;
    return true;
}







