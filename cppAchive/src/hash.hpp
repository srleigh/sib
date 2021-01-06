#pragma once

#include <filesystem>
#include <string>
#include <cstdint>

// Convert a hash as an integer into a hex string
std::string hashToHex(const uint64_t hash);

uint64_t hexToHash(const std::string& hex);

// Compute a primitive hash of file's contents
//
// Note: this hash function sucks
uint64_t hashFile(const std::filesystem::path& fPath);

