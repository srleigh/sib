#pragma once

#include <filesystem>
#include <string>

// Convert a hash as an integer into a hex string
std::string hashToHex(const size_t hash);


// Compute a primitive hash of file's contents
//
// Note: this hash function sucks
size_t hashFile(std::filesystem::path fPath);

