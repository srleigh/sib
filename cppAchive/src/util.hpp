#pragma once

#include <string>


template<typename T>
inline std::string pprintContainerBytes(const T& container){
    const auto padded = [](std::string s) -> std::string{
        std::string padding = std::string(3 - s.size(), ' ');
        return padding + s;
    }; 
    std::string out;
    size_t i = 0U; 
    for (const auto& ele : container){
        if (i%20 == 0)
            out += "\n" + padded(std::to_string(i)) + ": ";

        out += " " + padded(std::to_string(static_cast<unsigned int>(ele)));
        i++;
    }
    return out;
}

