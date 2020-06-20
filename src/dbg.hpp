#pragma once 

// Print the name of the variable and the value
#define DBG(val) \
    std::cout << #val << ": " << val << std::endl;
