#pragma once

#include "log.hpp"
#include "fileUtil.hpp"
#include <string>
#include <iostream>


inline void testSetup(std::string testName){
    std::cout << "## " << testName << "\n";
    Log::erase();
    const auto testFolder = cwd().append("test");
    std::filesystem::remove_all(testFolder);
    createDirsRecursive(testFolder);
}


inline void testTearDown(){
    const auto testFolder = cwd().append("test");
    std::filesystem::remove_all(testFolder);
    std::filesystem::remove(cwd().append("nul"));
    std::cout << "Test passed\n";
}

