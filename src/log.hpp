#pragma once 

#include <string>
#include <iostream>
#include <cassert>

class Log{
  public:
    Log();

    static void write(std::string message){
        _messages += message;
    }

    static void flush(){
        std::cout << _messages;
        erase();
    }

    static void erase(){
        _messages.erase();
    }

  private:
    static std::string _messages;
};



#define FILELINEFUNC "    [" + std::string(__FILE__) + ":" + std::to_string(__LINE__) + ", " + std::string(__func__) + "]"

// Print the name of the variable and the value
#define LOG_DBG(val) \
    Log::write("DBG: " + std::string(#val) + ": " + std::to_string(val) + FILELINEFUNC + "\n");

#define LOG_ASSERT(val, msg)                              \
    if (!(val)){                                          \
        Log::write("ASSERT: " + std::string(msg) + "\n"); \
        LOG_DBG(val);                                     \
        Log::flush();                                     \
        assert(false);                                    \
    }

#define LOG_INFO(val) \
    Log::write("INFO: " + std::string(val) + FILELINEFUNC + "\n");

#define LOG_ERROR(val) \
    Log::write("ERROR: " + std::string(val) + FILELINEFUNC + "\n");
