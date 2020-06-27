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

    static void dbgF(const std::string& var, const std::string& val, const std::string& fileLineFunc){
        dbg(var, val, fileLineFunc);
        flush();
    }

    static void dbg(const std::string& var, const std::string& val, const std::string& fileLineFunc){
        const std::string msg = "DBG: " + var + ": " +  val;
        write(pad(msg) + fileLineFunc + "\n");
    }

    static void infoF(const std::string& msg, const std::string& fileLineFunc){
        info(msg, fileLineFunc);
        flush();
    }

    static void info(const std::string& info, const std::string& fileLineFunc){
        const std::string msg = "INFO: " + info;
        write(pad(msg) + fileLineFunc + "\n");
    }

    static void error(const std::string& error, const std::string& fileLineFunc){
        const std::string msg = "ERROR: " + error;
        write(pad(msg) + fileLineFunc + "\n");
    }

    static void assertMsg(const bool condition, const std::string& var, const std::string& assertMsg, const std::string& fileLineFunc){
        if (!(condition)){
            const std::string msg = "ASSERT: (" + var + ") " + assertMsg;
            write(pad(msg) + fileLineFunc + "\n");
            Log::flush();
            assert(false);
        }
    }

    static std::string pad(const std::string& msg){
        constexpr size_t PAD_LEN = 80U;
        std::string ret = msg;
        if(msg.size() > PAD_LEN){
            ret += "\n" + std::string(PAD_LEN, ' ' );
        }else{
            ret += std::string(PAD_LEN - msg.size(), ' ');
        }
        return ret;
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
    Log::dbg(#val, std::to_string(val), FILELINEFUNC);

#define LOG_DBG_F(val) \
    Log::dbgF(#val, std::to_string(val), FILELINEFUNC);

#define LOG_ASSERT(val, msg) \
    Log::assertMsg(val, #val, msg, FILELINEFUNC);

#define LOG_INFO(val) \
    Log::info(val, FILELINEFUNC);

#define LOG_INFO_F(val) \
    Log::infoF(val, FILELINEFUNC);

#define LOG_ERROR(val) \
    Log::error(val, FILELINEFUNC);



