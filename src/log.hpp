#pragma once 

#include <string>
#include <mutex>

enum LogLevel : uint8_t{
    Debug = 4,
    Info = 3,
    UserMsg = 2,
    Error = 1,
    None = 0
};

class Log{
  public:
    Log();

    static void write(LogLevel logLevel, const std::string& message, const std::string& fileLineFunc);

    static void setLogLevel(LogLevel logLevel);

    /** Write messages to std out */
    static void flush();

    /** Always write messages to std out */
    static void alwaysFlush();

    static void dbgF(const std::string& var, const std::string& val, const std::string& fileLineFunc);

    static void dbg(const std::string& var, const std::string& val, const std::string& fileLineFunc);

    static void infoF(const std::string& msg, const std::string& fileLineFunc);

    static void info(const std::string& info, const std::string& fileLineFunc);

    static void usrMsg(const std::string& info, const std::string& fileLineFunc);

    static void error(const std::string& error, const std::string& fileLineFunc);

    static void assertMsg(const bool condition, const std::string& var, const std::string& assertMsg, const std::string& fileLineFunc);

    static std::string pad(const std::string& msg);

    static void erase();

  private:
    static std::string _messages;
    static bool _alwaysFlush;
  public:
    static LogLevel _logLevel;
    static std::mutex _mutex;  // for thead safe logging

};

#define FILENAME std::string(__FILE__).substr(std::string(__FILE__).find_last_of("/")+1, std::string(__FILE__).size())

#define FILELINEFUNC "    [" + FILENAME + ":" + std::to_string(__LINE__) + ", " + std::string(__func__) + "]"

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

#define LOG_USRMSG(val) \
    Log::usrMsg(val, FILELINEFUNC);

#define LOG_ERROR(val) \
    Log::error(val, FILELINEFUNC);



