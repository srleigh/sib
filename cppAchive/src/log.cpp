#include "log.hpp"

#include <iostream>
#include <cassert>


std::string Log::_messages;
bool Log::_alwaysFlush;
LogLevel Log::_logLevel = LogLevel::Debug;
std::mutex Log::_mutex;


void Log::write(const LogLevel logLevel, const std::string& message, const std::string& fileLineFunc){
    const std::lock_guard<std::mutex> lock(_mutex);
    if(static_cast<uint8_t>(logLevel) <= static_cast<uint8_t>(_logLevel)){
        const std::string msg = Log::pad(message) + fileLineFunc + "\n";
        _messages += msg;
    }
}


void Log::setLogLevel(const LogLevel logLevel){
    const std::lock_guard<std::mutex> lock(_mutex);
    _logLevel = logLevel;
}


void Log::flush(){
    const std::lock_guard<std::mutex> lock(_mutex);
    std::cout << _messages;
    _messages.erase();
}


void Log::alwaysFlush(){
    const std::lock_guard<std::mutex> lock(_mutex);
    Log::_alwaysFlush = true;
}


void Log::dbgF(const std::string& var, const std::string& val, const std::string& fileLineFunc){
    dbg(var, val, fileLineFunc);
    flush();
}


void Log::dbg(const std::string& var, const std::string& val, const std::string& fileLineFunc){
    const std::string msg = "DBG   : " + var + ": " +  val;
    write(LogLevel::Debug, msg, fileLineFunc);
    if(Log::_alwaysFlush) flush();
}


void Log::infoF(const std::string& msg, const std::string& fileLineFunc){
    info(msg, fileLineFunc);
    flush();
}


void Log::info(const std::string& info, const std::string& fileLineFunc){
    const std::string msg = "INFO  : " + info;
    write(LogLevel::Info, msg, fileLineFunc);
    if(Log::_alwaysFlush) flush();
}


void Log::usrMsg(const std::string& info, const std::string& fileLineFunc){
    const std::string msg = "MSG   : " + info;
    write(LogLevel::UserMsg, msg, fileLineFunc);
    if(Log::_alwaysFlush) flush();
}


void Log::error(const std::string& error, const std::string& fileLineFunc){
    const std::string msg = "ERROR : " + error;
    write(LogLevel::Error, msg, fileLineFunc);
    if(Log::_alwaysFlush) flush();
}


void Log::assertMsg(const bool condition, const std::string& var, const std::string& assertMsg, const std::string& fileLineFunc){
    if (!(condition)){
        const std::string msg = "ASSERT: (" + var + ") " + assertMsg;
        write(LogLevel::Error, msg, fileLineFunc);
        Log::flush();
        assert(false);
    }
}


std::string Log::pad(const std::string& msg){
    constexpr size_t PAD_LEN = 90U;
    std::string ret = msg;
    const size_t lastLineSize = ret.size() - ret.find_last_of("\n", ret.size() - 1) - 1;
    if(lastLineSize > PAD_LEN){
        ret += "\n" + std::string(PAD_LEN, ' ' );
    }else{
        ret += std::string(PAD_LEN - lastLineSize, ' ');
    }
    return ret;
}


void Log::erase(){
    const std::lock_guard<std::mutex> lock(_mutex);
    _messages.erase();
}

