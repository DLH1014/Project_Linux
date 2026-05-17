#pragma once

#include <iostream>
#include <string>
#include "Mutex.hpp"
#include <filesystem>
#include <fstream>
#include <ctime>
#include <unistd.h>
#include <memory>

enum class LogLevel
{
    DEBUG,
    INFO,
    WARNING,
    ERROR,
    FATAL
};

std::string Level2String(LogLevel level)
{
    switch (level)
    {
    case LogLevel::DEBUG:
        return "Debug";
    case LogLevel::INFO:
        return "Info";
    case LogLevel::WARNING:
        return "Warning";
    case LogLevel::ERROR:
        return "Error";
    case LogLevel::FATAL:
        return "Fatal";
    default:
        return "Unknown";
    }
}

// 20XX-08-04 12:27:03
std::string GetCurrentTime()
{
    // 1. 获得当前时间的时间戳
    time_t currtime = time(nullptr);

    // 2. 将时间戳进行格式转换
    struct tm currtm;
    localtime_r(&currtime, &currtm);

    char timebuffer[64];
    snprintf(timebuffer, sizeof(timebuffer), "%4d-%02d-%02d %02d:%02d:%02d",
             currtm.tm_year + 1900,
             currtm.tm_mon + 1,
             currtm.tm_mday,
             currtm.tm_hour,
             currtm.tm_min,
             currtm.tm_sec);
    return timebuffer;
}
//////////////////////////////////////
// 刷新策略
class LogStrategy
{
public:
    virtual ~LogStrategy() = default;
    virtual void SyncLog(const std::string &logmessage) = 0;
};

// 显示器刷新
class ConsoleLogStrategy : public LogStrategy
{
public:
    ~ConsoleLogStrategy()
    {
    }
    void SyncLog(const std::string &logmessage) override
    {
        {
            MutexGuard lockguard(_lock);
            std::cout << logmessage << std::endl;
        }
    }

private:
    Mutex _lock;
};

// 文件刷新
const std::string logdefaultdir = "/var/log";
const static std::string logfilename = "test.log";

class FileLogStrategy : public LogStrategy
{
public:
    FileLogStrategy(const std::string &dir_name = logdefaultdir,
                    const std::string &filename = logfilename) : _dir_path_name(dir_name), _filename(filename)
    {
        {
            MutexGuard lock(_mutex);
            // 创建目录
            if (std::filesystem::exists(_dir_path_name))
            {
                return;
            }
            try
            {
                std::filesystem::create_directory(_dir_path_name);
            }
            catch (const std::filesystem::filesystem_error &e)
            {
                std::cerr << e.what() << "\r\n";
            }
        }
    }
    void SyncLog(const std::string &logmessage)
    {
        {
            MutexGuard lock(_mutex);
            // 在刷新的时候，以追加方式打开文件，没有文件就创建
            std::string target = _dir_path_name;
            target += "/";
            target += _filename;

            std::ofstream out(target.c_str(), std::ios_base::app);
            if (!out.is_open())
            {
                return;
            }
            out << logmessage << "\n";
            out.close();
        }
    }
    ~FileLogStrategy()
    {
    }

private:
    std::string _dir_path_name;
    std::string _filename;

    Mutex _mutex;
};

////////////////////////////////////////////////////////
// Logger -- 调用刷新策略； LogMessage -- 来构成完整的日志信息
class Logger
{
public:
    Logger()
    {
    }
    void EnableConsoleLogStrategy()
    {
        // 父类指针指向基类对象 -- 实现多态调用
        _strategy = std::make_unique<ConsoleLogStrategy>();
    }
    void EnableFileLogStrategy()
    {
        _strategy = std::make_unique<FileLogStrategy>();
    }

    // 通过内部类来实现完整日志信息的构建
    class LogMessage
    {
    public:
        LogMessage(LogLevel level,const std::string& filename,int line,Logger& logger):
        _curr_time(GetCurrentTime()),
        _level(level),
        _pid(getpid()),
        _filename(filename),
        _line(line),
        _logger(logger)
        {
            // 采用stringstream类来实现字符串的拼接
            std::stringstream ss;
            ss << "[" << _curr_time << "] "
               << "[" << Level2String(_level) << "] "
               << "[" << _pid << "] "
               << "[" << _filename << "] "
               << "[" << _line << "]"
               <<  " - "; 
            _loginfo = ss.str();
        }
        template<class T>
        LogMessage& operator<< (const T& info)
        {
            std::stringstream ss;
            ss<<info;
            _loginfo += ss.str();
            return *this;
        }
        ~LogMessage()
        {
            if(_logger._strategy)
            {
                _logger._strategy->SyncLog(_loginfo);
            }
        }
    private:
        std::string _curr_time;
        LogLevel _level;
        pid_t _pid;
        std::string _filename;
        int _line;

        std::string _loginfo; // 完整的日志信息
        Logger &_logger;

    };
    LogMessage operator()(LogLevel level,std::string filename,int line)
    {
        return LogMessage(level,filename,line,*this);
    }
    ~Logger()
    {
    }

private:
    // 创建父类指针
    std::unique_ptr<LogStrategy> _strategy;
};

Logger logger;

#define LOG(level) logger(level,__FILE__,__LINE__)
#define EnableConsoleLogStrategy() logger.EnableConsoleLogStrategy()
#define EnableFileLogStrategy() logger. EnableFileLogStrategy()
