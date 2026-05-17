#ifndef MUDPUO_HPP
#define MUDPUO_HPP

// 基础工具模块
#include "log.hpp"
#include "http_constants.hpp"
#include "util.hpp"

// 网络基础模块
#include "buffer.hpp"
#include "socket.hpp"
#include "any.hpp"

// 事件循环模块前向声明
class EventLoop;

// Channel 类声明（需要 EventLoop 前向声明）
#include "channel.hpp"

// Poller 类（需要 Channel 定义）
#include "poller.hpp"

// TimerWheel 类声明（需要 EventLoop 前向声明）
#include "timer_wheel.hpp"

// EventLoop 类定义（需要 Poller 和 TimerWheel）
#include "event_loop.hpp"

// 线程池模块
#include "loop_thread.hpp"
#include "loop_thread_pool.hpp"

// 连接管理模块
#include "connection.hpp"
#include "acceptor.hpp"
#include "tcp_server.hpp"

// 网络初始化
#include "network.hpp"

// HTTP 协议模块
#include "http_request.hpp"
#include "http_response.hpp"
#include "http_context.hpp"
#include "http_server.hpp"

// Channel 方法实现（需要 EventLoop 完整定义）
inline Channel::Channel(EventLoop *loop, int fd):_fd(fd), _events(0), _revents(0), _loop(loop) {}

inline void Channel::EnableRead() { _events |= EPOLLIN; Update(); }
inline void Channel::EnableWrite() { _events |= EPOLLOUT; Update(); }
inline void Channel::DisableRead() { _events &= ~EPOLLIN; Update(); }
inline void Channel::DisableWrite() { _events &= ~EPOLLOUT; Update(); }
inline void Channel::DisableAll() { _events = 0; Update(); }
inline void Channel::Remove() { return _loop->RemoveEvent(this); }
inline void Channel::Update() { return _loop->UpdateEvent(this); }
inline void Channel::HandleEvent() {
    if ((_revents & EPOLLIN) || (_revents & EPOLLRDHUP) || (_revents & EPOLLPRI)) {
        /*不管任何事件，都调用的回调函数*/
        if (_read_callback) _read_callback();
    }
    /*有可能会释放连接的操作事件，一次只处理一个*/
    if (_revents & EPOLLOUT) {
        if (_write_callback) _write_callback();
    }else if (_revents & EPOLLERR) {
        if (_error_callback) _error_callback();//一旦出错，就会释放连接，因此要放到前边调用任意回调
    }else if (_revents & EPOLLHUP) {
        if (_close_callback) _close_callback();
    }
    if (_event_callback) _event_callback();
}

// TimerWheel 方法实现
inline TimerWheel::TimerWheel(EventLoop *loop):_capacity(60), _tick(0), _wheel(_capacity), _loop(loop),
    _timerfd(CreateTimerfd()), _timer_channel(new Channel(_loop, _timerfd)) {
    _timer_channel->SetReadCallback(std::bind(&TimerWheel::OnTime, this));
    _timer_channel->EnableRead();//启动读事件监控
}

inline void TimerWheel::TimerAdd(uint64_t id, uint32_t delay, const TaskFunc &cb) {
    _loop->RunInLoop(std::bind(&TimerWheel::TimerAddInLoop, this, id, delay, cb));
}

inline void TimerWheel::TimerRefresh(uint64_t id) {
    _loop->RunInLoop(std::bind(&TimerWheel::TimerRefreshInLoop, this, id));
}

inline void TimerWheel::TimerCancel(uint64_t id) {
    _loop->RunInLoop(std::bind(&TimerWheel::TimerCancelInLoop, this, id));
}

// EventLoop 构造函数实现
inline EventLoop::EventLoop():_thread_id(std::this_thread::get_id()),
                _event_fd(CreateEventFd()),
                _event_channel(new Channel(this, _event_fd)),
                _timer_wheel(this) {
    //给eventfd添加可读事件回调函数，读取eventfd事件通知次数
    _event_channel->SetReadCallback(std::bind(&EventLoop::ReadEventfd, this));
    //启动eventfd的读事件监控
    _event_channel->EnableRead();
}

inline void EventLoop::Start() {
    while(1) {
        //1. 事件监控，
        std::vector<Channel *> actives;
        _poller.Poll(&actives);
        //2. 事件处理。
        for (auto &channel : actives) {
            channel->HandleEvent();
        }
        //3. 执行任务
        RunAllTask();
    }
}

// Connection 方法实现（包含在 connection_impl.hpp 中）
#include "connection_impl.hpp"

#endif // MUDPUO_HPP