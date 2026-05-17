#ifndef CONNECTION_IMPL_HPP
#define CONNECTION_IMPL_HPP

#include "connection.hpp"
#include <errno.h>
#include <cstring>

// Connection 类的方法实现

void Connection::HandleRead() {
    //1. 接收socket的数据，放到缓冲区
    char buf[65536];
    ssize_t ret = _socket.NonBlockRecv(buf, 65535);
    if (ret < 0) {
        //出错了,不能直接关闭连接
        return ShutdownInLoop();
    }
    //这里的等于0表示的是没有读取到数据，而并不是连接断开了，连接断开返回的是-1
    //将数据放入输入缓冲区,写入之后顺便将写偏移向后移动
    _in_buffer.WriteAndPush(buf, ret);
    //2. 调用message_callback进行业务处理
    if (_in_buffer.ReadAbleSize() > 0) {
        //shared_from_this--从当前对象自身获取自身的shared_ptr管理对象
        return _message_callback(shared_from_this(), &_in_buffer);
    }
}

void Connection::HandleWrite() {
    //_out_buffer中保存的数据就是要发送的数据
    ssize_t ret = _socket.NonBlockSend(_out_buffer.ReadPosition(), _out_buffer.ReadAbleSize());
    if (ret < 0) {
        //发送错误就该关闭连接了，
        if (_in_buffer.ReadAbleSize() > 0) {
            _message_callback(shared_from_this(), &_in_buffer);
        }
        return Release();//这时候就是实际的关闭释放操作了。
    }
    _out_buffer.MoveReadOffset(ret);//千万不要忘了，将读偏移向后移动
    if (_out_buffer.ReadAbleSize() == 0) {
        _channel.DisableWrite();// 没有数据待发送了，关闭写事件监控
        //如果当前是连接待关闭状态，则有数据，发送完数据释放连接，没有数据则直接释放
        if (_statu == DISCONNECTING) {
            return Release();
        }
    }
    return;
}

void Connection::HandleClose() {
    /*一旦连接挂断了，套接字就什么都干不了了，因此有数据待处理就处理一下，完毕关闭连接*/
    if (_in_buffer.ReadAbleSize() > 0) {
        _message_callback(shared_from_this(), &_in_buffer);
    }
    return Release();
}

void Connection::HandleError() {
    return HandleClose();
}

void Connection::HandleEvent() {
    if (_enable_inactive_release == true)  {  _loop->TimerRefresh(_conn_id); }
    if (_event_callback)  {  _event_callback(shared_from_this()); }
}

void Connection::EstablishedInLoop() {
    // 1. 修改连接状态；  2. 启动读事件监控；  3. 调用回调函数
    assert(_statu == CONNECTING);//当前的状态必须一定是上层的半连接状态
    _statu = CONNECTED;//当前函数执行完毕，则连接进入已完成连接状态
    // 一旦启动读事件监控就有可能会立即触发读事件，如果这时候启动了非活跃连接销毁
    _channel.EnableRead();
    if (_connected_callback) _connected_callback(shared_from_this());
}

void Connection::ReleaseInLoop() {
    //1. 修改连接状态，将其置为DISCONNECTED
    _statu = DISCONNECTED;
    //2. 移除连接的事件监控
    _channel.Remove();
    //3. 关闭描述符
    _socket.Close();
    //4. 如果当前定时器队列中还有定时销毁任务，则取消任务
    if (_loop->HasTimer(_conn_id)) CancelInactiveReleaseInLoop();
    //5. 调用关闭回调函数，避免先移除服务器管理的连接信息导致Connection被释放，再去处理会出错，因此先调用用户的回调函数
    if (_closed_callback) _closed_callback(shared_from_this());
    //移除服务器内部管理的连接信息
    if (_server_closed_callback) _server_closed_callback(shared_from_this());
}

void Connection::SendInLoop(Buffer &buf) {
    if (_statu == DISCONNECTED) return ;
    _out_buffer.WriteBufferAndPush(buf);
    if (_channel.WriteAble() == false) {
        _channel.EnableWrite();
    }
}

void Connection::ShutdownInLoop() {
    _statu = DISCONNECTING;// 设置连接为半关闭状态
    if (_in_buffer.ReadAbleSize() > 0) {
        if (_message_callback) _message_callback(shared_from_this(), &_in_buffer);
    }
    //要么就是写入数据的时候出错关闭，要么就是没有待发送数据，直接关闭
    if (_out_buffer.ReadAbleSize() > 0) {
        if (_channel.WriteAble() == false) {
            _channel.EnableWrite();
        }
    }
    if (_out_buffer.ReadAbleSize() == 0) {
        Release();
    }
}

void Connection::EnableInactiveReleaseInLoop(int sec) {
    //1. 将判断标志 _enable_inactive_release 置为true
    _enable_inactive_release = true;
    //2. 如果当前定时销毁任务已经存在，那就刷新延迟一下即可
    if (_loop->HasTimer(_conn_id)) {
        return _loop->TimerRefresh(_conn_id);
    }
    //3. 如果不存在定时销毁任务，则新增
    _loop->TimerAdd(_conn_id, sec, std::bind(&Connection::Release, this));
}

void Connection::CancelInactiveReleaseInLoop() {
    _enable_inactive_release = false;
    if (_loop->HasTimer(_conn_id)) {
        _loop->TimerCancel(_conn_id);
    }
}

void Connection::UpgradeInLoop(const Any &context,
            const ConnectedCallback &conn,
            const MessageCallback &msg,
            const ClosedCallback &closed,
            const AnyEventCallback &event) {
    _context = context;
    _connected_callback = conn;
    _message_callback = msg;
    _closed_callback = closed;
    _event_callback = event;
}

Connection::Connection(EventLoop *loop, uint64_t conn_id, int sockfd):_conn_id(conn_id), _sockfd(sockfd),
    _enable_inactive_release(false), _loop(loop), _statu(CONNECTING), _socket(_sockfd),
    _channel(loop, _sockfd) {
    _channel.SetCloseCallback(std::bind(&Connection::HandleClose, this));
    _channel.SetEventCallback(std::bind(&Connection::HandleEvent, this));
    _channel.SetReadCallback(std::bind(&Connection::HandleRead, this));
    _channel.SetWriteCallback(std::bind(&Connection::HandleWrite, this));
    _channel.SetErrorCallback(std::bind(&Connection::HandleError, this));
}

void Connection::Established() {
    _loop->RunInLoop(std::bind(&Connection::EstablishedInLoop, this));
}

void Connection::Send(const char *data, size_t len) {
    //外界传入的data，可能是个临时的空间，我们现在只是把发送操作压入了任务池，有可能并没有被立即执行
    //因此有可能执行的时候，data指向的空间有可能已经被释放了。
    Buffer buf;
    buf.WriteAndPush(data, len);
    _loop->RunInLoop(std::bind(&Connection::SendInLoop, this, std::move(buf)));
}

void Connection::Shutdown() {
    _loop->RunInLoop(std::bind(&Connection::ShutdownInLoop, this));
}

void Connection::Release() {
    _loop->QueueInLoop(std::bind(&Connection::ReleaseInLoop, this));
}

void Connection::EnableInactiveRelease(int sec) {
    _loop->RunInLoop(std::bind(&Connection::EnableInactiveReleaseInLoop, this, sec));
}

void Connection::CancelInactiveRelease() {
    _loop->RunInLoop(std::bind(&Connection::CancelInactiveReleaseInLoop, this));
}

void Connection::Upgrade(const Any &context, const ConnectedCallback &conn, const MessageCallback &msg,
                 const ClosedCallback &closed, const AnyEventCallback &event) {
    _loop->AssertInLoop();
    _loop->RunInLoop(std::bind(&Connection::UpgradeInLoop, this, context, conn, msg, closed, event));
}

#endif // CONNECTION_IMPL_HPP