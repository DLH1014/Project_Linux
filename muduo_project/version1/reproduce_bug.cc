/*
 * TimerWheel 析构 Use-After-Free 复现程序
 *
 * 这个程序模拟了 TimerWheel 中 _wheel 和 _timers 声明顺序错误导致的崩溃。
 *
 * 核心问题：
 *   C++ 以声明的逆序销毁成员。
 *   如果 _wheel 声明在 _timers 之前（错误顺序），
 *   则 _timers 先被销毁，然后 _wheel 销毁时释放 shared_ptr，
 *   导致 TimerTask 析构 → 调用 RemoveTimer → 访问已销毁的 _timers → Use-After-Free
 *
 * 编译（带 AddressSanitizer）：
 *   g++ -std=c++11 -fsanitize=address -g -O0 -o reproduce_bug reproduce_bug.cc -lpthread
 *
 * 运行：
 *   ./reproduce_bug
 *
 * 观察 ASan 报错。
 */

#include <iostream>
#include <vector>
#include <unordered_map>
#include <memory>
#include <functional>

// ===== 模拟 EventLoop 的简单任务队列 =====
class EventLoop {
public:
    // 简单的 RunInLoop，直接执行
    void RunInLoop(const std::function<void()>& cb) {
        cb();
    }
};

// ===== 模拟 TimerTask（与项目代码结构一致） =====
using TaskFunc = std::function<void()>;
using ReleaseFunc = std::function<void()>;

class TimerTask {
private:
    uint64_t _id;
    uint32_t _timeout;
    bool _canceled;
    TaskFunc _task_cb;
    ReleaseFunc _release;
public:
    TimerTask(uint64_t id, uint32_t delay, const TaskFunc& cb)
        : _id(id), _timeout(delay), _task_cb(cb), _canceled(false) {}

    ~TimerTask() {
        std::cout << "  [~TimerTask] id=" << _id << " 开始析构" << std::endl;
        if (_canceled == false) {
            std::cout << "  [~TimerTask] id=" << _id << " 执行回调" << std::endl;
            _task_cb();
        }
        std::cout << "  [~TimerTask] id=" << _id << " 调用 _release" << std::endl;
        _release();  // 这会调用 RemoveTimer，访问 _timers
        std::cout << "  [~TimerTask] id=" << _id << " 析构完成" << std::endl;
    }

    void Cancel() { _canceled = true; }
    void SetRelease(const ReleaseFunc& cb) { _release = cb; }
    uint32_t DelayTime() { return _timeout; }
};

// ===== 错误版本的 TimerWheel（有 Bug） =====
// _wheel 声明在 _timers 之前 → _timers 先被析构 → Use-After-Free
class TimerWheelBuggy {
private:
    using WeakTask = std::weak_ptr<TimerTask>;
    using PtrTask = std::shared_ptr<TimerTask>;

    int _tick;
    int _capacity;

    // 有 Bug 的声明顺序！！！
    // _wheel 声明在 _timers 之前
    // 根据 C++ 规则：后声明的先析构
    // 所以析构顺序是：_timers → _wheel
    // 当 _wheel 析构释放 shared_ptr 时，_timers 已经没了！
    std::vector<std::vector<PtrTask>> _wheel;    // [声明在前] → 后析构
    std::unordered_map<uint64_t, WeakTask> _timers;  // [声明在后] → 先析构 !!!

private:
    void RemoveTimer(uint64_t id) {
        std::cout << "  [RemoveTimer] 访问 _timers, id=" << id << std::endl;
        auto it = _timers.find(id);
        if (it != _timers.end() && it->second.expired()) {
            std::cout << "  [RemoveTimer] 擦除 _timers 条目" << std::endl;
            _timers.erase(it);
        }
        std::cout << "  [RemoveTimer] 完成" << std::endl;
    }

public:
    TimerWheelBuggy(int capacity = 60)
        : _capacity(capacity), _tick(0), _wheel(capacity) {
        std::cout << "[TimerWheelBuggy] 构造完成" << std::endl;
    }

    ~TimerWheelBuggy() {
        std::cout << "\n========== [~TimerWheelBuggy] 开始析构 ==========" << std::endl;
        std::cout << "[~TimerWheelBuggy] _wheel 中还有 " << _wheel[_tick].size() << " 个任务" << std::endl;
        std::cout << "[~TimerWheelBuggy] _timers 中还有 " << _timers.size() << " 个条目" << std::endl;
        std::cout << "[~TimerWheelBuggy] 即将析构 _wheel...（_timers 将在 _wheel 之后析构）" << std::endl;
        // 此时 _wheel 开始析构 → 触发 TimerTask 析构 → RemoveTimer → 访问已销毁的 _timers
        std::cout << "[~TimerWheelBuggy] _wheel 析构中（等待 TimerTask 析构）..." << std::endl;
    }

    void TimerAdd(uint64_t id, uint32_t delay, const TaskFunc& cb) {
        PtrTask pt(new TimerTask(id, delay, cb));
        pt->SetRelease(std::bind(&TimerWheelBuggy::RemoveTimer, this, id));
        int pos = (_tick + delay) % _capacity;
        _wheel[pos].push_back(pt);
        _timers[id] = WeakTask(pt);
        std::cout << "[TimerAdd] id=" << id << " 添加到位置 " << pos << std::endl;
    }

    // 模拟 tick 前进
    void Tick() {
        _tick = (_tick + 1) % _capacity;
        std::cout << "[Tick] 前进到 " << _tick << std::endl;
    }
};

// ===== 修复版本的 TimerWheel（无 Bug） =====
// _timers 声明在 _wheel 之前 → _timers 后析构 → 安全
class TimerWheelFixed {
private:
    using WeakTask = std::weak_ptr<TimerTask>;
    using PtrTask = std::shared_ptr<TimerTask>;

    int _tick;
    int _capacity;

    // 正确的声明顺序！
    // _timers 声明在 _wheel 之前
    // 析构顺序：_wheel → _timers
    // _wheel 析构时触发 TimerTask 析构，此时 _timers 还在
    std::unordered_map<uint64_t, WeakTask> _timers;  // [声明在前] → 后析构
    std::vector<std::vector<PtrTask>> _wheel;        // [声明在后] → 先析构

private:
    void RemoveTimer(uint64_t id) {
        std::cout << "  [RemoveTimer] 访问 _timers, id=" << id << std::endl;
        auto it = _timers.find(id);
        if (it != _timers.end() && it->second.expired()) {
            std::cout << "  [RemoveTimer] 擦除 _timers 条目" << std::endl;
            _timers.erase(it);
        }
        std::cout << "  [RemoveTimer] 完成" << std::endl;
    }

public:
    TimerWheelFixed(int capacity = 60)
        : _capacity(capacity), _tick(0), _wheel(capacity) {
        std::cout << "[TimerWheelFixed] 构造完成" << std::endl;
    }

    ~TimerWheelFixed() {
        std::cout << "\n========== [~TimerWheelFixed] 开始析构 ==========" << std::endl;
        std::cout << "[~TimerWheelFixed] _wheel 中还有 " << _wheel[_tick].size() << " 个任务" << std::endl;
        std::cout << "[~TimerWheelFixed] _timers 中还有 " << _timers.size() << " 个条目" << std::endl;
        std::cout << "[~TimerWheelFixed] 即将析构 _wheel...（_timers 在 _wheel 之后析构，安全）" << std::endl;
    }

    void TimerAdd(uint64_t id, uint32_t delay, const TaskFunc& cb) {
        PtrTask pt(new TimerTask(id, delay, cb));
        pt->SetRelease(std::bind(&TimerWheelFixed::RemoveTimer, this, id));
        int pos = (_tick + delay) % _capacity;
        _wheel[pos].push_back(pt);
        _timers[id] = WeakTask(pt);
        std::cout << "[TimerAdd] id=" << id << " 添加到位置 " << pos << std::endl;
    }

    void Tick() {
        _tick = (_tick + 1) % _capacity;
    }
};

int main() {
    std::cout << "==========================================" << std::endl;
    std::cout << "= 测试 1：Buggy 版本（错误声明顺序）      =" << std::endl;
    std::cout << "==========================================" << std::endl;
    {
        TimerWheelBuggy tw(60);
        tw.TimerAdd(1001, 1, []() { std::cout << "  [回调] 任务 1001 执行!" << std::endl; });
        tw.TimerAdd(1002, 2, []() { std::cout << "  [回调] 任务 1002 执行!" << std::endl; });
        tw.Tick();
        // 此时 tw 离开作用域，开始析构
        // 1. _timers 先析构（声明在后）
        // 2. _wheel 析构 → 释放 shared_ptr → TimerTask 析构 → _release → RemoveTimer
        // 3. RemoveTimer 访问 _timers → 已销毁 → Use-After-Free → 崩溃
        std::cout << "\n[main] 作用域结束，tw 即将析构..." << std::endl;
    }
    std::cout << "\n[main] Buggy 版本结束（如果看到这行说明没崩溃，但可能已经踩脏内存）" << std::endl;

    std::cout << "\n\n==========================================" << std::endl;
    std::cout << "= 测试 2：Fixed 版本（正确声明顺序）       =" << std::endl;
    std::cout << "==========================================" << std::endl;
    {
        TimerWheelFixed tw(60);
        tw.TimerAdd(2001, 1, []() { std::cout << "  [回调] 任务 2001 执行!" << std::endl; });
        tw.TimerAdd(2002, 2, []() { std::cout << "  [回调] 任务 2002 执行!" << std::endl; });
        // 此时 tw 离开作用域，开始析构
        // 1. _wheel 先析构（声明在后）→ TimerTask 析构
        // 2. _release → RemoveTimer 时，_timers 仍然存活
        // 3. _timers 最后析构 → 安全
        std::cout << "\n[main] 作用域结束，tw 即将析构..." << std::endl;
    }
    std::cout << "\n[main] Fixed 版本正常结束！" << std::endl;

    return 0;
}
