# ========================================================
# GDB 调试脚本 - TimerWheel Use-After-Free 问题定位
# 使用方法: gdb -x debug_commands.gdb ./reproduce_bug
# ========================================================

# 让程序在崩溃时停在现场
set print pretty on
set pagination off

# === 方法1: 在关键函数入口下断点 ===
b TimerWheelBuggy::TimerAdd
b TimerTask::~TimerTask
b TimerWheelBuggy::RemoveTimer
b TimerWheelBuggy::~TimerWheelBuggy

# === 方法2: 在 TimerTask 析构中查看 who-called ===
# 这能帮我们追踪 _release 回调的调用链路

# 先打印程序中的 TimerAdd 调用，确认定时器添加到 _wheel 中
r

echo ====== 程序已运行到第一个断点 ======\n

# 继续执行到 ~TimerWheelBuggy
c
echo ====== 到达 ~TimerWheelBuggy ======\n
bt
echo ====== 查看 _timers 和 _wheel 的地址 ======\n
print &_timers
print &_wheel

# 单步执行析构函数
n
echo ====== 已完成 ~TimerWheelBuggy 函数体 ======\n
echo ====== 接下来执行成员析构... ======\n

# 继续到 TimerTask 析构
c
echo ====== TimerTask 析构中 ======\n
bt

# 打印 _release 函数指针
print _release

# 继续到 RemoveTimer
c
echo ====== RemoveTimer 被调用 ======\n
bt
echo ====== 此时查看 _timers 状态（已销毁！） ======\n

# 此时 _timers 已被释放 - 尝试访问会触发 ASan
continue

quit
