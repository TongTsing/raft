import ctypes
import signal
import os

# 定义 C 函数原型
libc = ctypes.CDLL('libc.so.6')

# 定义定时器回调函数
def timer_handler(signum, frame):
    print("Task executed after 3 seconds")

# 设置 SIGALRM 信号的处理函数
signal.signal(signal.SIGALRM, timer_handler)

# 创建一个定时器，3秒后触发
libc.alarm(3)

# 保持程序运行以等待信号
print("Timer started")
print(f'pid: {os.getpid()}')
while True:
    pass
