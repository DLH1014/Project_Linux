#ifndef __MUTEX_HPP
#define __MUTEX_HPP
#include <iostream>

class Mutex
{
public:
    Mutex()
    {
        pthread_mutex_init(&_mutex, nullptr);
    }
    void Lock()
    {
        pthread_mutex_lock(&_mutex);
    }
    pthread_mutex_t *GetMutex()
    {
        return &_mutex;
    }
    void Unlock()
    {
        pthread_mutex_unlock(&_mutex);
    }
    ~Mutex()
    {
        pthread_mutex_destroy(&_mutex);
    }

private:
    pthread_mutex_t _mutex;
};
class MutexGuard
{
public:
    MutexGuard(Mutex &lock) : _lock(lock)
    {
        _lock.Lock();
    }
    ~MutexGuard()
    {
        _lock.Unlock();
    }

private:
    Mutex &_lock;
};
#endif