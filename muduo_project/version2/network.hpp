#ifndef NETWORK_HPP
#define NETWORK_HPP

#include "log.hpp"
#include <signal.h>

class NetWork {
    public:
        NetWork() {
            DBG_LOG("SIGPIPE INIT");
            signal(SIGPIPE, SIG_IGN);
        }
};
static NetWork nw;

#endif // NETWORK_HPP