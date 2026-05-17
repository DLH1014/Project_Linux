#include "mq_broker.hpp"

int main()
{
    bitmq::Server server(8086, "./data/");
    server.start();
    return 0;
}