#ifndef MY_ASYNC_UDP_LWIPUDP_H_
#define MY_ASYNC_UDP_LWIPUDP_H_

#include "lwip/err.h"
#include "lwip/udp.h"
#include "lwip/priv/tcpip_priv.h"


/// @brief 以同步方式把函数注入 lwIP 线程执行
/// @param ctx 传给 fn 的上下文
/// @param fn  在 lwIP 线程内执行，其返回值原样成为 UdpApiCall 的返回值
/// @return fn 的返回值；进不了 lwIP 线程时返回投递错误
extern err_t UdpApiCall(void* ctx, err_t (*fn)(void* ctx));

#endif /* MY_ASYNC_UDP_LWIPUDP_H_ */
