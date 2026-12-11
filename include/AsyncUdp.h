#ifndef MY_ASYNC_UDP_H_
#define MY_ASYNC_UDP_H_

#include "lwip/err.h"
#include "lwip/ip_addr.h"
#include "lwip/udp.h"
#include <cstdint>
#include <memory>



/// @brief 数据报到达回调
using UdpPacketCb = void (*)(void* arg, uint8_t* data, size_t len, const ip_addr_t& from, uint16_t from_port);

/// @brief 协议栈错误回调（发送失败等）
using UdpErrorCb = void (*)(void* arg, err_t err);

/// @brief 基于 lwIP raw API 的异步 UDP 套接字
class AsyncUdp {
public:
    explicit AsyncUdp(uint16_t port);
    AsyncUdp(const ip_addr_t& addr, uint16_t port);
    ~AsyncUdp();

    AsyncUdp(const AsyncUdp&)            = delete;
    AsyncUdp& operator=(const AsyncUdp&) = delete;


    bool    Begin();
    bool    Begin(uint16_t port);
    bool    Begin(const ip_addr_t& addr, uint16_t port);
    void    End();
    bool    IsRunning() const;
    uint16_t LocalPort() const;
    bool    SetPacketMax(size_t bytes);
    size_t  PacketMax() const;

    void OnPacket(UdpPacketCb cb, void* arg = nullptr);
    void OnError(UdpErrorCb cb, void* arg = nullptr);

    bool SendTo(const ip_addr_t& addr, uint16_t port, const void* data, size_t len);
    bool SendTo(const char* ip, uint16_t port, const void* data, size_t len);
    bool SendBroadcast(uint16_t port, const void* data, size_t len);
    bool SetBroadcast(bool on);

private:
    static bool WorkerRun(void* arg);
    static void WorkerDrop(void* arg);
    static void RecvCb(void* arg, udp_pcb* pcb, pbuf* p, const ip_addr_t* addr, uint16_t port);

    bool WakeWorker();
    bool HasPending() const;
    bool InitBuffers();
    void ReleaseBuffers();
    void DispatchRx();
    void FlushTx();

    struct Impl;
    std::unique_ptr<Impl>   impl_;
};

#endif  // MY_ASYNC_UDP_H_
