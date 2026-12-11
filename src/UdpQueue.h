#ifndef _MY_ASYNC_UDP_QUEUE_H_
#define _MY_ASYNC_UDP_QUEUE_H_

#include "lwip/ip_addr.h"
#include "lwip/pbuf.h"

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <mutex>

/// @brief 数据报元信息（每个槽位一条）
struct UdpMeta {
    ip_addr_t addr{};      // 收：源地址 / 发：目的地址
    uint16_t  port{0};     // 收：源端口 / 发：目的端口
    uint16_t  len{0};      // 正文实际长度，恒 ≤ 槽位容量
};

/// @brief 出队视图：直接指向环内槽位
struct UdpSlot {
    uint8_t*       data{nullptr};
    const UdpMeta* meta{nullptr};

    bool Valid() const { return data != nullptr; }
};


/// @brief 定长数据报环形队列
/// @note  满就丢弃（Push 返回 false）不阻塞协议栈；
///        由调用方决定是自旋还是等下一次唤醒。
class UdpQueue {
public:
    UdpQueue() = default;
    ~UdpQueue() { Deinit(); }

    UdpQueue(const UdpQueue&)            = delete;
    UdpQueue& operator=(const UdpQueue&) = delete;

    /// @brief 分配 buf 并重置读写游标
    /// @note 重复调用会先换掉旧 arena（End → 再次 Begin 时复用上个容量）
    bool Init(size_t capacity, size_t max_len)
    {
        if (capacity == 0 || max_len == 0 || max_len > 0xFFFF) return false;

        // 先分配成功再切换：失败时保持原队列可用
        auto* buf = static_cast<uint8_t*>(std::malloc(capacity * max_len));
        auto* metas = static_cast<UdpMeta*>(std::calloc(capacity, sizeof(UdpMeta)));
        if (!buf || !metas) {
            std::free(buf);
            std::free(metas);
            return false;
        }

        std::lock_guard<std::mutex> lk(mtx_);
        std::free(buf_);
        std::free(metas_);
        buf_    = buf;
        metas_    = metas;
        capacity_ = capacity;
        max_len_  = max_len;
        head_ = tail_ = count_ = 0;
        return true;
    }

    /// @brief 释放 buf（析构 / 改容量时调用）
    /// @warning 调用前必须确保没有在飞的 Peek 视图，否则会悬空
    void Deinit()
    {
        std::lock_guard<std::mutex> lk(mtx_);
        std::free(buf_);
        std::free(metas_);
        buf_    = nullptr;
        metas_    = nullptr;
        capacity_ = 0;
        max_len_  = 0;
        head_ = tail_ = count_ = 0;
    }

    /// @brief 检查当前udp数据报环形队列是否就绪
    bool Ready() const
    {
        std::lock_guard<std::mutex> lk(mtx_);
        return buf_ != nullptr;
    }

    /// @brief 获取当前udp数据报环形队列容量
    size_t Capacity() const
    {
        std::lock_guard<std::mutex> lk(mtx_);
        return capacity_;
    }

    /// @brief 获取单个数据报大小上限
    size_t MaxLen() const
    {
        std::lock_guard<std::mutex> lk(mtx_);
        return max_len_;
    }

    /// @brief 获取当前udp数据报环形队列中数据报数量
    size_t Size() const
    {
        std::lock_guard<std::mutex> lk(mtx_);
        return count_;
    }

    /// @brief 以copy方式入队一段连续数据
    bool Push(const ip_addr_t& addr, uint16_t port, const void* data, size_t len)
    {
        if (!data || len == 0) return false;

        std::lock_guard<std::mutex> lk(mtx_);
        if (!buf_ || len > max_len_ || count_ >= capacity_) return false;

        const size_t idx = tail_;
        std::memcpy(buf_ + idx * max_len_, data, len);
        metas_[idx].addr = addr;
        metas_[idx].port = port;
        metas_[idx].len  = static_cast<uint16_t>(len);
        tail_ = (tail_ + 1) % capacity_;
        ++count_;
        return true;
    }

    /// @brief 以copy方式入队一条pbuf链
    /// @note 本函数不负责pbuf_free的释放
    bool PushPbuf(const ip_addr_t& addr, uint16_t port, pbuf* p)
    {
        if (!p) return false;
        const size_t len = p->tot_len;

        std::lock_guard<std::mutex> lk(mtx_);
        if (!buf_ || len == 0 || len > max_len_ || count_ >= capacity_) return false;

        const size_t idx = tail_;
        if (static_cast<size_t>(pbuf_copy_partial(p, buf_ + idx * max_len_,
                                                  static_cast<uint16_t>(len), 0)) != len) {
            return false;
        }
        metas_[idx].addr = addr;
        metas_[idx].port = port;
        metas_[idx].len  = static_cast<uint16_t>(len);
        tail_ = (tail_ + 1) % capacity_;
        ++count_;
        return true;
    }

    /// @brief 查看队首槽位，不出队、不拷贝
    UdpSlot Peek()
    {
        UdpSlot slot;
        std::lock_guard<std::mutex> lk(mtx_);
        if (!buf_ || count_ == 0) return slot;

        slot.data = buf_ + head_ * max_len_;
        slot.meta = &metas_[head_];
        return slot;
    }

    /// @brief 出队：与 Peek 配对，只推进游标
    void Release()
    {
        std::lock_guard<std::mutex> lk(mtx_);
        if (!buf_ || count_ == 0) return;
        head_ = (head_ + 1) % capacity_;
        --count_;
    }

    /// @brief 清除所有数据，重置游标
    void Clear()
    {
        std::lock_guard<std::mutex> lk(mtx_);
        head_ = tail_ = 0;
        count_ = 0;
    }

private:
    mutable std::mutex mtx_;
    uint8_t*           buf_{nullptr};       // 数据缓冲区
    UdpMeta*           metas_{nullptr};     // 槽位元信息
    size_t             capacity_{0};        // 队列容量（槽位数）
    size_t             count_{0};           // 当前积压数
    size_t             max_len_{0};         // 单个报文最大长度
    size_t             head_{0};            // 队首索引（FO）
    size_t             tail_{0};            // 队尾索引（FI）
};

#endif  // _MY_ASYNC_UDP_QUEUE_H_
