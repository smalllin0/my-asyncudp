#include <cstdio>
#include <cstring>
#include <mutex>
#include <new>
#include <atomic>
#include <cstddef>
#include "AsyncUdp.h"
#include "UdpQueue.h"
#include "LwipUdp.h"
#include "esp_log.h"
#include "my_background.h"
#include "sdkconfig.h"
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "lwip/ip.h"        
#include "lwip/pbuf.h"



#define TAG "AsyncUdp"


// 单个数据报的默认容量上限
static constexpr size_t kPacketMaxDefault = CONFIG_ASYNC_UDP_PACKET_MAX;

/// @brief 内部实现
struct AsyncUdp::Impl {
    char                    worker_name_[9]{};     // 后台任务名："udp<监听端口>"
    uint16_t                port_{0};              // 监听端口
    ip_addr_t               ip_{};                 // 监听IP
    udp_pcb*                pcb_{nullptr};         // UDP协议控制块

    UdpQueue*               rx_{nullptr};          // 接收队列
    UdpQueue*               tx_{nullptr};          // 发送队列
    size_t                  packet_max_;           // 单个数据包容量限制

    std::atomic<bool>       stopping_{false};      // 正在停止标志
    std::atomic<bool>       worker_running_{false};// 是否有工作task存在（排队或运行中）
    std::atomic<bool>       worker_active_{false}; // 后台正在处理
    std::atomic<uint8_t>    worker_nodes_{0};      // 后台task节点数
    std::atomic<void*>      worker_task_{nullptr}; // 正在执行的任务句柄

    std::mutex              mutex_;                 // 行化"后台发送"与"End 摘除 pcb" / SetBroadcast

    UdpPacketCb             on_packet_{nullptr};  void* on_packet_arg_{nullptr};
    UdpErrorCb              on_error_{nullptr};   void* on_error_arg_{nullptr};
};

/// @brief 设置后台工作名（udp + 端口）
static void MakeWorkerName(char* buf, size_t max_len, uint16_t port)
{
    std::snprintf(buf, max_len, "udp%u", static_cast<unsigned>(port));
}



// ============================================================
// 构造 / 析构
// ============================================================

AsyncUdp::AsyncUdp(uint16_t port) : AsyncUdp(ip_addr_any, port)
{}

AsyncUdp::AsyncUdp(const ip_addr_t& addr, uint16_t port)
    : impl_(new Impl())
{
    impl_->ip_ = addr;
    impl_->port_ = port;
    impl_->packet_max_ = kPacketMaxDefault;
    MakeWorkerName(impl_->worker_name_, sizeof(impl_->worker_name_), port);
}

AsyncUdp::~AsyncUdp()
{
    End();
    ReleaseBuffers();
}

/// @brief 初始化缓冲区
bool AsyncUdp::InitBuffers()
{
    if (!impl_->rx_) {
        impl_->rx_ = new (std::nothrow) UdpQueue();
        if (!impl_->rx_) return false;
    }
    if (!impl_->tx_) {
        impl_->tx_ = new (std::nothrow) UdpQueue();
        if (!impl_->tx_) return false;
    }

    // End()再次启用不重新分配
    if (!impl_->rx_->Ready() &&
        !impl_->rx_->Init(CONFIG_ASYNC_UDP_RX_QUEUE_DEPTH, impl_->packet_max_)) {
        return false;
    }
    if (!impl_->tx_->Ready() &&
        !impl_->tx_->Init(CONFIG_ASYNC_UDP_TX_QUEUE_DEPTH, impl_->packet_max_)) {
        return false;
    }
    return true;
}

/// @brief 释放缓冲区
void AsyncUdp::ReleaseBuffers()
{
    // 出队视图直接指向环内 arena，必须等工作棒退出后才能 free。
    // 若在本回调里销毁对象，等自己就是死锁 —— 只能记一条日志后放手。
    if (impl_->worker_active_.load(std::memory_order_acquire)) {
        if (xTaskGetCurrentTaskHandle() == impl_->worker_task_) {
            ESP_LOGW(TAG, "业务回调内销毁对象：接收缓冲可能被回卷，请先 End 再延后 delete");
        } else {
            for (int i = 0; i < 500 && impl_->worker_active_.load(std::memory_order_acquire); ++i) {
                vTaskDelay(pdMS_TO_TICKS(1));
            }
        }
    }

    delete impl_->rx_;
    impl_->rx_ = nullptr;
    delete impl_->tx_;
    impl_->tx_ = nullptr;
}

/// @brief 设置最大包大小（字节）
/// @note 必须在 Begin 之前调用：arena 按此值分配。
///       只发 DNS 这类小报文时设成 512，可把两条队列从 ~12KB 压到 ~4KB。
bool AsyncUdp::SetPacketMax(size_t bytes)
{
    if (impl_->pcb_) {
        ESP_LOGE(TAG, "SetPacketMax 只能在 Begin 之前调用");
        return false;
    }
    if (bytes == 0 || bytes > 0xFFFF) return false;

    impl_->packet_max_ = bytes;

    if (impl_->rx_) impl_->rx_->Deinit();
    if (impl_->tx_) impl_->tx_->Deinit();
    return true;
}

/// @brief 获取当前最大包大小（字节）
size_t AsyncUdp::PacketMax() const 
{ 
    return impl_->packet_max_; 
}

/// @brief 启动服务
bool AsyncUdp::Begin()
{
    return Begin(impl_->ip_, impl_->port_);
}

/// @brief 设置端口并启动服务
bool AsyncUdp::Begin(uint16_t port)
{
    impl_->port_ = port;
    return Begin();
}
/// @brief 绑定指定地址与端口并启动
/// @note 允许 End 之后再次 Begin，队列会复用
bool AsyncUdp::Begin(const ip_addr_t& addr, uint16_t port)
{
    if (impl_->pcb_) {
        ESP_LOGE(TAG, "启动失败：已在运行（本地端口 %u）", static_cast<unsigned>(LocalPort()));
        return false;
    }

    if (port == 0) {
        ESP_LOGE(TAG, "启动失败：必须指定固定端口（不支持临时端口）");
        return false;
    }

    if (!impl_->on_packet_) {
        ESP_LOGW(TAG, "未设置 OnPacket：收到的数据报会被直接丢弃");
    }

    if (!InitBuffers()) {
        ESP_LOGE(TAG, "启动失败：收发缓冲分配失败"
                      "（单包上限 %u，收 %u / 发 %u 包）",
                 static_cast<unsigned>(impl_->packet_max_),
                 static_cast<unsigned>(CONFIG_ASYNC_UDP_RX_QUEUE_DEPTH),
                 static_cast<unsigned>(CONFIG_ASYNC_UDP_TX_QUEUE_DEPTH));
        return false;
    }

    impl_->ip_ = addr;
    impl_->port_ = port;
    MakeWorkerName(impl_->worker_name_, sizeof(impl_->worker_name_), impl_->port_);

    impl_->stopping_.store(false, std::memory_order_release);
    impl_->worker_running_.store(false, std::memory_order_release);


    struct BeginMsg {
        AsyncUdp* self;
        err_t     err;
    } msg{this, ERR_OK};

    auto err = UdpApiCall(&msg, [](void* ctx) -> err_t {
        auto* m    = static_cast<BeginMsg*>(ctx);
        auto* self = m->self;

        auto* pcb = udp_new_ip_type(IPADDR_TYPE_ANY);
        if (!pcb) {
            m->err = ERR_MEM;
            return m->err;
        }

        m->err = udp_bind(pcb, &self->impl_->ip_, self->impl_->port_);
        if (m->err != ERR_OK) {
            udp_remove(pcb);
            return m->err;
        }

        udp_recv(pcb, &AsyncUdp::RecvCb, self);

        self->impl_->pcb_ = pcb;
        return ERR_OK;
    });

    if (err != ERR_OK) {
        ESP_LOGE(TAG, "启动失败：绑定端口 %u 失败（err=%d%s）",
                 static_cast<unsigned>(impl_->port_), static_cast<int>(err),
                 err == ERR_USE ? "，端口已被占用" : "");
        return false;
    }

    ESP_LOGI(TAG, "服务已启动：本地端口 %u", static_cast<unsigned>(LocalPort()));
    return true;
}

/// @brief 停止接收并摘除 pcb（队列保留，供下次 Begin 复用）
void AsyncUdp::End()
{
    if (!impl_->pcb_) return;

    // 1. 设置停止标志，丢弃之后到达的数据报
    impl_->stopping_.store(true, std::memory_order_release);

    // 2. 清除未执行的后台任务，设置 worker 状态为停止
    //    Clear 现在会同时给"正在执行的那一个"打 cancelled 标：它从 Run() 返回
    //    true 时重排被丢弃、节点就地析构（DropWorker 交还标记）。也就是 Clear
    //    之后该名字不会再有下一轮，不必再反复"清一次 + 给它一拍"。
    auto& bg = MyBackground::GetInstance();
    bg.Clear(impl_->worker_name_);
    if (!bg.OnBackgroundThread()) {
        // 等"节点还有没有"而不是"标记交还没交还"：任务收尾会先撒手再复查，
        // 只看标记会在它还在 DispatchRx / FlushTx 时提前放行。
        // 现在剩下的只有"当前这一棒收尾"，即 ≤1 轮。
        int wait_ms = 0;
        while (impl_->worker_nodes_.load(std::memory_order_acquire) != 0) {
            if (++ wait_ms > 500) {
                ESP_LOGW(TAG, "等待 worker 收尾超时，仍有 %u 棒未析构",
                         (unsigned)impl_->worker_nodes_.load(std::memory_order_relaxed));
                break;
            }
            vTaskDelay(pdMS_TO_TICKS(1));
        }
    }
    impl_->worker_running_.store(false, std::memory_order_release);

    {
        // 3. 与后台发送串行：保证没有 in-flight 的 udp_sendto 拿着这个 pcb
        std::lock_guard<std::mutex> lock(impl_->mutex_);

        if (impl_->pcb_) {
            struct EndMsg { udp_pcb* pcb; } msg{ impl_->pcb_ };
            UdpApiCall(&msg, [](void* ctx) -> err_t {
                auto* m = static_cast<EndMsg*>(ctx);
                udp_recv(m->pcb, nullptr, nullptr);   // 先摘回调再摘 pcb
                udp_remove(m->pcb);
                return ERR_OK;
            });
            impl_->pcb_ = nullptr;
        }
    }

    // 4. 清除数据
    if (impl_->rx_) impl_->rx_->Clear();
    if (impl_->tx_) impl_->tx_->Clear();

    ESP_LOGI(TAG, "已停止");
}

bool AsyncUdp::IsRunning() const 
{ 
    return impl_->pcb_ != nullptr; 
}

/// @brief 当前绑定的本地端口；未运行（Begin 之前 / End 之后）返回 0
/// @note 端口在 Begin 时确定，运行期不变，直接读这个值就是真实端口
uint16_t AsyncUdp::LocalPort() const 
{ 
    return impl_->pcb_ ? impl_->port_ : 0; 
}

// ============================================================
// 后台任务
// ============================================================

/// @brief 唤醒后台任务
bool AsyncUdp::WakeWorker()
{
    if (impl_->stopping_.load(std::memory_order_acquire)) return false;

    if (impl_->worker_running_.exchange(true, std::memory_order_acq_rel)) return true;

    // 先计数再排队：节点可能在 Schedule 返回前就被后台跑完并析构
    impl_->worker_nodes_.fetch_add(1, std::memory_order_acq_rel);

    if (!MyBackground::GetInstance().Schedule(
        impl_->worker_name_,
        &AsyncUdp::WorkerRun,
        &AsyncUdp::WorkerDrop,
        this)) 
    {
        impl_->worker_nodes_.fetch_sub(1, std::memory_order_acq_rel);
        impl_->worker_running_.store(false, std::memory_order_release);
        ESP_LOGE(TAG, "调度 %s 失败", impl_->worker_name_);
        return false;
    }
    return true;
}

/// @brief 收/发队列是否还有待处理数据报
bool AsyncUdp::HasPending() const
{
    return (impl_->rx_ && impl_->rx_->Size() > 0) || (impl_->tx_ && impl_->tx_->Size() > 0);
}

/// @brief 后台任务主函数
/// @return true = 这一轮没干完（或交还标记的瞬间又来了包），重排本节点；
///         false = 干完退场，worker_running_ 已交还
/// @note worker_running_ 整趟持有：重排期间新来的包由这一棒自己接着处理，
///       不会再排一棒和它抢同一批数据报。
bool AsyncUdp::WorkerRun(void* arg)
{
    auto* self = static_cast<AsyncUdp*>(arg);
    if (!self) return false;

    self->impl_->worker_task_.store(static_cast<void*>(xTaskGetCurrentTaskHandle()), std::memory_order_release);
    self->impl_->worker_active_.store(true, std::memory_order_release);

    self->DispatchRx();
    self->FlushTx();

    bool again = false;
    if (self->impl_->stopping_.load(std::memory_order_acquire)) {
        // 停止中：不重排（End 会清队列，这里再跑就是碰已释放的缓冲）。
        // 标记交给析构时的 WorkerDrop 交还
        again = false;
    } else if (self->HasPending()) {
        again = true;                                   // 还有积压：直接重排
    } else {
        self->impl_->worker_running_.store(false, std::memory_order_release);
        // 交还标记的瞬间可能正好有包进来：复查一次并抢回，避免"位置上了没人扫"
        if (self->HasPending() &&
            !self->impl_->worker_running_.exchange(true, std::memory_order_acq_rel)) {
            again = true;
        }
    }

    // impl_->worker_active_ 最后才撤：ReleaseBuffers 靠它判断"缓冲是否还有人在用"
    self->impl_->worker_active_.store(false, std::memory_order_release);
    self->impl_->worker_task_.store(nullptr, std::memory_order_release);
    return again;
}

/// @brief 后台任务析构函数：最后一个节点消失时交还"已有一棒"的标记
/// @note 不能无条件清零 —— 收尾时 WorkerRun 会 store(false) 再复查抢回，
///       这段窗口里 WakeWorker 可能已经排了新的一棒，清掉就抹了别人的标记。
/// @note 节点退场必然"跑过"（重排的还会跑多轮），没有需要区分的执行状态。
void AsyncUdp::WorkerDrop(void* arg)
{
    auto* self = static_cast<AsyncUdp*>(arg);
    if (!self) return;

    if (self->impl_->worker_nodes_.fetch_sub(1, std::memory_order_acq_rel) == 1) {
        self->impl_->worker_running_.store(false, std::memory_order_release);
    }
}

/// @brief 分发接收到的数据包到相应业务回调
void AsyncUdp::DispatchRx()
{
    if (!impl_->rx_) return;

    for (;;) {
        UdpSlot slot = impl_->rx_->Peek();
        if (!slot.Valid()) return;

        // 回调在后台线程、锁外执行：里面可以放心再次 SendTo / End。
        // data 就是环内槽位，回调可以原地改写（DNS 就是这么用的）。
        if (impl_->on_packet_) {
            impl_->on_packet_(
                impl_->on_packet_arg_, 
                slot.data, 
                slot.meta->len,
                slot.meta->addr, 
                slot.meta->port
            );
        }
        impl_->rx_->Release();
    }
}


/// @brief 将发送队列中的数据包发送出去
void AsyncUdp::FlushTx()
{
    if (!impl_->tx_) return;

    err_t first_err = ERR_OK;
    bool  has_err   = false;

    {
        std::lock_guard<std::mutex> lock(impl_->mutex_);

        for (;;) {
            UdpSlot slot = impl_->tx_->Peek();
            if (!slot.Valid()) break;

            if (!impl_->pcb_) {                       
                impl_->tx_->Release();
                continue;
            }

            struct SendMsg {
                udp_pcb*         pcb;
                const uint8_t*   data;
                size_t           len;
                const ip_addr_t* to;
                uint16_t         port;
                err_t            err;
            } msg{impl_->pcb_, slot.data, slot.meta->len, &slot.meta->addr, slot.meta->port, ERR_OK};

            // pbuf 必须在 lwIP 线程里分配：内存池不是线程安全的
            auto err = UdpApiCall(&msg, [](void* ctx) -> err_t {
                auto* m = static_cast<SendMsg*>(ctx);

                auto* p = pbuf_alloc(PBUF_TRANSPORT, static_cast<u16_t>(m->len), PBUF_RAM);
                if (!p) {
                    m->err = ERR_MEM;
                    return m->err;
                }
                if (pbuf_take(p, m->data, static_cast<u16_t>(m->len)) != ERR_OK) {
                    pbuf_free(p);
                    m->err = ERR_MEM;
                    return m->err;
                }

                m->err = udp_sendto(m->pcb, p, m->to, m->port);
                pbuf_free(p);
                return m->err;
            });

            impl_->tx_->Release();

            if (err != ERR_OK && !has_err) {
                has_err   = true;
                first_err = err;
            }
        }
    }

    // 错误回调
    if (has_err && impl_->on_error_) {
        impl_->on_error_(impl_->on_error_arg_, first_err);
    }
}

/// @brief LWIP 回调
/// @note 在LWIP线程中调用
void AsyncUdp::RecvCb(void* arg, udp_pcb* /*pcb*/, pbuf* p, const ip_addr_t* addr, uint16_t port)
{
    auto* self = static_cast<AsyncUdp*>(arg);

    if (!p) return; 
    if (!self || !addr) {
        pbuf_free(p);
        return;
    }


    auto drop = self->impl_->stopping_.load(std::memory_order_acquire) || !self->impl_->rx_ || !self->impl_->on_packet_;

    if (!drop && self->impl_->rx_->PushPbuf(*addr, port, p)) {
        pbuf_free(p);
        self->WakeWorker();
        return;
    }

    pbuf_free(p);
}

// ============================================================
// 回调
// ============================================================

/// @brief 数据包接收回调设置
void AsyncUdp::OnPacket(UdpPacketCb cb, void* arg) 
{ 
    impl_->on_packet_ = cb; 
    impl_->on_packet_arg_ = arg; 
}
/// @brief 错误回调设置
void AsyncUdp::OnError(UdpErrorCb cb, void* arg)   
{ 
    impl_->on_error_  = cb; 
    impl_->on_error_arg_  = arg; 
}

// ============================================================
// 发送
// ============================================================

/// @brief 异步入队一个数据报，由后台任务投递到 lwIP
/// @return false 表示未启动 / 长度超限 / 发送队列已满
/// @note 可在任意线程调用，包括 OnPacket 回调内部。
///       返回 true 只代表"已入队"，不代表已发出；发送结果看 OnError。
bool AsyncUdp::SendTo(const ip_addr_t& addr, uint16_t port, const void* data, size_t len)
{
    if (!data || len == 0) return false;

    if (!impl_->pcb_ || !impl_->tx_) return false;

    if (len > impl_->packet_max_) {
        ESP_LOGD(TAG, "数据报 %u 字节超过上限 %u，已丢弃", static_cast<unsigned>(len), static_cast<unsigned>(impl_->packet_max_));
        return false;
    }

    if (!impl_->tx_->Push(addr, port, data, len)) return false;

    WakeWorker();
    return true;
}

/// @brief 异步入队一个数据报，由后台任务投递到 lwIP
/// @return false 表示未启动 / 长度超限 / 发送队列已满
/// @note 可在任意线程调用，包括 OnPacket 回调内部。
///       返回 true 只代表"已入队"，不代表已发出；发送结果看 OnError。
/// @note ip 可为点分十进制的串，如 "192.168.1.1"
bool AsyncUdp::SendTo(const char* ip, uint16_t port, const void* data, size_t len)
{
    ip_addr_t addr;
    if (!ip || !ipaddr_aton(ip, &addr)) {
        ESP_LOGW(TAG, "地址解析失败：%s", ip ? ip : "(null)");
        return false;
    }
    return SendTo(addr, port, data, len);
}

/// @brief 发往受限广播地址 255.255.255.255:port
/// @note 当 lwIP 开启 IP_SOF_BROADCAST 时需先 SetBroadcast(true)，否则会被协议栈过滤
bool AsyncUdp::SendBroadcast(uint16_t port, const void* data, size_t len)
{
    // 广播地址 255.255.255.255：lwIP 会按路由表选出口并置广播 MAC
    ip_addr_t bcast = IPADDR4_INIT(0xFFFFFFFFu);
    return SendTo(bcast, port, data, len);
}

/// @brief 打开 / 关闭 pcb 的 SO_BROADCAST
bool AsyncUdp::SetBroadcast(bool on)
{
    std::lock_guard<std::mutex> lk(impl_->mutex_);
    if (!impl_->pcb_) return false;

    struct OptMsg {
        udp_pcb* pcb;
        bool     on;
    } msg{impl_->pcb_, on};

    const err_t err = UdpApiCall(&msg, [](void* ctx) -> err_t {
        auto* m = static_cast<OptMsg*>(ctx);
#if IP_SOF_BROADCAST
        if (m->on) {
            ip_set_option(m->pcb, SOF_BROADCAST);
        } else {
            ip_clear_option(m->pcb, SOF_BROADCAST);
        }
#else
        // lwIP 未开启 IP_SOF_BROADCAST 时不校验发送权限，广播默认可用
        (void)m;
#endif
        return ERR_OK;
    });
    return err == ERR_OK;
}
