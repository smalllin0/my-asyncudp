# MyAsyncUdp

基于 **lwIP raw API** 的嵌入式**异步 UDP 组件**，面向 ESP-IDF 等资源受限环境。

核心设计目标与 [my-asynctcp](https://components.espressif.com/components/smallin/my-asynctcp) 一致：**lwIP tcpip 线程与业务后台线程彻底解耦**。所有 lwIP 回调只做两件事——把数据报拷进接收队列、置待办位；真正的业务回调（收包 / 错误）全部由`AsyncUdp` 的**一条后台工作棒**在 `MyBackground` 线程统一执行。因此业务侧可以在回调里做解析、分配内存、继续 `SendTo`，而不会阻塞协议栈。

---



## 目录结构

```
include/                    ← 公开头（INCLUDE_DIRS）
└── AsyncUdp.h            AsyncUdp：Begin/End、OnPacket/OnError、SendTo

src/                        ← 内部实现（PRIV_INCLUDE_DIRS）：外部编译单元看不到
├── AsyncUdp.cc           主体：生命周期、工作棒、收包派发、发送投递
├── UdpQueue.h            定长数据报环形队列（arena + 元信息，Peek/Release 出队不拷贝）
└── LwipUdp.h/.cc         tcpip_api_call 的薄封装（UdpApiCall）
```

---

## 架构与线程模型

```
        lwIP tcpip 线程                        MyBackground 线程
   ┌──────────────────────┐              ┌───────────────────────────┐
   │ udp_recv 回调         │              │ WorkerRun（"udp53"）       │
   │  ├ PushPbuf → rx 队列 │ ──唤醒──▶    │  ├ DispatchRx → OnPacket   │
   │  └ WakeWorker         │              │  └ FlushTx → UdpApiCall ───┼──▶ udp_sendto
   └──────────────────────┘              └───────────────────────────┘
                                                    ▲
   业务线程 / 定时器 / 回调 ── SendTo ──▶ tx 队列 ───┘
```

三条硬规则：

1. **lwIP 回调里不跑业务代码**。`RecvCb` 只做 `PushPbuf` + `WakeWorker`，理由和 TCP 一样：协议栈线程被阻塞，整个网络栈（含 WiFi 驱动收包）都会停摆。
2. **pcb 只在 lwIP 线程内被触碰**。`udp_new` / `udp_bind` / `udp_recv` / `udp_remove` /`pbuf_alloc` / `udp_sendto` 全部通过 `UdpApiCall`（`tcpip_api_call`）注入。
3. **业务回调不持任何内部锁**。`OnPacket` / `OnError` 都在锁外调用，所以回调里可以安全地`SendTo` 甚至 `End()`。

### 收发两条队列

UDP 没有流控，`udp_sendto` 是"能发就发、发不了返回错误"。如果 `SendTo` 直接在调用线程分配 pbuf 并发送，会有两个问题：pbuf 池非线程安全；调用线程被协议栈延迟拖住。所以 `SendTo` 只负责把数据报拷进 `tx` 队列并唤醒工作棒，真正的发送在后台线程做。

---

## 快速开始

```cpp
#include "AsyncUdp.h"

static AsyncUdp g_udp;

// 收到数据报
static void OnPacket(void* arg, uint8_t* data, size_t len,
                     const ip_addr_t& from, uint16_t from_port)
{
    // 数据只在本次回调内有效；缓冲可写，可直接原地改写后再发回，要跨任务留存请自行拷贝
    ESP_LOGI("APP", "收到 %u 字节，来自 %s:%u", (unsigned)len,
             ipaddr_ntoa(&from), (unsigned)from_port);

    // 原路回一个包（回调里可以直接 SendTo）
    g_udp.SendTo(from, from_port, data, len);
}

void StartUdp()
{
    g_udp.OnPacket(OnPacket);
    if (!g_udp.Begin(5000)) {          // 绑定 5000 端口
        ESP_LOGE("APP", "UDP 启动失败");
        return;
    }

    // 主动发给对端
    g_udp.SendTo("192.168.1.100", 5001, "hello", 5);

    // 广播
    g_udp.SendBroadcast(5001, "who", 3);
}
```

---

## API 参考

### 生命周期

| 接口 | 说明 |
| --- | --- |
| `AsyncUdp(port)` / `AsyncUdp(addr, port)` | 构造并记录要绑定的地址 / 端口（端口不能为 0） |
| `bool Begin()` | 用构造时记录的地址 / 端口启动 |
| `bool Begin(uint16_t port)` | 绑定本地端口并启动（`0` 直接返回 `false`） |
| `bool Begin(const ip_addr_t& addr, uint16_t port)` | 绑定指定地址 |
| `void End()` | 停止接收、摘除 pcb；队列保留供下次 `Begin` 复用 |
| `bool IsRunning()` | 是否已启动 |
| `uint16_t LocalPort()` | 当前绑定的端口；未运行时返回 `0` |
| `bool SetPacketMax(size_t bytes)` | 覆写单包上限（**只能在 `Begin` 之前**）。只发小报文时用它压内存 |

`Begin` 失败的可能原因：已在运行、端口为 `0`、收发缓冲分配失败（内存不足）、`udp_new` / `udp_bind` 失败（端口被占用等）。失败时返回 `false` 并打日志。

### 回调

| 接口 | 说明 |
| --- | --- |
| `void OnPacket(UdpPacketCb cb, void* arg = nullptr)` | 数据报到达 |
| `void OnError(UdpErrorCb cb, void* arg = nullptr)` | 发送失败（`udp_sendto` 返回非 `ERR_OK`） |

```cpp
using UdpPacketCb = void (*)(void* arg, uint8_t* data, size_t len, const ip_addr_t& from, uint16_t from_port);
using UdpErrorCb  = void (*)(void* arg, err_t err);
```

### 发送

| 接口 | 说明 |
| --- | --- |
| `bool SendTo(const ip_addr_t& addr, uint16_t port, const void* data, size_t len)` | 异步入队 |
| `bool SendTo(const char* ip, uint16_t port, const void* data, size_t len)` | 同上，点分十进制 |
| `bool SendBroadcast(uint16_t port, const void* data, size_t len)` | 发往 255.255.255.255 |
| `bool SetBroadcast(bool on)` | 设置 pcb 的 SOF_BROADCAST（lwIP 未开 `IP_SOF_BROADCAST` 时为空操作） |

返回 `true` 只代表**已入队**，**不代表已发出**。返回 `false` 的三种情况：未启动、长度超过`CONFIG_ASYNC_UDP_PACKET_MAX`、发送队列已满。

---

## 关键流程

### 收到一个数据报

1. lwIP 线程调 `RecvCb`
2. `PushPbuf` 把 `pbuf`（可能是链）拉平拷进 rx 队列的 arena 槽位；队列满则丢弃
3. `pbuf_free` 立即归还 lwIP 的 pbuf 池（不跨线程持有）
4. `WakeWorker()`：`worker_running_` 原子去重后，向 `MyBackground` 排一棒 `udp<监听端口>`（名字在 `Begin` 时就定死，DNS 那一路就是 `udp53`）
5. 后台线程 `DispatchRx()` 逐包 `Peek` 出槽位（不拷贝）→ 回调 `OnPacket` → 回调返回后 `Release`
6. 收尾时 `HasPending()` 还有积压（收的过程中又来了包 / 发队列没推空）就返回 `true`重排本节点，`worker_running_` 全程持有 —— 不会再排一棒和它抢同一批数据报；队列空了才交还标记退场，交还后还会复查一次、抢得回来就自己接着跑

### 发送一个数据报

1. 调用线程 `SendTo` → 校验长度 → `tx_->Push` 拷进 arena
2. `WakeWorker()` 排一棒
3. 后台线程 `FlushTx()` 在 `mutex_` 内逐包：`UdpApiCall` → lwIP 线程 `pbuf_alloc` + `pbuf_take` + `udp_sendto` + `pbuf_free`
4. 失败只记第一个错误码，**循环结束后在锁外**回调一次 `OnError`（避免持锁回调）

---

## 线程安全与调用约束

| 操作 | 可在哪些线程调用 |
| --- | --- |
| `Begin` / `End` | 任意业务线程（**不要**在 lwIP 回调里调） |
| `SendTo` / `SendBroadcast` | 任意线程，包括 `OnPacket` 回调内部 |
| `OnPacket` / `OnError` | 由后台线程调用，回调内可再次 `SendTo` / `End` |
| `LocalPort` / `IsRunning` | 任意线程（直接读内部指针，pcb 仅在 `Begin` / `End` 的同步点变化） |

**严禁**在 lwIP 回调（也就是任何 `udp_recv` 回调）里调用本组件的 `Begin` / `End`：`tcpip_api_call` 会等自己而死锁。**本组件的所有调用点都在业务线程或后台工作task上，业务侧只需要遵守这一条**。

`OnPacket` 的 `data` 指针指向**接收环里该数据报的槽位**（`Peek` 出来的，没有第二次拷贝）。它可写，`mydns` 就是直接原地把请求改写成应答再 `SendTo` 回去的。槽位在回调返回、`Release`之后即归还生产者，所以：

- 回调内 `SendTo` 安全（`SendTo` 会把内容拷进发送环）；
- 跨任务留存 / 延后发送必须自己 `memcpy`；
- 不要在回调里把 `data` 交给别的线程。

---

## 配置项

`menuconfig → Component config → MyAsyncUdp 组件配置`

| 配置项 | 默认 | 说明 |
| --- | --- | --- |
| `ASYNC_UDP_PACKET_MAX` | 1472 | 单包上限（以太网 MTU 内不分片的极限），收发共用 |
| `ASYNC_UDP_RX_QUEUE_DEPTH` | 4 | 接收队列深度（个） |
| `ASYNC_UDP_TX_QUEUE_DEPTH` | 4 | 发送队列深度（个） |

静态内存占用 ≈ `PACKET_MAX × (RX + TX)`，默认约 **11.5 KB**（`1472 × 8`），在 `Begin()` 时一次性分配；`End()` 不释放，析构时释放。

跑 DNS 这类小报文时可以 `SetPacketMax(512)`，同样的深度只要 **4 KB**（`512 × 8`）。

---

## 拷贝次数（以及"零拷贝"能做到哪一步）

一条数据报在组件里经过的拷贝：

| 阶段 | 谁在拷 | 能不能省 |
| --- | --- | --- |
| 收：`pbuf` → `rx` 槽位 | `pbuf_copy_partial`（lwIP 线程） | 可以用 `pbuf_ref` 改成引用计数，见下文 |
| 收：槽位 → 业务代码 | **没有拷贝**（`Peek` 直接给地址） | 已经省掉 |
| 发：业务缓冲 → `tx` 槽位 | `Push` 里的 `memcpy` | 需要调用方承诺缓冲生命周期才可以省 |
| 发：`tx` 槽位 → `pbuf` | `pbuf_take`（lwIP 线程） | 省不掉，`udp_sendto` 只吃 pbuf |

所以默认路径是**收 1 次、发 2 次**拷贝。原来的实现是收 2 次、发 3 次——多出来的那两次是"出队先拷进一个公共派发缓冲"，纯属浪费（还会在任务栈上多占 `PACKET_MAX` 字节）。

### 如果要做真零拷贝

**收方向的真零拷贝**：`RecvCb` 里不 `pbuf_copy_partial`，而是把 `pbuf` 的引用塞进环（`pbuf_ref`），回调拿到 `pbuf*`，用完 `pbuf_free`。可行，但代价明确：

- pbuf 池（`CONFIG_LWIP_PBUF_POOL_SIZE` 个）被队列长期占用，队列越深、池剩余越少；一旦后台线程被业务拖住，池会被队列吃干，**连 TCP 一起停摆**——这比"丢 UDP 包"严重得多。
- 收到的 pbuf 可能是链，业务侧要么自己会遍历链，要么还是得拉平（那就回到拷贝）。
- 生命周期契约变复杂：回调必须恰好 `pbuf_free` 一次，异常路径漏掉就是泄漏。

**发方向的真零拷贝**：得让 API 直接传 `pbuf*`（所有权转移），例如`SendPbufTo(addr, port, pbuf*)`，`FlushTx` 里只做 `udp_sendto` + `pbuf_free`。限制是pbuf 必须在 lwIP 线程分配（内存池非线程安全），所以调用方要么已经在 lwIP 线程，要么从收方向原样转手——正好是 DNS 这种"收什么发什么"的场景。

对一个 45～300 字节的 DNS 应答，一次 `memcpy` 在 160 MHz 的 C3 上约 0.3～2 µs，而每次收发光切 `tcpip_api_call` 就是几十 µs。**结论：小报文场景不值得为零拷贝引入pbuf 池饥饿风险**；大报文（视频 / 固件分片）才需要，那时建议改 `SendPbufTo` 这条路，而不是把接收环改成持有 pbuf。

---

## 已知限制与注意事项

1. **不做 IP 分片重组**。ESP-IDF 默认关闭 `IP_REASSEMBLY`，超过 MTU 的报文会被协议栈丢弃。需要收发大报文时，先确认 `CONFIG_LWIP_IP_REASSEMBLY`（或 lwIP `IP_REASSEMBLY`）已开启，再调大 `ASYNC_UDP_PACKET_MAX`。
2. **不保证送达**。发送成功只代表交给了 lwIP，不保证对端收到；队列满会静默丢弃。需要可靠性请在上层做重传。
3. **一个对象一个 pcb，一个端口**。同一端口只能绑定一次；需要监听多个端口就建多个 `AsyncUdp`实例（每个实例有独立的队列内存）。
4. **不支持多播加入**。当前未封装 `udp_set_multicast_*` / `igmp_joingroup`；需要时可另行添加。
5. **发送不阻塞**。`FlushTx` 一次把队列里的包全部投递，若 `udp_sendto` 持续返回 `ERR_MEM`（pbuf 池耗尽），这些包会被丢弃，不会重试。
6. `SendTo` 的数据在 `Push` 时就已拷入组件 arena，调用方无需保持缓冲区存活。
