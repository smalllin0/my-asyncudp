#include "LwipUdp.h"

namespace {

    /// @brief Lwip同步调用消息结构
    struct ApiCallMsg {
        tcpip_api_call_data base{};
        void*               ctx{nullptr};
        err_t               (*cb)(void*){nullptr};
        err_t               err{ERR_OK};      // 回调内部结果
    };

} 

err_t UdpApiCall(void* ctx, err_t (*fn)(void* ctx))
{
    if (!fn) return ERR_ARG;

    ApiCallMsg msg{};
    msg.ctx = ctx;
    msg.cb  = fn;

    const err_t ret = tcpip_api_call([](tcpip_api_call_data* d) -> err_t {
        auto* m = reinterpret_cast<ApiCallMsg*>(d);
        m->err = m->cb(m->ctx);
        return ERR_OK;
    }, &msg.base);

    if (ret != ERR_OK) return ret;        
    return msg.err;
}
