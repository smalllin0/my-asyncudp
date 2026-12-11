idf_component_register(
    SRCS
        "src/AsyncUdp.cc"
        "src/LwipUdp.cc"
    INCLUDE_DIRS
        "include"
    PRIV_INCLUDE_DIRS       #[[ 内部头：只有本组件的 .cc 能看到 ]]
        "src"
    REQUIRES
        "lwip"
        "freertos"
        "my-background"
)
