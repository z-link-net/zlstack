/*!
 * \file dpdk_full.c
 * \brief DPDK 完整初始化测试程序
 *
 * 验证 DPDK 环境抽象层（EAL）初始化、端口配置、
 * RX/TX 队列设置和内存池创建等基本功能。
 */

#include <rte_eal.h>
#include <rte_ethdev.h>
#include <rte_mempool.h>
#include <rte_mbuf.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

int main(int argc, char **argv) {
    /* 构造 EAL 命令行参数：禁用 PCI、禁用巨页、设置内存大小、使用 AF_PACKET 虚拟设备 */
    char *eal_args[] = {
        "test_dpdk",
        "--no-pci",
        "--no-huge",
        "-m", "128",
        "--vdev", "net_af_packet0,iface=ens18",
        NULL
    };
    int eal_argc = 7;

    printf("Calling rte_eal_init...\n");
    fflush(stdout);

    /* 初始化 DPDK EAL（环境抽象层） */
    int ret = rte_eal_init(eal_argc, eal_args);
    if (ret < 0) {
        printf("rte_eal_init failed: %d\n", ret);
        return 1;
    }
    printf("rte_eal_init success: %d\n", ret);

    /* 获取可用端口数量 */
    uint16_t nb_ports = rte_eth_dev_count_avail();
    printf("Available ports: %u\n", nb_ports);

    if (nb_ports == 0) {
        printf("No ports available\n");
        rte_eal_cleanup();
        return 1;
    }

    /* 创建 mbuf 内存池：2048 个 mbuf，每个 4096 字节 */
    struct rte_mempool *mbuf_pool = rte_pktmbuf_pool_create("test_pool",
        2048, 250, 0, 4096, rte_eth_dev_socket_id(0));
    if (mbuf_pool == NULL) {
        printf("Cannot create mbuf pool\n");
        rte_eal_cleanup();
        return 1;
    }
    printf("Mempool created\n");

    /* 配置以太网设备：1 个 RX 队列，1 个 TX 队列 */
    struct rte_eth_conf port_conf = {0};
    ret = rte_eth_dev_configure(0, 1, 1, &port_conf);
    if (ret < 0) {
        printf("rte_eth_dev_configure failed: %d\n", ret);
        rte_eal_cleanup();
        return 1;
    }
    printf("Port configured\n");

    /* 设置 RX 队列：512 个描述符 */
    ret = rte_eth_rx_queue_setup(0, 0, 512, rte_eth_dev_socket_id(0), NULL, mbuf_pool);
    if (ret < 0) {
        printf("rte_eth_rx_queue_setup failed: %d\n", ret);
        rte_eal_cleanup();
        return 1;
    }
    printf("RX queue setup\n");

    /* 设置 TX 队列：512 个描述符 */
    ret = rte_eth_tx_queue_setup(0, 0, 512, rte_eth_dev_socket_id(0), NULL);
    if (ret < 0) {
        printf("rte_eth_tx_queue_setup failed: %d\n", ret);
        rte_eal_cleanup();
        return 1;
    }
    printf("TX queue setup\n");

    /* 启动端口 */
    ret = rte_eth_dev_start(0);
    if (ret < 0) {
        printf("rte_eth_dev_start failed: %d\n", ret);
        rte_eal_cleanup();
        return 1;
    }
    printf("Port started\n");

    /* 停止端口并清理 EAL */
    rte_eth_dev_stop(0);
    rte_eal_cleanup();
    printf("Done\n");
    return 0;
}
