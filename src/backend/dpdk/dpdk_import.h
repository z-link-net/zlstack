/*!
 * \file dpdk_import.h
 * \brief DPDK 头文件统一引入和宏修复
 *
 * 集中管理 DPDK 头文件的引入顺序和宏定义修复。
 * 解决 RTE_MBUF_REFCNT_ATOMIC 和 PER_LCORE 的兼容性问题，
 * 确保 Zig 编译时的 C ABI 一致性。
 */

#ifndef ZLSTACK_DPDK_IMPORT_H
#define ZLSTACK_DPDK_IMPORT_H

#define _GNU_SOURCE
#define RTE_FLOW_H_

#include <rte_config.h>
#include <rte_build_config.h>

/*
 * 在 rte_build_config.h 之后立即取消 RTE_MBUF_REFCNT_ATOMIC，
 * 必须在其他 DPDK 头文件（可能间接包含 rte_mbuf.h）之前完成此操作！
 * 目的是让 Zig 端的 mbuf 布局与 C 端一致，避免原子引用计数导致的 ABI 不匹配。
 */
#undef RTE_MBUF_REFCNT_ATOMIC

#include <rte_per_lcore.h>

/* 重新定义 PER_LCORE 宏，避免 Zig 编译时遇到复杂的 TLS（线程局部存储）语法 */
#undef RTE_DECLARE_PER_LCORE
#undef RTE_DEFINE_PER_LCORE

#define RTE_DECLARE_PER_LCORE(type, name) \
	extern type per_lcore_##name

#define RTE_DEFINE_PER_LCORE(type, name) \
	type per_lcore_##name

#include <rte_eal.h>
#include <rte_ethdev.h>
#include <rte_mempool.h>
#include <rte_mbuf.h>
#include <rte_ring.h>
#include <rte_malloc.h>
#include <rte_lcore.h>
#include <rte_launch.h>

#endif
