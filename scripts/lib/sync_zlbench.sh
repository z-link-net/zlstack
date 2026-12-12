#!/usr/bin/env bash
# lib/sync_zlbench.sh
# 发压机侧 zlbench 引擎同步：按内容哈希比对，只有不一致才 scp，并在拷完后回读校验。
#
# 为什么不能只判「存在」：原逻辑是 `test -x /usr/local/bin/zlbench` 失败才安装，于是这台
# 发压机上的引擎一旦装过就永不更新，后续所有压测都在跑旧引擎而输出看着正常。
# 后果是确定性的而非理论上的：zlbench 的 HTTP/1.1 闭环在不识别服务端 `Connection: close`
# 的版本里，每次服务端收链（nginx keepalive_requests 默认 1000）必丢 1 个请求，
# requests_failed 恒 > 0；而 run_6ip_multi_bench.sh 的 SLA 判定是 `total_errs == 0` 零容忍，
# 于是被压侧（zlstack）毫无故障也会被判 FAIL。
#
# 用法：source 本文件后调用 `sync_zlbench_to <host>`；依赖 ZLBENCH_BIN / SSH_CMD / SSH_BIND_IP。
# 返回 0：远端引擎与本次构建一致（或本就一致，无需拷贝），可继续用 zlbench；
# 返回 1：无法对齐（本地未构建 / 拷贝或校验失败），调用方应回退到 wrk / h2load 等备选引擎，
#         而不是拿着旧引擎的数据做门禁判定。

sync_zlbench_to() {
    local host="${1:?sync_zlbench_to: host required}"
    local bin="${ZLBENCH_BIN:?sync_zlbench_to: ZLBENCH_BIN required}"
    local ssh_cmd="${SSH_CMD:-ssh}"
    local scp_opts=(-o StrictHostKeyChecking=no)
    [[ -n "${SSH_BIND_IP:-}" ]] && scp_opts+=(-o "BindAddress=${SSH_BIND_IP}")
    local remote_path="/usr/local/bin/zlbench"

    if [[ ! -f "$bin" ]]; then
        echo "[WARN] 本地未构建 zlbench（$bin），${host} 无法同步引擎" >&2
        return 1
    fi

    local local_sum remote_sum
    local_sum="$(sha256sum "$bin" | cut -d' ' -f1)"
    # 远端不存在时 sha256sum 输出为空，走下面的拷贝分支
    remote_sum="$($ssh_cmd "root@${host}" "sha256sum ${remote_path} 2>/dev/null | cut -d' ' -f1" 2>/dev/null || true)"

    if [[ -n "$remote_sum" && "$remote_sum" == "$local_sum" ]]; then
        echo "[OK] ${host}: zlbench 引擎与本地一致 (${local_sum:0:12})"
        return 0
    fi

    if [[ -n "$remote_sum" ]]; then
        echo "[*] ${host}: 远端引擎为旧版 (${remote_sum:0:12} != ${local_sum:0:12})，重新安装"
    else
        echo "[*] ${host}: 远端无 zlbench，安装本地构建"
    fi

    if ! scp "${scp_opts[@]}" "$bin" "root@${host}:${remote_path}" >/dev/null 2>&1; then
        echo "[WARN] ${host}: zlbench 同步失败（scp），备选引擎继续，勿用旧引擎数据做门禁" >&2
        return 1
    fi
    # scp 成功不等于内容一致（同名文件被占用 / 半传），回读校验再判定
    remote_sum="$($ssh_cmd "root@${host}" "sha256sum ${remote_path} 2>/dev/null | cut -d' ' -f1" 2>/dev/null || true)"
    if [[ "$remote_sum" != "$local_sum" ]]; then
        echo "[WARN] ${host}: 同步后校验不一致 (${remote_sum:0:12})，改用备选引擎" >&2
        return 1
    fi
    echo "[OK] ${host}: zlbench 引擎已对齐 (${local_sum:0:12})"
    return 0
}
