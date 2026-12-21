#!/usr/bin/env bash
# benchmark_ciphers.sh — TLS 加密套件矩阵压测（逐套件 QPS/延迟对比）
# 用法：./scripts/bench/http/benchmark_ciphers.sh [参数]。

# 标准 --help：打印文件头说明后退出；详细用法见 scripts/zlstack.sh describe <name>。
if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    header="$(awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0")"
    printf '%s\n' "${header:-Usage: $0 [options]}"
    exit 0
fi
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ZLSTACK_ROOT="$(cd "$SCRIPT_DIR/../../.." && pwd)"
WORKSPACE_ROOT="$(cd "$ZLSTACK_ROOT/.." && pwd)"
TOML_FILE="${WORKSPACE_ROOT}/zlwebserver/zlwebserver.toml"
RESULT_LOG="/tmp/bench_ciphers_results.txt"

rm -f "$RESULT_LOG"
touch "$RESULT_LOG"

CIPHER_SUITES=("aes_128_gcm" "aes_256_gcm" "chacha20_poly1305" "sm4_gcm")

for suite in "${CIPHER_SUITES[@]}"; do
    echo "==========================================================" | tee -a "$RESULT_LOG"
    echo ">>> 测试加密套件: $suite" | tee -a "$RESULT_LOG"
    echo "==========================================================" | tee -a "$RESULT_LOG"

    # 修改 TOML 配置文件
    sed -i "s/^cipher_suite = .*/cipher_suite = \"$suite\"/" "$TOML_FILE"

    # 重启服务
    "$SCRIPT_DIR/../../ops/restart_clean.sh"

    # 验证连通性
    echo "[*] 连通性测试 (curl HTTPS)..." | tee -a "$RESULT_LOG"
    GEN1="${LOADGEN1_IP:-192.168.2.31}"
SUT_TLS="${SUT_TLS_URL:-https://${SUT_IP:-192.168.2.148}:${SUT_TLS_PORT:-8080}}"
PROBE_CODE=$(ssh "root@${GEN1}" "curl -k -s -o /dev/null -w '%{http_code}' ${SUT_TLS}/ || echo FAIL")
    echo "HTTP Status: $PROBE_CODE" | tee -a "$RESULT_LOG"

    if [[ "$PROBE_CODE" == "200" ]]; then
        for c in 100 200; do
            echo "--- 并发 C=$c 压测 (10s) ---" | tee -a "$RESULT_LOG"
            ssh "root@${GEN1}" "wrk -t 4 -c $c -d 10s --latency ${SUT_TLS}/" | tee -a "$RESULT_LOG"
            sleep 2
        done
    else
        echo "警告: 加密套件 $suite 握手未成功 (发压端客户端可能不支持或协商受限)" | tee -a "$RESULT_LOG"
    fi
    echo "" | tee -a "$RESULT_LOG"
done

# 还原默认配置为后量子混合 mlkem768_x25519
sed -i 's/^cipher_suite = .*/cipher_suite = "mlkem768_x25519"/' "$TOML_FILE"
"$SCRIPT_DIR/../../ops/restart_clean.sh"

echo "=== 全部 Cipher Suite 压测完毕 ===" | tee -a "$RESULT_LOG"
