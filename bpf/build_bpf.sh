#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"


#ethtool -L ens16f0 combined 4

# Locate zlstack.toml
CONFIG_FILE="${ZLSTACK_CONFIG_FILE:-}"
if [ -z "$CONFIG_FILE" ]; then
    if [ -f "/etc/zlstack/zlstack.toml" ]; then
        CONFIG_FILE="/etc/zlstack/zlstack.toml"
    elif [ -f "${ROOT_DIR}/zlstack.toml" ]; then
        CONFIG_FILE="${ROOT_DIR}/zlstack.toml"
    fi
fi

# Function to parse TOML using python3 tomllib
parse_toml() {
    local key_path="$1"
    local default_val="$2"
    if [ -z "$CONFIG_FILE" ] || [ ! -f "$CONFIG_FILE" ]; then
        echo "$default_val"
        return
    fi
    python3 - "$CONFIG_FILE" "$key_path" "$default_val" <<'PY'
import sys, tomllib
config_path = sys.argv[1]
key_path = sys.argv[2]
default_val = sys.argv[3]
try:
    with open(config_path, "rb") as f:
        cfg = tomllib.load(f)
    
    parts = key_path.split('.')
    val = cfg
    for p in parts:
        val = val[p]
    print(val)
except Exception:
    print(default_val)
PY
}

usage() {
    echo "Usage:"
    echo "  $0 build                               Build BPF programs"
    echo "  $0 mount [interface] [plugin|standalone] Load and attach BPF program"
    echo "  $0 unmount [interface]                 Detach and clean up BPF program"
    echo ""
    echo "Note: If interface and mode are omitted, they will be parsed from zlstack.toml."
    echo ""
    echo "Examples:"
    echo "  $0 mount ens18 plugin"
    echo "  $0 mount"
    echo "  $0 unmount"
}

build_bpf() {
    # Compile plugin_af_xdp.c
    echo "Compiling Plugin XDP Program (plugin_af_xdp.c)..."
    clang -O2 -g -target bpf -D__TARGET_ARCH_x86 \
      -c "${ROOT_DIR}/bpf/af_xdp/plugin_af_xdp.c" \
      -o "${ROOT_DIR}/bpf/af_xdp/plugin_af_xdp.o"

    # Compile xdp_af_xdp.c
    echo "Compiling Standalone XDP Program (xdp_af_xdp.c)..."
    clang -O2 -g -target bpf -D__TARGET_ARCH_x86 \
      -c "${ROOT_DIR}/bpf/xdp_af_xdp/xdp_af_xdp.c" \
      -o "${ROOT_DIR}/bpf/xdp_af_xdp/xdp_af_xdp.o"

    echo "BPF Compilation Complete."
    echo "Output files:"
    echo " - ${ROOT_DIR}/bpf/af_xdp/plugin_af_xdp.o"
    echo " - ${ROOT_DIR}/bpf/xdp_af_xdp/xdp_af_xdp.o"
}

check_root() {
    if [ "$EUID" -ne 0 ]; then
        echo "Error: This action requires root privileges. Please run with sudo."
        exit 1
    fi
}

check_bpftool() {
    if ! command -v bpftool &> /dev/null; then
        echo "Error: bpftool is not installed. Please install bpftool first."
        exit 1
    fi
}

check_interface() {
    if ! command -v ip >/dev/null 2>&1 || ! ip link show dev "$1" >/dev/null 2>&1; then
        echo "Error: network interface '$1' does not exist."
        exit 1
    fi
}

check_pin_root() {
    local pin_root="$1"
    case "$pin_root" in
        /sys/fs/bpf/*) ;;
        *) echo "Error: refusing unsafe BPF pin root '$pin_root' (must be under /sys/fs/bpf)."; exit 1 ;;
    esac
    [[ "$pin_root" != /sys/fs/bpf/ ]] || { echo "Error: refusing to remove the BPF filesystem root."; exit 1; }
}

remove_pinned_objects() {
    local pin_root="$1"
    rm -f -- \
        "$pin_root/xdp_redirect" "$pin_root/xdp_af_xdp_prog" \
        "$pin_root/xsks_map" "$pin_root/xdp_stats" "$pin_root/xdp_config" \
        "$pin_root/xdp_ports" "$pin_root/xdp_port_owners" "$pin_root/jmp_table"
}

check_interface_attached() {
    ip -details link show dev "$1" 2>/dev/null | grep -q 'prog/xdp'
}

mount_bpf() {
    local iface="${1:-}"
    if [ -z "$iface" ]; then
        iface=$(parse_toml "network.interface" "")
        if [ -z "$iface" ]; then
            iface=$(ip -o link show up 2>/dev/null | awk -F': ' '$2 != "lo" {print $2; exit}')
        fi
    fi

    local mode="${2:-}"
    if [ -z "$mode" ]; then
        mode=$(parse_toml "af_xdp.mode" "standalone")
    fi

    local pin_root=""
    local portsmap_pin=""
    portsmap_pin=$(parse_toml "af_xdp.portsmap_pin" "/sys/fs/bpf/zlstack/xdp_ports")
    pin_root=$(dirname "$portsmap_pin")
    
    local obj_path=""
    local prog_name=""

    check_root
    check_bpftool
    check_interface "$iface"
    check_pin_root "$pin_root"
    command -v clang >/dev/null 2>&1 || { echo "Error: clang is not installed."; exit 1; }

    if [ "$mode" = "plugin" ]; then
        obj_path="${ROOT_DIR}/bpf/af_xdp/plugin_af_xdp.o"
        prog_name="xdp_redirect"
    elif [ "$mode" = "standalone" ]; then
        obj_path="${ROOT_DIR}/bpf/xdp_af_xdp/xdp_af_xdp.o"
        prog_name="xdp_af_xdp_prog"
    else
        echo "Error: Invalid mode '$mode'. Must be 'plugin' or 'standalone'."
        usage
        exit 1
    fi

    if [ ! -f "$obj_path" ]; then
        echo "Warning: Compiled BPF object not found at $obj_path. Compiling now..."
        build_bpf
    fi
    [[ -s "$obj_path" ]] || { echo "Error: BPF object is empty: $obj_path"; exit 1; }

    echo "Detaching existing XDP on $iface..."
    # 同时尝试 driver mode 和 generic mode detach，避免残留 XDP 导致 attach 失败
    bpftool net detach xdpdrv dev "$iface" 2>/dev/null || true
    ip link set dev "$iface" xdpgeneric off 2>/dev/null || true
    ip link set dev "$iface" xdpdrv off 2>/dev/null || true
    ip link set dev "$iface" xdp off 2>/dev/null || true
    if check_interface_attached "$iface"; then
        echo "Error: failed to detach existing XDP program from $iface."
        return 1
    fi
    echo "Cleaning up pinned maps at $pin_root..."
    mkdir -p -- "$pin_root"
    remove_pinned_objects "$pin_root"

    echo "Loading BPF program into kernel and pinning maps to $pin_root..."
    bpftool prog loadall "$obj_path" "$pin_root" type xdp pinmaps "$pin_root"

    echo "Attaching XDP program '$prog_name' to device $iface..."
    # 2026-07-19: ixgbe driver mode XDP redirect 到 AF_XDP socket 需要 driver mode bind
    # 但 driver mode redirect 本身不工作（rx_seen=0）。
    # 解决方案：先以 driver mode attach（让 zlstackd AF_XDP socket 正确 bind + NAPI 回调），
    # zlstackd 启动后再切换到 generic mode（start_af_xdp.sh 中执行）。
    bpftool net attach xdpdrv pinned "$pin_root/$prog_name" dev "$iface"
    bpftool prog show pinned "$pin_root/$prog_name" >/dev/null
    [[ -e "$pin_root/xsks_map" ]] || { echo "Error: XSKMAP was not pinned at $pin_root/xsks_map."; return 1; }

    # 修复：阻止同子网其他 NIC 的内核响应 XDP IP 的 ARP 请求，
    # 否则 wrk2 流量会进入内核栈（导致 RST）而不是 XDP。
    # arp_ignore=1 表示：仅在目标 IP 属于本接口时才回复 ARP。
    echo "Applying arp_ignore=1 to non-XDP interfaces (kernel must not claim $iface IPs)..."
    for other_iface in $(ls /sys/class/net/ 2>/dev/null | grep -v -E "^(lo|${iface})$"); do
        if [ -f "/proc/sys/net/ipv4/conf/${other_iface}/arp_ignore" ]; then
            echo 1 > "/proc/sys/net/ipv4/conf/${other_iface}/arp_ignore" 2>/dev/null || true
        fi
    done
    # 同时在 XDP 接口上设置 arp_announce=1，确保只用本接口 MAC 进行 ARP 通告
    if [ -f "/proc/sys/net/ipv4/conf/${iface}/arp_announce" ]; then
        echo 1 > "/proc/sys/net/ipv4/conf/${iface}/arp_announce" 2>/dev/null || true
    fi

    echo "XDP Mount Successful. Current status:"
    bpftool net list
}

unmount_bpf() {
    local iface="${1:-}"
    if [ -z "$iface" ]; then
        iface=$(parse_toml "network.interface" "")
        if [ -z "$iface" ]; then
            iface=$(ip -o link show up 2>/dev/null | awk -F': ' '$2 != "lo" {print $2; exit}')
        fi
    fi

    local pin_root=""
    local portsmap_pin=""
    portsmap_pin=$(parse_toml "af_xdp.portsmap_pin" "/sys/fs/bpf/zlstack/xdp_ports")
    pin_root=$(dirname "$portsmap_pin")

    check_root
    check_bpftool
    check_interface "$iface"
    check_pin_root "$pin_root"

    echo "Detaching XDP on $iface..."
    # 同时尝试 driver mode 和 generic mode detach
    bpftool net detach xdpdrv dev "$iface" 2>/dev/null || true
    ip link set dev "$iface" xdpgeneric off 2>/dev/null || true
    ip link set dev "$iface" xdpdrv off 2>/dev/null || true
    ip link set dev "$iface" xdp off 2>/dev/null || true
    if check_interface_attached "$iface"; then
        echo "Error: failed to detach XDP program from $iface."
        return 1
    fi
    echo "Cleaning up pinned maps at $pin_root..."
    remove_pinned_objects "$pin_root"

    echo "XDP Unmount Successful."
}

# MAIN EXECUTION
CMD="${1:-build}"

case "$CMD" in
    build)
        build_bpf
        ;;
    mount)
        mount_bpf "${2:-}" "${3:-}"
        ;;
    unmount)
        unmount_bpf "${2:-}"
        ;;
    -h|--help)
        usage
        ;;
    *)
        echo "Error: Unknown command '$CMD'."
        usage
        exit 1
        ;;
esac
