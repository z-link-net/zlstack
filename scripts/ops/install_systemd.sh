#!/usr/bin/env bash
# install_systemd.sh
# 安装 zlstackd / zlwebserver 到系统路径并启用 systemd unit。
# 设计目标：unit 不再引用仓库路径（/root/work1/...），服务以非 root 用户 zlstack 运行。
set -Eeuo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
PREFIX="${PREFIX:-/usr/local}"
CONF_DIR="${CONF_DIR:-/etc/zlstack}"
UNIT_DIR="${UNIT_DIR:-/etc/systemd/system}"
SYSCTL_DIR="${SYSCTL_DIR:-/etc/sysctl.d}"
RUN_USER="${ZLSTACK_RUN_USER:-zlstack}"
IFACE="${ZLSTACK_IFACE:-}"
DRY_RUN=0
START_SERVICE=0

usage() {
    cat <<'EOF'
install_systemd.sh — install zlstackd + zlwebserver and enable systemd units

Usage:
  ./scripts/ops/install_systemd.sh [options]

Options:
  --prefix <dir>    install prefix (default: /usr/local)
  --conf-dir <dir>  config directory (default: /etc/zlstack)
  --user <name>     service user (default: zlstack)
  --iface <name>    target NIC interface (default: auto-detect or ZLSTACK_IFACE)
  --start           enable and start services after install
  --dry-run         print actions without changing the system
  -h, --help        show this help

Prerequisites:
  zig build -Dbackend=af_xdp -Doptimize=ReleaseFast
  (cd ../zlwebserver && zig build -Doptimize=ReleaseFast -Denable-zlstack=true -Dhttp3=true -Dhttp2=true)
  ./bpf/build_bpf.sh build
EOF
}

log() { printf '[install] %s\n' "$*"; }
die() { printf '[install] ERROR: %s\n' "$*" >&2; exit 1; }
run() {
    if (( DRY_RUN )); then
        printf '+ %s\n' "$*"
    else
        "$@"
    fi
}

while (($# > 0)); do
    case "$1" in
        --prefix) PREFIX="${2:?--prefix requires a value}"; shift 2 ;;
        --conf-dir) CONF_DIR="${2:?--conf-dir requires a value}"; shift 2 ;;
        --user) RUN_USER="${2:?--user requires a value}"; shift 2 ;;
        --iface) IFACE="${2:?--iface requires a value}"; shift 2 ;;
        --start) START_SERVICE=1; shift ;;
        --dry-run) DRY_RUN=1; shift ;;
        -h|--help) usage; exit 0 ;;
        *) usage >&2; die "unknown argument: $1" ;;
    esac
done

BIN_DIR="${PREFIX}/bin"
LIB_DIR="${PREFIX}/lib/zlstack"
BPF_ROOT="${PREFIX}/lib"
DOC_DIR="${PREFIX}/share/doc/zlstack"

if (( ! DRY_RUN )) && [[ "$(id -u)" -ne 0 ]]; then
    die "must run as root (or pass --dry-run)"
fi

[[ -x "${ROOT_DIR}/zig-out/bin/zlstackd" ]] || die "missing ${ROOT_DIR}/zig-out/bin/zlstackd (run zig build first)"
if [[ ! -x "${ROOT_DIR}/../zlwebserver/zig-out/bin/zlwebserver" ]]; then
    log "WARN: zlwebserver binary not found; unit will fail until installed"
fi

if (( ! DRY_RUN )); then
    getent group "${RUN_USER}" >/dev/null || run groupadd --system "${RUN_USER}"
    id -u "${RUN_USER}" >/dev/null 2>&1 || run useradd --system --gid "${RUN_USER}" \
        --home-dir /var/lib/zlstack --shell /usr/sbin/nologin "${RUN_USER}"
    run install -d -m 0755 "${BIN_DIR}" "${LIB_DIR}" "${DOC_DIR}"
    # 配置目录由 root 持有、服务用户组可读（unit 以 User=${RUN_USER} 运行且需读取配置）。
    run install -d -m 0750 -o root -g "${RUN_USER}" "${CONF_DIR}"
    # zlwebserver.service 的 WorkingDirectory=/var/lib/zlstack；useradd --system 不会自动建目录。
    run install -d -m 0750 -o "${RUN_USER}" -g "${RUN_USER}" /var/lib/zlstack
else
    log "dry-run: would create user/group ${RUN_USER}, /var/lib/zlstack and install directories"
fi

run install -m 0755 "${ROOT_DIR}/zig-out/bin/zlstackd" "${BIN_DIR}/zlstackd"
if [[ -x "${ROOT_DIR}/../zlwebserver/zig-out/bin/zlwebserver" ]]; then
    run install -m 0755 "${ROOT_DIR}/../zlwebserver/zig-out/bin/zlwebserver" "${BIN_DIR}/zlwebserver"
fi

# 共享库（如有）与 BPF 资产：build_bpf.sh 以自身目录的上一级作为 ROOT_DIR，
# 因此脚本装到 <prefix>/lib/zlstack/，对象文件保持在 <prefix>/lib/bpf/。
if compgen -G "${ROOT_DIR}/zig-out/lib/*" >/dev/null; then
    run cp -a "${ROOT_DIR}/zig-out/lib/." "${LIB_DIR}/"
fi
run install -d -m 0755 "${BPF_ROOT}"
if [[ -d "${ROOT_DIR}/bpf" ]]; then
    run cp -a "${ROOT_DIR}/bpf" "${BPF_ROOT}/"
fi
run install -m 0755 "${ROOT_DIR}/bpf/build_bpf.sh" "${LIB_DIR}/build_bpf.sh"

for doc in CONFIG_REFERENCE.md; do
    [[ -f "${ROOT_DIR}/docs/${doc}" ]] && run install -m 0644 "${ROOT_DIR}/docs/${doc}" "${DOC_DIR}/${doc}"
done

# 仅在不存在时写入配置，避免覆盖现场调优；所有配置对服务用户组只读。
if [[ ! -f "${CONF_DIR}/zlstack.toml" ]]; then
    run install -m 0640 -o root -g "${RUN_USER}" "${ROOT_DIR}/zlstack.toml" "${CONF_DIR}/zlstack.toml"
else
    log "keep existing ${CONF_DIR}/zlstack.toml"
    run chgrp "${RUN_USER}" "${CONF_DIR}/zlstack.toml"
    run chmod 0640 "${CONF_DIR}/zlstack.toml"
fi
if [[ -f "${ROOT_DIR}/../zlwebserver/zlwebserver.toml" && ! -f "${CONF_DIR}/zlwebserver.toml" ]]; then
    run install -m 0640 -o root -g "${RUN_USER}" "${ROOT_DIR}/../zlwebserver/zlwebserver.toml" "${CONF_DIR}/zlwebserver.toml"
elif [[ -f "${CONF_DIR}/zlwebserver.toml" ]]; then
    run chgrp "${RUN_USER}" "${CONF_DIR}/zlwebserver.toml"
    run chmod 0640 "${CONF_DIR}/zlwebserver.toml"
else
    log "WARN: missing ${CONF_DIR}/zlwebserver.toml; zlwebserver.service will fail until it is provided"
fi
if [[ -z "${IFACE}" ]]; then
    # 自动探测首个非回环/非虚拟的 UP 网卡，避免硬编码网卡名
    IFACE="$(ip -o link show up 2>/dev/null | awk -F': ' '{print $2}' | awk -F'@' '{print $1}' | grep -Ev '^(lo|veth|docker|br-|virbr|tun|tap)' | head -n1 || true)"
    IFACE="${IFACE:-eth0}"
fi

if [[ ! -f "${CONF_DIR}/zlstack.env" ]]; then
    if (( DRY_RUN )); then
        log "dry-run: would write ${CONF_DIR}/zlstack.env (ZLSTACK_IFACE=${IFACE})"
    else
        cat >"${CONF_DIR}/zlstack.env" <<EOF
# zlstackd / zlwebserver 共享环境；按现场网卡与配置档调整。
ZLSTACK_IFACE=${IFACE}
ZLSTACK_QUEUES=4
ZLSTACK_RING_ENTRIES=4096
ZLSTACK_IPC_PATH=/run/zlstack/zlstack.sock
ZLSTACK_MGMT_PATH=/run/zlstack/zlstack-mgmt.sock
EOF
        chmod 0640 "${CONF_DIR}/zlstack.env"
        chown "root:${RUN_USER}" "${CONF_DIR}/zlstack.env"
    fi
else
    log "keep existing ${CONF_DIR}/zlstack.env"
    run chown "root:${RUN_USER}" "${CONF_DIR}/zlstack.env"
    run chmod 0640 "${CONF_DIR}/zlstack.env"
fi

# unit 模板来源：zlstack 仓自带 zlstackd unit；zlwebserver unit 由 zlwebserver 仓维护，
# 不再在 zlstack/scripts/ 下保留本机副本。
unit_template() {
    local unit="$1"
    local candidate
    case "${unit}" in
        zlstack.service)
            candidate="${ROOT_DIR}/scripts/zlstack.service.example"
            ;;
        zlwebserver.service)
            candidate="${ROOT_DIR}/../zlwebserver/scripts/zlwebserver.service.example"
            ;;
        *)
            die "unknown unit: ${unit}"
            ;;
    esac
    [[ -f "${candidate}" ]] || die "missing unit template: ${candidate}（zlwebserver 仓需与 zlstack 并列 checkout）"
    printf '%s\n' "${candidate}"
}

for unit in zlstack.service zlwebserver.service; do
    # 仓库只入库 .example 模板；本机适配后的同名 unit 留在本地、不入库。
    src="$(unit_template "${unit}")"
    if (( DRY_RUN )); then
        printf '+ sed (prefix=%s conf=%s user=%s) %s > %s/%s\n' \
            "${PREFIX}" "${CONF_DIR}" "${RUN_USER}" "${src}" "${UNIT_DIR}" "${unit}"
    else
        sed -e "s#/usr/local#${PREFIX}#g" \
            -e "s#/etc/zlstack#${CONF_DIR}#g" \
            -e "s/^User=.*/User=${RUN_USER}/" \
            -e "s/^Group=.*/Group=${RUN_USER}/" \
            -e "s/-o zlstack -g zlstack/-o ${RUN_USER} -g ${RUN_USER}/g" \
            "${src}" >"${UNIT_DIR}/${unit}"
        chmod 0644 "${UNIT_DIR}/${unit}"
    fi
done

run install -m 0644 "${ROOT_DIR}/scripts/sysctl/90-zlstack.conf" "${SYSCTL_DIR}/90-zlstack.conf"
(( DRY_RUN )) || run sysctl --system >/dev/null

if (( ! DRY_RUN )); then
    run systemctl daemon-reload
    run systemctl enable zlstack.service zlwebserver.service
    if (( START_SERVICE )); then
        run systemctl restart zlstack.service zlwebserver.service
    fi
    log "installed. check: systemctl status zlstack zlwebserver"
else
    log "dry-run complete"
fi
