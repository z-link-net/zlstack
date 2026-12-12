//! 操作系统接口路径的单一真源（/proc、/sys、运行期输出文件）。
//!
//! 这些字符串属于 OS/内核接口或固定运行期产物，不是业务默认值。集中在此便于审计、
//! 替换与授权；业务模块不再各自散落路径字面量。

pub const proc_net_dev = "/proc/net/dev"; // allow-hardcoded: Linux 网络接口表接口
pub const proc_net_route = "/proc/net/route"; // allow-hardcoded: Linux 路由表接口

pub const sys_class_net_operstate_fmt = "/sys/class/net/{s}/operstate"; // allow-hardcoded: 网卡状态接口
pub const sys_class_net_address_fmt = "/sys/class/net/{s}/address"; // allow-hardcoded: 网卡 MAC 接口
pub const sys_class_net_mtu_fmt = "/sys/class/net/{s}/mtu"; // allow-hardcoded: 网卡 MTU 接口

pub const sys_devices_node_online = "/sys/devices/system/node/online"; // allow-hardcoded: NUMA 节点接口
pub const sys_devices_node_cpulist_fmt = "/sys/devices/system/node/node{d}/cpulist"; // allow-hardcoded: NUMA CPU 列表接口
pub const sys_devices_node_meminfo_fmt = "/sys/devices/system/node/node{d}/meminfo"; // allow-hardcoded: NUMA 内存信息接口

pub const tmp_timeline_log = "/tmp/zlstack_timeline.log"; // allow-hardcoded: 时间线调试输出默认位置
pub const tmp_metrics_prom = "/tmp/zlstack_metrics.prom"; // allow-hardcoded: Prometheus 指标输出默认位置
pub const tmp_metrics_json = "/tmp/zlstack_metrics.json"; // allow-hardcoded: JSON 指标输出默认位置
pub const tmp_latency_json = "/tmp/zlstack_latency.json"; // allow-hardcoded: 延迟直方图输出默认位置

pub const sys_class_net_driver_dir_fmt = "/sys/class/net/{s}/device/driver"; // allow-hardcoded: 网卡驱动目录接口
pub const sys_class_net_numa_node_fmt = "/sys/class/net/{s}/device/numa_node"; // allow-hardcoded: 网卡 NUMA 接口
pub const dev_shm_prefix_fmt = "/dev/shm/zlstack_shm_{s}"; // allow-hardcoded: 共享内存段路径约定
pub const dev_shm_fmt = "/dev/shm/{s}"; // allow-hardcoded: 共享内存段路径约定
pub const dev_hugepages_fmt = "/dev/hugepages/{s}"; // allow-hardcoded: HugePages 挂载路径约定
pub const proc_pid_stat_fmt = "/proc/{d}/stat"; // allow-hardcoded: 进程状态接口
pub const proc_net_arp = "/proc/net/arp"; // allow-hardcoded: ARP 表接口
pub const proc_self_fd = "/proc/self/fd"; // allow-hardcoded: 进程 fd 接口
pub const proc_meminfo = "/proc/meminfo"; // allow-hardcoded: 内存信息接口
pub const dev_null = "/dev/null"; // allow-hardcoded: 标准空设备
pub const dev_net_tun = "/dev/net/tun"; // allow-hardcoded: TUN 设备接口
pub const bpf_xdp_stats = "/sys/fs/bpf/zlstack/xdp_stats"; // allow-hardcoded: XDP 统计 pin 默认路径
pub const dev_shm_trace = "/dev/shm/zlstack_trace"; // allow-hardcoded: trace 共享内存默认路径
pub const stats_bin: [:0]const u8 = "/var/run/zlstack/stats.bin"; // allow-hardcoded: 统计文件默认路径，可由 STATS_BIN 覆盖
