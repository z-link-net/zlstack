# joint_debug/ — AF_XDP 联调与探针

| 脚本 | 用途 |
|---|---|
| `run_app_runtime_v2.sh` | 联调主入口：启动 zlstackd 并在控制面 UDS 注册，拉起 zlwebserver |
| `http_probe.sh` | 用户态 HTTP 探针，绕过内核验证 AF_XDP 收发连通性 |

## 约定

- 联调成功标准是「XDP 已挂载 + UDS 注册完成 + 用户态能收发」，**不是** `ss -lntp` 是否出现监听端口。
- 调试顺序：XDP 挂载/redirect map → zlstackd/zlwebserver UDS 注册 → 用户态 HTTP 响应 → 压测。
- 统一入口：`./scripts/zlstack.sh run joint_debug/run_app_runtime_v2.sh`。
