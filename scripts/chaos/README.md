# chaos/ — 混沌工程与账本校验

| 脚本 | 用途 |
|---|---|
| `chaos_kill_test.sh` | 客户端 kill -9 混沌注入，验证级联清收与无泄漏自愈 |
| `chaos_app_reclaim_gate.py` | 独立 fail-closed App 强杀清收门禁（PID/连接基线/subring 断言） |
| `test_chaos_app_reclaim_gate.py` | 上述门禁的离线合同/UDS fixture 测试 |
| `lend_audit_validator.py` | `show lend-audit-json` 全池借出账本与分区守恒校验 |
| `test_lend_audit_validator.py` | 账本校验器单元测试 |

## 约定

- `chaos_kill_test.sh`、`chaos_app_reclaim_gate.py` 会向进程发送信号或 kill 进程，**仅限测试环境**。
- 两个 `test_*.py` 为离线测试，不启动服务、不访问 AF_XDP、不发送信号。

统一入口：`./scripts/zlstack.sh run chaos_kill_test.sh`。
