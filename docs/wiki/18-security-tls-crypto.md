# 18 安全与 TLS 加密

> zlstack 生态的加密/TLS 能力分布在 zlcore 和 zlstack-abi 两个层，本页梳理加密/TLS 能力面（2026-10-30 核查）。

## 1. 架构总览

```
应用层 (zlwebserver)  /  QUIC 协议库 (zlquic，被 zlcore 引用)
    │  zlcore.impl.tls_*
    ▼
zlcore 加密模块 (zlcore/src/impl/tls/)
    │  sm_crypto.zig    —— SM3/SM4-GCM/HKDF/ML-KEM-768
    │  tls_record.zig   —— TLS 1.3 record 层加解密
    │  tls_handshake.zig —— TLS 1.3 握手状态机
    │  sw_engine.zig    —— 统一 TLS 引擎入口
    ▼
zlcore traits.crypto (zlcore/src/traits/crypto.zig)
    │  AEAD / Hash / HMAC / HKDF / KeyExchange 抽象
    ▼
zlstack-abi tls_offload.zig
    │  TlsCipherType 枚举（含 sm4_gcm / mlkem768_x25519）
    │  IPC 消息 set_tls_crypto (15号)
```

## 2. 支持的密码套件

### 2.1 标准 TLS 1.3 套件

| 套件 | AEAD | 密钥交换 | 实现 |
|------|------|----------|------|
| `tls_aes_128_gcm_sha256` | AES-128-GCM | X25519 | `std.crypto.aead.aes_gcm.Aes128Gcm` |
| `tls_aes_256_gcm_sha384` | AES-256-GCM | X25519 | `std.crypto.aead.aes_gcm.Aes256Gcm` |
| `tls_chacha20_poly1305_sha256` | ChaCha20-Poly1305 | X25519 | `std.crypto.aead.chacha_poly.ChaCha20Poly1305` |

### 2.2 国密套件

| 套件 | AEAD | 密钥交换 | 哈希 | 实现文件 |
|------|------|----------|------|----------|
| `tls_sm4_gcm_sm3` | SM4-GCM | SM2（规划中） | SM3 | [zlcore/src/impl/tls/sm_crypto.zig](../../../zlcore/src/impl/tls/sm_crypto.zig) |

SM4-GCM 实现：
- SM3 哈希（256-bit 摘要，国标 GM/T 0004-2012）
- SM4-GCM AEAD（国标 GB/T 38640-2020）
- SM3-HKDF（基于 HMAC-SM3 的密钥导出）

### 2.3 后量子套件

| 套件 | AEAD | 密钥交换 | 哈希 | 状态 |
|------|------|----------|------|------|
| `tls_mlkem768_x25519_sha256` | AES-128-GCM | ML-KEM-768 + X25519 混合 | SHA-256 | 辅助函数已实现 |

ML-KEM-768（NIST FIPS 203）+ X25519 混合密钥交换，抗量子计算攻击。

## 3. TLS 1.3 实现

### 3.1 Record 层

[zlcore/src/impl/tls/tls_record.zig](../../../zlcore/src/impl/tls/tls_record.zig)：

- `encryptRecord(key, nonce, plaintext, aad) [N]u8` —— TLS 1.3 record 加密
- `decryptRecord(key, nonce, ciphertext, aad) ![]u8` —— TLS 1.3 record 解密
- 支持上述全部密码套件（含 sm4_gcm_sm3 和 mlkem768_x25519_sha256）

### 3.2 握手状态机

[zlcore/src/impl/tls/tls_handshake.zig](../../../zlcore/src/impl/tls/tls_handshake.zig)：

- `processClientHello(msg) !ServerHelloParams` —— 解析 ClientHello，选择套件
- `buildServerHello(params) []u8` —— 构建 ServerHello
- HKDF-SHA256 / HKDF-SM3 密钥导出（`hkdfExpandLabel`，comptime len）
- X25519 ECDHE 密钥交换

### 3.3 软件引擎

[zlcore/src/impl/tls/sw_engine.zig](../../../zlcore/src/impl/tls/sw_engine.zig)：

- `serverRead(conn, data) !void` —— 直接调用 `Sm4Gcm.decrypt` / `Aes128Gcm.decrypt`
- 不再 passthrough，真实解密
- 支持运行时套件切换

## 4. zlcore traits 抽象

[zlcore/src/traits/crypto.zig](../../../zlcore/src/traits/crypto.zig) 定义加密原语抽象：

| Trait | 方法 | 默认实现 |
|-------|------|----------|
| `AEAD` | `encrypt` / `decrypt` | `default_crypto.zig`（AES-128-GCM/AES-256-GCM/ChaCha20-Poly1305） |
| `Hash` | `hash` / `hmac` | SHA-256 / SM3 |
| `HKDF` | `extract` / `expand` / `expandLabel` | HKDF-SHA256 / HKDF-SM3 |
| `KeyExchange` | `generate` / `derive` | X25519 / ML-KEM-768 |

## 5. 硬件 TLS 卸载契约

[zlstack-abi/src/tls_offload.zig](../../../zlstack-abi/src/tls_offload.zig) 定义 `TlsCipherType` 枚举：

| 值 | 套件 | 说明 |
|----|------|------|
| 0 | `none` | 无卸载 |
| 1 | `aes_128_gcm` | AES-128-GCM |
| 2 | `aes_256_gcm` | AES-256-GCM |
| 3 | `chacha20_poly1305` | ChaCha20-Poly1305 |
| 4 | `sm4_gcm` | SM4-GCM（国密） |
| 5 | `mlkem768_x25519` | ML-KEM-768 + X25519（后量子） |

IPC 消息 `set_tls_crypto`（IpcMsgType 第 15 号）允许 App 向 zlstack 传递 TLS 密钥材料，由网卡硬件 Inline TLS 卸载加解密。当前为契约定义阶段，zlstack 侧实现为后续规划。

## 6. QUIC 加密

zlquic 的加密原语由 zlcore 通过 `CryptoProvider` 接口注入：

| 组件 | 文件 | 说明 |
|------|------|------|
| CryptoProvider | [zlquic/src/crypto_provider.zig](../../../zlquic/src/crypto_provider.zig) | 接口定义 |
| 适配实现 | [zlcore/src/impl/quic/quic_crypto.zig](../../../zlcore/src/impl/quic/quic_crypto.zig) | 基于 traits.crypto 的 QUIC 加密适配 |
| ngtcp2 集成 | [zlquic/src/engine/ngtcp2/crypto.zig](../../../zlquic/src/engine/ngtcp2/crypto.zig) | ngtcp2 回调绑定 |

QUIC 使用初始密钥（Initial Keys）→ 临时密钥（Handshake Keys）→ 1-RTT 密钥三阶段密钥演进，`updateKeyCallback` 负责密钥轮换（退出前 `@memset` 清零敏感材料）。

## 7. 安全约束

- **密钥清零**：`updateKeyCallback` 中 `new_rx_key` / `new_tx_key` 退出前 `@memset` 清零（防内存残留）
- **时序安全比较**：使用 `std.crypto.timing_safe.eql`（非 `std.crypto.utils.timingSafeEql`）
- **随机数**：`zlcore/src/utils/secure_random.zig` 提供密码学安全随机字节
- **GCM 复用预计算**：`crypto_provider.zig` 的 `gcmEncryptWithCtx/gcmDecryptWithCtx` 复用预计算的 `AesEncCtx` key schedule（Ghash + modes.ctr 手工实现 GCM）

## 编写依据

- 密码套件对照 [zlcore/src/traits/tls.zig](../../../zlcore/src/traits/tls.zig) CipherSuite 枚举
- SM4/SM3 实现对照 [zlcore/src/impl/tls/sm_crypto.zig](../../../zlcore/src/impl/tls/sm_crypto.zig)
- TLS 卸载契约对照 [zlstack-abi/src/tls_offload.zig](../../../zlstack-abi/src/tls_offload.zig) TlsCipherType
- QUIC 加密对照 [zlquic/src/crypto_provider.zig](../../../zlquic/src/crypto_provider.zig) 与 [zlcore/src/impl/quic/quic_crypto.zig](../../../zlcore/src/impl/quic/quic_crypto.zig)
- Zig 0.16 注意事项：`std.crypto.Ghash`、`std.crypto.core.modes.ctr`、`std.crypto.timing_safe.eql`

---

[← 17 zlink 协议引擎](17-zlink-protocol-engine.md) · [Wiki 首页](Home.md) · [19 生态项目概览 →](19-ecosystem-projects.md)
