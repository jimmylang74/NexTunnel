# NexTunnel

基于 gRPC + HTTP/2 + TLS 1.3 的安全隧道系统，用于将家庭本地大模型 API 通过 VPS 安全代理到外部访问。

## 架构说明

```
┌─────────────────┐         ┌─────────────────┐         ┌─────────────────┐
│   Client Agent  │◄──mTLS──►│  Gateway Server │◄──mTLS──►│   Home Agent    │
│  (Windows/Ubuntu)│         │   (HK VPS)      │         │  (Home Ubuntu)  │
│                 │         │                 │         │                 │
│ 本地透明代理     │         │ 身份认证/路由    │         │ 主动连接VPS     │
│ OpenAI兼容API   │         │ 多节点管理      │         │ 转发到本地后端   │
└─────────────────┘         └─────────────────┘         └─────────────────┘
        │                           │                           │
        ▼                           ▼                           ▼
  本地端口监听              节点注册表/隧道调度           本地模型服务
  (如 :8080)                                     (模型API :8080)
```

### 核心组件

| 组件 | 运行位置 | 职责 |
|------|----------|------|
| **Home Agent** | 家庭服务器 | 主动连接 VPS，转发本地模型 API |
| **Gateway Server** | 海外 VPS | 身份认证、隧道管理、请求路由 |
| **Client Agent** | 外部客户端 | 提供本地透明 API 代理 |

### 技术特点

- **协议**: gRPC + HTTP/2 + TLS 1.3
- **认证**: 双向 TLS (mTLS)，ECDSA P-256 证书
- **传输**: 原始 TCP 字节流，支持任意协议（包括 SSE 流式输出）
- **多路复用**: 单条 gRPC 流承载多个并发隧道连接
- **跨平台**: 支持 Linux/Windows，amd64/arm64 架构

## 快速开始

### 1. 构建

```bash
# 安装依赖
go mod download

# 生成证书并构建所有平台
make build

# 仅构建当前平台
make build-local
```

构建产物在 `dist/` 目录：
```
dist/
├── linux-amd64/
│   ├── gateway
│   └── tunnel-agent
├── linux-arm64/
├── windows-amd64/
│   ├── gateway.exe
│   └── tunnel-agent.exe
└── windows-arm64/
```

### 2. 部署 Gateway（VPS）

```bash
# 上传 gateway 二进制和配置到 VPS
scp dist/linux-amd64/gateway root@vps:/opt/nextunnel/
scp configs/gateway.example.yaml root@vps:/opt/nextunnel/gateway.yaml

# 在 VPS 上编辑配置
vim /opt/nextunnel/gateway.yaml

# 启动
cd /opt/nextunnel
./gateway --config gateway.yaml

# 后台运行
./gateway --config gateway.yaml --daemon
```

### 3. 部署 Home Agent（家庭服务器）

```bash
# 上传 tunnel-agent 和配置
scp dist/linux-amd64/tunnel-agent user@home:/opt/nextunnel/
scp configs/home.example.yaml user@home:/opt/nextunnel/tunnel-agent.yaml

# 编辑配置，修改 vps_address 和 backends
vim /opt/nextunnel/tunnel-agent.yaml

# 启动
cd /opt/nextunnel
./tunnel-agent --config tunnel-agent.yaml
```

### 4. 部署 Client Agent（本地）

```bash
# 上传 tunnel-agent
scp dist/windows-amd64/tunnel-agent.exe C:\nextunnel\

# 首次运行（自动拉取节点信息并生成配置）
tunnel-agent.exe --vps YOUR_VPS_IP:9001

# 后续运行（读取自动生成的配置）
tunnel-agent.exe
```

## 配置说明

### Gateway 配置 (gateway.yaml)

```yaml
node_port: 9000          # Home Agent 连接端口
client_port: 9001        # Client Agent 连接端口
log_file: /var/log/nextunnel/gateway.log
daemon: false
```

### Home Agent 配置 (tunnel-agent.yaml)

```yaml
role: home
node_name: home-01                    # 节点名称
vps_address: YOUR_VPS_IP:9000        # Gateway 地址
backends:
  - name: model-api
    address: 192.0.2.10:8080        # 本地模型 API
  - name: git-service
    address: 192.0.2.20:3000        # Git 服务
log_file: /var/log/nextunnel/home-agent.log
daemon: false
```

### Client Agent 配置 (tunnel-agent.yaml)

首次运行自动生成：
```yaml
role: client
client_name: nexTunnel-client         # 构建时生成
vps_address: YOUR_VPS_IP:9001        # Gateway 地址
proxies:                              # 从节点拉取
  - node_name: home-01
    backend_name: model-api
    local_addr: 0.0.0.0:8080         # 本地监听
  - node_name: home-01
    backend_name: git-service
    local_addr: 0.0.0.0:3000
log_file: nextunnel-client.log
daemon: false
```

## 证书管理

### 证书结构

- **根 CA**: 有效期 20 年，用于签发节点证书
- **节点证书**: 有效期 10 年，ECDSA P-256
- **嵌入方式**: 证书编译进二进制，无需外部证书文件

### 手动生成证书

```bash
# 生成根 CA
./bin/certgen init --ca-dir certs/ca/

# 签发 Gateway 证书
./bin/certgen issue --ca-dir certs/ca/ --out-dir certs/gateway/ \
    --type gateway --name gateway

# 签发 Agent 证书
./bin/certgen issue --ca-dir certs/ca/ --out-dir certs/agent/ \
    --type agent --name home-01
```

## 开发

### 项目结构

```
NexTunnel/
├── cmd/
│   ├── gateway/          # Gateway 入口
│   ├── tunnel-agent/     # Agent 入口（home/client）
│   └── certgen/          # 证书生成工具
├── internal/
│   ├── pb/               # gRPC 生成代码
│   ├── config/           # 配置加载
│   ├── certs/            # 证书嵌入和 TLS
│   ├── gateway/          # Gateway 服务器逻辑
│   ├── agent/            # Agent 逻辑（home/client）
│   └── log/              # 日志系统
├── proto/
│   └── tunnel.proto      # gRPC 服务定义
├── configs/              # 配置示例
├── scripts/              # 构建脚本
└── dist/                 # 构建产物
```

### 重新生成 Proto

```bash
make proto
```

### 运行测试

```bash
make test
```

## 安全说明

1. **私钥保护**: 构建完成后，`certs/` 目录应安全删除或妥善保存
2. **CA 保密**: 根 CA 私钥 (`ca.key`) 是最高机密，泄露后可伪造任意节点证书
3. **证书轮换**: 节点证书 10 年有效期，建议定期轮换
4. **网络隔离**: Gateway 应配置防火墙，仅开放必要端口

## License

MIT License - 详见 [LICENSE](LICENSE)
