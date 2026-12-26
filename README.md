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

**推荐使用统一重建脚本**（从根证书开始自动生成证书并交叉编译所有平台）：

```bash
# 安装依赖
go mod download

# 全量重建：生成根 CA + 所有节点证书 + 编译全部平台二进制
./scripts/rebuild-all.sh

# 复用已有 CA（若 certs/ca/ 已存在则复用，否则新建）
./scripts/rebuild-all.sh

# 强制生成全新 CA（用于完全重新部署，需重新部署所有服务）
./scripts/rebuild-all.sh --fresh

# 复用指定目录的 CA（例如复用当前部署的 CA，使新二进制兼容现有服务）
./scripts/rebuild-all.sh --ca-dir scripts/certs/ca

# 先清理旧构建产物再重建
./scripts/rebuild-all.sh --clean
```

**脚本流程**（4 步）：
1. 构建 `certgen` 证书工具
2. 准备根 CA（复用 / 新建 / 指定目录）
3. 为 4 个目标平台生成 gateway + agent 证书
4. 交叉编译全部 8 个二进制到 `dist/`

> ⚠️ **CA 一致性**：二进制内嵌了节点证书。若要让新二进制与**已部署的服务**兼容，
> 重建时必须使用相同的 CA（`--ca-dir` 指向该 CA 目录）；若生成全新 CA（`--fresh`），
> 则所有服务都需要用新证书重新部署。

**其他方式**：

```bash
# 使用 Makefile（等价于默认模式重建）
make build

# 仅构建当前平台（不生成证书，需已有 internal/certs/embedded/ 证书）
make build-local
```

> 🔒 **安全提醒**：构建出的二进制内嵌了节点私钥，**请勿公开发布**（不要上传到公共 Release）。
> 根 CA 私钥（`certs/ca/ca.key`）是最高机密，请妥善保管。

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
