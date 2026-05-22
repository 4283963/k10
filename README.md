# kube-drift

Kubernetes 配置漂移检测与自愈工具，支持多云环境。

## 功能特性

- 🔍 **配置漂移检测**: 对比集群中实际运行的配置与 Git 仓库中的期望状态
- ☁️ **多云支持**: 支持 AWS EKS、GCP GKE、Azure AKS 和本地集群
- 🔧 **自动自愈**: 发现漂移后自动应用正确配置
- 📊 **多格式输出**: 支持 text、table、json、yaml 等输出格式
- 🔔 **通知集成**: 支持 Slack、邮件等通知方式

## 模块架构

```
kube-drift/
├── src/
│   ├── main.rs              # 主入口和 CLI 处理
│   ├── cli.rs               # 命令行参数定义
│   ├── types.rs             # 共享类型定义
│   ├── config_loader/       # 配置加载模块
│   │   ├── mod.rs
│   │   ├── config.rs        # 配置结构体
│   │   └── loader.rs        # 配置加载器
│   ├── drift_detector/      # 漂移检测模块
│   │   ├── mod.rs
│   │   ├── k8s_client.rs    # K8s API 客户端
│   │   ├── diff_engine.rs   # 差异对比引擎
│   │   ├── git_reader.rs    # Git 仓库读取
│   │   ├── detector.rs      # 检测器主逻辑
│   │   └── cloud_provider/  # 云厂商 SDK 封装
│   │       ├── mod.rs
│   │       ├── aws.rs
│   │       ├── gcp.rs
│   │       └── azure.rs
│   └── remediation_engine/  # 自愈引擎模块
│       ├── mod.rs
│       ├── executor.rs      # K8s 配置执行器
│       ├── strategies.rs    # 修复策略
│       ├── notifier.rs      # 通知发送
│       └── engine.rs        # 自愈引擎主逻辑
└── examples/
    └── config.yaml          # 示例配置文件
```

## 安装

```bash
# 从源码构建
cargo build --release

# 安装到系统
cargo install --path .
```

## 快速开始

### 1. 创建配置文件

复制示例配置并修改：

```bash
cp examples/config.yaml config.yaml
```

### 2. 检查所有集群的配置漂移

```bash
# 检查所有集群
kube-drift check --cluster all

# 检查指定集群
kube-drift check --cluster production-aws --cluster production-gcp

# 指定命名空间
kube-drift check --cluster all --namespace default --namespace production

# 输出 JSON 格式
kube-drift check --cluster all --format json --output report.json
```

### 3. 自动修复漂移

```bash
# 试运行（不实际修改）
kube-drift remediate --cluster all --dry-run

# 自动应用修复
kube-drift remediate --cluster all --yes
```

### 4. 其他命令

```bash
# 验证配置文件
kube-drift validate

# 列出配置的集群
kube-drift list

# 管理 Git 缓存
kube-drift git sync
kube-drift git status
kube-drift git clear
```

## 配置说明

### 集群配置

支持的云厂商：
- `aws`: Amazon EKS
- `gcp`: Google GKE
- `azure`: Azure AKS
- `on-prem`: 本地/私有集群

### 修复策略

- `replace`: 完全替换资源配置
- `merge`: 合并配置（默认）
- `annotate`: 仅添加注解标记

## 使用示例

```bash
# 基本使用流程
kube-drift validate                    # 验证配置
kube-drift check --cluster all         # 检测漂移
kube-drift remediate --cluster all     # 修复漂移
```

## 开发

```bash
# 运行测试
cargo test

# 代码检查
cargo clippy

# 构建
cargo build
```

## License

MIT
