# Feishu Bot 部署指南

本文档提供两种部署方案：**EKS（Kubernetes）** 和 **EC2（单实例）**，可根据现有基础设施选择。

## 方案对比

| 维度             | EKS 方案                           | EC2 方案                              |
| -------------- | -------------------------------- | ----------------------------------- |
| **入口文件**       | `app.py`                         | `app-ec2.py`                        |
| **依赖文件**       | `requirements.txt`               | `requirements.txt`（相同）              |
| **Agent 调用方式** | `boto3` SDK 直连（`devops-agent`）   | `boto3` SDK 直连（`devops-agent`），相同   |
| **飞书凭证来源**     | K8s Secret → 环境变量注入              | AWS Secrets Manager `feishu-bot` 密钥 |
| **AWS 认证**     | IRSA（ServiceAccount 绑定 IAM Role） | EC2 Instance Profile                |
| **进程管理**       | K8s Deployment（自动重启、健康检查）        | systemd（`Restart=always`）           |
| **运行环境**       | Docker 容器（Pod）                   | 直接运行 Python 进程                      |
| **网络出口**       | NAT Gateway（私有子网）                | 公有子网自带 IGW / 或私有子网 + NAT            |
| **弹性伸缩**       | K8s HPA / 手动调整 replicas          | 手动 / ASG（通常单实例足够）                   |
| **适用场景**       | 已有 EKS 集群，需要统一编排                 | 快速上线、无 K8s 基础设施                     |
| **运维复杂度**      | 中（需要管理 K8s 资源）                   | 低（一台 EC2 + systemd）                 |
| **成本**         | EKS 集群费 + NAT + 节点               | 单台 EC2 实例费用                         |

---

## 目录结构

```
devops-agent-feishubot/
├── app.py                              # Bot 源代码（EKS 版，凭证从环境变量读取）
├── app-ec2.py                          # Bot 源代码（EC2 版，凭证从 Secrets Manager 读取）
├── watchdog.sh                         # 守护脚本（EC2 版，监控进程和 WebSocket 连接）
├── Dockerfile                          # Docker 构建文件（EKS 部署用）
├── requirements.txt                    # Python 依赖（两个版本通用）
├── DEPLOY.md                           # 本文档
└── k8s/                                # K8s 资源文件（EKS 部署用）
    ├── feishu-bot-deployment.yaml      # ServiceAccount + Deployment
    └── feishu-bot-secret.yaml          # K8s Secret 模板（飞书凭证）
```

## 前置条件

### 通用前置条件

- 已安装 AWS CLI 并配置凭证
- 已在飞书开放平台创建应用，获取 App ID 和 App Secret

### 飞书应用配置（通用）

在 [飞书开放平台](https://open.feishu.cn) 中完成以下配置：

1. **应用能力** → 启用「机器人」
2. **事件与回调** → 订阅 `im.message.receive_v1`（接收消息）事件
3. **权限管理** → 申请 `im:message:receive_as_bot`（接收消息）和 `im:message:send_as_bot`（发送消息）权限
4. 将 Bot 添加到目标群聊

## 占位符说明

以下文档中的占位符需替换为实际值：

| 占位符              | 说明                   | 适用方案 | 示例                                 |
| ---------------- | -------------------- | ---- | ---------------------------------- |
| `<ACCOUNT_ID>`   | AWS 账号 ID            | 通用   | `649796199444`                     |
| `<REGION>`       | AWS 区域               | 通用   | `us-east-1`                        |
| `<CLUSTER_NAME>` | EKS 集群名              | EKS  | `eks`                              |
| `<NAMESPACE>`    | K8s 命名空间             | EKS  | `test`                             |
| `<OIDC_ID>`      | EKS OIDC Provider ID | EKS  | `152E56EBDCC00DC766FF32974D465376` |
| `<VPC_ID>`       | VPC ID               | EC2  | `vpc-0abc123`                      |
| `<SUBNET_ID>`    | 子网 ID（私有子网，需有 NAT GW） | EC2  | `subnet-0abc123`                   |

---

# 方案一：EKS 部署

---

## 步骤一：网络准备（NAT Gateway）

Feishu Bot 的 Pod 需要以下网络连通性：

| 目标                                          | 用途                  | 实现方式        |
| ------------------------------------------- | ------------------- | ----------- |
| `sts.<REGION>.amazonaws.com`                | IRSA 获取临时凭证         | NAT Gateway |
| `aidevops.<REGION>.amazonaws.com`           | 调用 DevOps Agent API | NAT Gateway |
| `open.feishu.cn` / `msg-frontier.feishu.cn` | 飞书 WebSocket 长连接    | NAT Gateway |
| `docker.io` / `registry-1.docker.io`        | 拉取 Docker Hub 镜像    | NAT Gateway |

由于飞书和 Docker Hub 都是外部服务，**NAT Gateway 是必须的**。

### 1.1 创建 Internet Gateway（如 VPC 没有）

```bash
# 创建 IGW
IGW_ID=$(aws ec2 create-internet-gateway --region <REGION> \
  --query 'InternetGateway.InternetGatewayId' --output text)

# 挂载到 VPC
aws ec2 attach-internet-gateway \
  --internet-gateway-id $IGW_ID \
  --vpc-id <VPC_ID> \
  --region <REGION>
```

### 1.2 创建公共子网

```bash
# 创建子网
PUBLIC_SUBNET=$(aws ec2 create-subnet \
  --vpc-id <VPC_ID> \
  --cidr-block 10.0.10.0/24 \
  --availability-zone <REGION>a \
  --region <REGION> \
  --query 'Subnet.SubnetId' --output text)

# 创建并关联路由表
RTB_PUBLIC=$(aws ec2 create-route-table --vpc-id <VPC_ID> --region <REGION> \
  --query 'RouteTable.RouteTableId' --output text)

aws ec2 create-route --route-table-id $RTB_PUBLIC \
  --destination-cidr-block 0.0.0.0/0 --gateway-id $IGW_ID --region <REGION>

aws ec2 associate-route-table \
  --route-table-id $RTB_PUBLIC --subnet-id $PUBLIC_SUBNET --region <REGION>
```

### 1.3 创建 NAT Gateway

```bash
# 分配弹性 IP
EIP_ALLOC=$(aws ec2 allocate-address --domain vpc --region <REGION> \
  --query 'AllocationId' --output text)

# 创建 NAT Gateway（放在公共子网中）
NAT_GW=$(aws ec2 create-nat-gateway \
  --subnet-id $PUBLIC_SUBNET \
  --allocation-id $EIP_ALLOC \
  --region <REGION> \
  --query 'NatGateway.NatGatewayId' --output text)

# 等待就绪
aws ec2 wait nat-gateway-available --nat-gateway-ids $NAT_GW --region <REGION>

# 在私有子网路由表中添加默认路由到 NAT Gateway
aws ec2 create-route \
  --route-table-id <PRIVATE_RTB_ID> \
  --destination-cidr-block 0.0.0.0/0 \
  --nat-gateway-id $NAT_GW \
  --region <REGION>
```

---

## 步骤二：创建 IAM Role（IRSA）

### 2.1 获取 EKS OIDC ID

```bash
aws eks describe-cluster --name <CLUSTER_NAME> --region <REGION> \
  --query "cluster.identity.oidc.issuer" --output text
# 输出示例: https://oidc.eks.us-east-1.amazonaws.com/id/152E56EBDCC00DC766FF32974D465376
# 记下末尾的 OIDC_ID
```

### 2.2 确保 OIDC Provider 已注册到 IAM

```bash
# 检查是否已注册
aws iam list-open-id-connect-providers \
  --query "OpenIDConnectProviderList[?contains(Arn, '<OIDC_ID>')]"

# 如果返回空，需要注册（EKS Auto Mode 通常已自动注册）
```

### 2.3 创建 IAM Role

```bash
cat > /tmp/trust-policy.json << 'EOF'
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {
        "Federated": "arn:aws:iam::<ACCOUNT_ID>:oidc-provider/oidc.eks.<REGION>.amazonaws.com/id/<OIDC_ID>"
      },
      "Action": "sts:AssumeRoleWithWebIdentity",
      "Condition": {
        "StringEquals": {
          "oidc.eks.<REGION>.amazonaws.com/id/<OIDC_ID>:sub": "system:serviceaccount:<NAMESPACE>:feishu-bot",
          "oidc.eks.<REGION>.amazonaws.com/id/<OIDC_ID>:aud": "sts.amazonaws.com"
        }
      }
    }
  ]
}
EOF

aws iam create-role \
  --role-name feishu-bot-role \
  --assume-role-policy-document file:///tmp/trust-policy.json \
  --description "IRSA role for feishu-bot in EKS"
```

> **重要**：trust policy 中的 `<NAMESPACE>` 必须与 Pod 实际部署的 namespace 一致，否则 `AssumeRoleWithWebIdentity` 会被拒绝。

### 2.4 附加权限策略

```bash
aws iam put-role-policy \
  --role-name feishu-bot-role \
  --policy-name devops-agent-access \
  --policy-document '{
    "Version": "2012-10-17",
    "Statement": [
      {
        "Effect": "Allow",
        "Action": [
          "aidevops:CreateChat",
          "aidevops:SendMessage"
        ],
        "Resource": "*"
      }
    ]
  }'
```

> **注意**：DevOps Agent 的 IAM action 前缀是 `aidevops:`，不是 `devops-agent:`。

---

## 步骤三：Docker 镜像

### 使用预构建镜像（推荐）

Deployment 默认使用 Docker Hub 上的公开镜像，无需额外配置：

```
malphi/feishu-bot:latest
```

### 自行构建（可选）

如需修改代码后重新构建：

```bash
# 构建（--provenance=false 避免生成 OCI index 导致 EKS 拉取失败）
docker build --platform linux/amd64 --provenance=false \
  -t <your-registry>/feishu-bot:<TAG> .

docker push <your-registry>/feishu-bot:<TAG>
```

然后修改 `k8s/feishu-bot-deployment.yaml` 中的 `image` 字段为新地址。

> **跨架构注意**：如在 ARM 机器上构建 amd64 镜像，使用 `docker buildx`：
> 
> ```bash
> docker buildx create --name crossbuilder --use
> docker buildx build --platform linux/amd64 --provenance=false --push \
>   -t <your-registry>/feishu-bot:<TAG> .
> ```

---

## 步骤四：部署到 EKS

### 4.1 配置 kubectl

```bash
aws eks update-kubeconfig --name <CLUSTER_NAME> --region <REGION>
```

如果当前 IAM 用户没有 EKS 访问权限：

```bash
# 添加访问条目
aws eks create-access-entry \
  --cluster-name <CLUSTER_NAME> \
  --principal-arn arn:aws:iam::<ACCOUNT_ID>:user/<USERNAME> \
  --region <REGION>

# 关联管理员权限
aws eks associate-access-policy \
  --cluster-name <CLUSTER_NAME> \
  --principal-arn arn:aws:iam::<ACCOUNT_ID>:user/<USERNAME> \
  --policy-arn arn:aws:eks::aws:cluster-access-policy/AmazonEKSClusterAdminPolicy \
  --access-scope type=cluster \
  --region <REGION>
```

### 4.2 创建 Namespace

```bash
kubectl create namespace <NAMESPACE>
```

### 4.3 创建 K8s Secret

编辑 `k8s/feishu-bot-secret.yaml`，填入实际的飞书凭证，然后：

```bash
kubectl apply -f k8s/feishu-bot-secret.yaml
```

或直接用命令行创建：

```bash
kubectl create secret generic feishu-bot \
  --namespace <NAMESPACE> \
  --from-literal=FEISHU_APP_ID=<your-app-id> \
  --from-literal=FEISHU_APP_SECRET=<your-app-secret> \
  --from-literal=DEVOPS_AGENT_SPACE_ID=<your-space-id>
```

### 4.4 部署

编辑 `k8s/feishu-bot-deployment.yaml`，替换 `<ACCOUNT_ID>`、`<REGION>` 占位符，然后：

```bash
kubectl apply -f k8s/feishu-bot-deployment.yaml
```

### 4.5 验证

```bash
# 检查 Pod 状态
kubectl get pods -n <NAMESPACE> -l app=feishu-bot

# 查看日志，确认 WebSocket 连接成功
kubectl logs -n <NAMESPACE> -l app=feishu-bot --tail=20
```

正常输出应包含：

```
[INFO] feishu-bot: Starting Feishu Bot WebSocket client …
[INFO] connected to wss://msg-frontier.feishu.cn/ws/v2?...
```

---

# 方案二：EC2 部署

---

## 步骤一：存储飞书凭证到 Secrets Manager

`app-ec2.py` 启动时会从 Secrets Manager 读取密钥 `feishu-bot`，获取飞书应用凭证和 Agent Space ID。

```bash
aws secretsmanager create-secret \
  --name feishu-bot \
  --secret-string '{
    "FEISHU_APP_ID": "<your-feishu-app-id>",
    "FEISHU_APP_SECRET": "<your-feishu-app-secret>",
    "DEVOPS_AGENT_SPACE_ID": "<your-devops-agent-space-id>"
  }' \
  --region <REGION>
```

---

## 步骤二：创建 IAM Role（Instance Profile）

### 2.1 创建 IAM Role

```bash
cat > /tmp/ec2-trust-policy.json << 'EOF'
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {
        "Service": "ec2.amazonaws.com"
      },
      "Action": "sts:AssumeRole"
    }
  ]
}
EOF

aws iam create-role \
  --role-name feishu-bot-ec2-role \
  --assume-role-policy-document file:///tmp/ec2-trust-policy.json \
  --description "EC2 role for feishu-bot"
```

### 2.2 附加权限策略

```bash
aws iam put-role-policy \
  --role-name feishu-bot-ec2-role \
  --policy-name feishu-bot-ec2-policy \
  --policy-document '{
    "Version": "2012-10-17",
    "Statement": [
      {
        "Sid": "SecretsManagerAccess",
        "Effect": "Allow",
        "Action": "secretsmanager:GetSecretValue",
        "Resource": "arn:aws:secretsmanager:<REGION>:<ACCOUNT_ID>:secret:feishu-bot-*"
      },
      {
        "Sid": "DevOpsAgentAccess",
        "Effect": "Allow",
        "Action": [
          "aidevops:CreateChat",
          "aidevops:SendMessage"
        ],
        "Resource": "*"
      }
    ]
  }'
```

> **注意**：EC2 方案需要两组权限：`secretsmanager:GetSecretValue`（读取飞书凭证）+ `aidevops:*`（调用 DevOps Agent API）。

### 2.3 创建 Instance Profile

```bash
aws iam create-instance-profile \
  --instance-profile-name feishu-bot-ec2-profile

aws iam add-role-to-instance-profile \
  --instance-profile-name feishu-bot-ec2-profile \
  --role-name feishu-bot-ec2-role
```

---

## 步骤三：创建 Security Group

Bot 通过 WebSocket 主动外连飞书服务器，无需开放任何入站端口。运维通过 SSM Session Manager 进行，无需 SSH。

```bash
SG_ID=$(aws ec2 create-security-group \
  --group-name feishu-bot-sg \
  --description "Security group for feishu-bot EC2 - outbound only" \
  --vpc-id <VPC_ID> \
  --region <REGION> \
  --query 'GroupId' --output text)

echo "Security Group: $SG_ID"
```

> **提示**：安全组默认允许所有出站流量，无需添加额外规则。不开放任何入站端口，通过 SSM 进行远程管理。

---

## 步骤四：启动 EC2 实例

### 4.1 获取最新 Amazon Linux 2023 AMI

```bash
AMI_ID=$(aws ec2 describe-images \
  --owners amazon \
  --filters "Name=name,Values=al2023-ami-2023.*-x86_64" \
            "Name=state,Values=available" \
  --query 'sort_by(Images, &CreationDate)[-1].ImageId' \
  --output text \
  --region <REGION>)

echo "AMI: $AMI_ID"
```

### 4.2 准备 User Data 启动脚本

```bash
cat > /tmp/feishu-bot-userdata.sh << 'USERDATA'
#!/bin/bash
set -euo pipefail

# 安装 Python 3.12 和 git
dnf install -y python3.12 python3.12-pip git

# 创建运行用户
useradd -r -m -s /sbin/nologin botuser

# 下载代码（或通过 git clone / S3 拷贝）
mkdir -p /opt/feishu-bot
cd /opt/feishu-bot

# --- 将以下文件拷贝到 /opt/feishu-bot ---
# app-ec2.py, requirements.txt
# 方式一：git clone
# git clone https://your-repo-url.git /opt/feishu-bot
# 方式二：从 S3 下载
# aws s3 cp s3://<BUCKET>/feishu-bot/ /opt/feishu-bot/ --recursive

# 安装依赖
pip3.12 install -r requirements.txt

chown -R botuser:botuser /opt/feishu-bot

# 创建 systemd 服务
cat > /etc/systemd/system/feishu-bot.service << 'EOF'
[Unit]
Description=Feishu Bot - DevOps Agent SRE Assistant
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=botuser
WorkingDirectory=/opt/feishu-bot
Environment=AWS_REGION=<REGION>
ExecStart=/usr/bin/python3.12 app-ec2.py
Restart=always
RestartSec=5

# 安全加固
NoNewPrivileges=true
ProtectSystem=strict
ProtectHome=true
ReadWritePaths=/opt/feishu-bot

[Install]
WantedBy=multi-user.target
EOF

# 启动服务
systemctl daemon-reload
systemctl enable --now feishu-bot
USERDATA
```

> **注意**：EC2 版不需要 `.env` 文件存储飞书凭证。飞书 App ID / Secret / Space ID 全部从 Secrets Manager 读取，只需设置 `AWS_REGION` 环境变量。

### 4.3 启动实例

```bash
INSTANCE_ID=$(aws ec2 run-instances \
  --image-id $AMI_ID \
  --instance-type t2.medium \
  --no-associate-public-ip-address \
  --security-group-ids $SG_ID \
  --subnet-id <SUBNET_ID> \
  --iam-instance-profile Name=feishu-bot-ec2-profile \
  --user-data file:///tmp/feishu-bot-userdata.sh \
  --tag-specifications 'ResourceType=instance,Tags=[{Key=Name,Value=feishu-bot}]' \
  --region <REGION> \
  --query 'Instances[0].InstanceId' --output text)

echo "Instance: $INSTANCE_ID"

# 等待实例运行
aws ec2 wait instance-running --instance-ids $INSTANCE_ID --region <REGION>
```

> **注意**：实例无 public IP、无 SSH key，需要部署在有 NAT Gateway 的私有子网中（出站访问飞书 + AWS API），运维通过 SSM Session Manager。

---

## 步骤五：验证

### 5.1 检查实例状态

```bash
aws ec2 describe-instance-status \
  --instance-ids $INSTANCE_ID \
  --region <REGION> \
  --query 'InstanceStatuses[0].[InstanceState.Name, SystemStatus.Status, InstanceStatus.Status]'
```

### 5.2 通过 SSM 查看服务状态

```bash
# 通过 SSM 远程执行命令查看服务状态和日志
aws ssm send-command \
  --instance-ids $INSTANCE_ID \
  --document-name "AWS-RunShellScript" \
  --parameters 'commands=["systemctl status feishu-bot --no-pager","journalctl -u feishu-bot --no-pager -n 50"]' \
  --region <REGION>
```

正常输出应包含：

```
[INFO] feishu-bot: Loaded Feishu credentials from Secrets Manager
[INFO] feishu-bot: Starting Feishu Bot WebSocket client (EC2 mode) …
[INFO] connected to wss://msg-frontier.feishu.cn/ws/v2?...
```

### 5.3 常用运维命令

```bash
# 重启服务
sudo systemctl restart feishu-bot

# 停止服务
sudo systemctl stop feishu-bot

# 更新代码后重启
cd /opt/feishu-bot && sudo -u botuser git pull
sudo systemctl restart feishu-bot
```

---

# 架构概览

## EKS 架构

```
飞书用户 @Bot
    ↓ (WebSocket via NAT Gateway)
┌─────────────────────────────────────────┐
│  EKS Cluster (私有子网)                    │
│  ┌────────────────────────────────────┐ │
│  │  Pod: feishu-bot                   │ │
│  │  ├─ lark.ws.Client (WebSocket)     │ │
│  │  ├─ K8s Secret (飞书凭证)           │ │
│  │  └─ IRSA → feishu-bot-role        │ │
│  └────────────────────────────────────┘ │
│           ↓ (via NAT Gateway)            │
│  AWS DevOps Agent API (aidevops)        │
└─────────────────────────────────────────┘
```

## EC2 架构

```
飞书用户 @Bot
    ↓ (WebSocket via IGW / NAT)
┌─────────────────────────────────────────┐
│  EC2 Instance (公有/私有子网)              │
│  ┌────────────────────────────────────┐ │
│  │  systemd: feishu-bot.service       │ │
│  │  ├─ lark.ws.Client (WebSocket)     │ │
│  │  ├─ Secrets Manager (飞书凭证)      │ │
│  │  └─ Instance Profile               │ │
│  │       → feishu-bot-ec2-role        │ │
│  └────────────────────────────────────┘ │
│           ↓ (boto3 SDK)                  │
│  AWS DevOps Agent API (aidevops)        │
└─────────────────────────────────────────┘
```

---

# 资源清单对比

| 资源类型           | EKS 方案                                | EC2 方案                                                                  |
| -------------- | ------------------------------------- | ----------------------------------------------------------------------- |
| **IAM Role**   | `feishu-bot-role`（IRSA）               | `feishu-bot-ec2-role`（Instance Profile）                                 |
| **IAM Policy** | `devops-agent-access`（`aidevops:*`）   | `feishu-bot-ec2-policy`（`secretsmanager:GetSecretValue` + `aidevops:*`） |
| **凭证绑定**       | K8s ServiceAccount `feishu-bot`       | Instance Profile `feishu-bot-ec2-profile`                               |
| **飞书凭证存储**     | K8s Secret `feishu-bot`               | Secrets Manager `feishu-bot`                                            |
| **运行载体**       | K8s Deployment（Docker 容器）             | EC2 Instance + systemd                                                  |
| **镜像/代码**      | Docker Hub `malphi/feishu-bot:latest` | 直接部署 Python 文件                                                          |
| **网络出口**       | NAT Gateway + IGW                     | 公有子网 IGW / 私有子网 NAT                                                     |
| **安全组**        | — (K8s NetworkPolicy)                 | `feishu-bot-sg`（无入站规则，仅出站）                                              |
