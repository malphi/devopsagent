# 告警处理 Lambda 部署指南

部署告警处理 Lambda 函数，接收 SNS 告警后自动推送飞书群通知并触发 DevOps Agent 调查。

## 工作流程

```
CloudWatch Alarm / Grafana Alert
    ↓ (SNS)
Lambda: devops-alert-handler
    ├─→ 飞书群发送告警卡片（含跳转链接）
    └─→ DevOps Agent Webhook（触发自动调查）
```

## 所需资源清单

| 资源类型 | 名称 | 用途 |
|---|---|---|
| Lambda 函数 | `devops-alert-handler` | 告警处理主函数 |
| IAM Role | `devops-alert-lambda-role` | Lambda 执行角色 |
| IAM Policy (托管) | `AWSLambdaBasicExecutionRole` | CloudWatch Logs 写入权限 |
| IAM Policy (内联) | `secrets-access` | 读取 Secrets Manager 中的凭证 |
| Secrets Manager | `devops-agent-webhook` | Webhook URL + 签名密钥 |
| Secrets Manager | `feishu-bot` | 飞书 App ID + App Secret |
| SNS Topic | 告警主题（如 `devops-agent-cpu-alarm-topic`） | 接收 CloudWatch/Grafana 告警 |

## 所需参数

部署前准备以下信息：

| 参数 | 说明 | 获取方式 |
|---|---|---|
| `<ACCOUNT_ID>` | AWS 账号 ID | `aws sts get-caller-identity --query Account --output text` |
| `<REGION>` | AWS 区域 | 如 `us-east-1` |
| `<WEBHOOK_URL>` | DevOps Agent Webhook URL | DevOps Agent 控制台获取 |
| `<WEBHOOK_SECRET>` | DevOps Agent Webhook 签名密钥 | DevOps Agent 控制台获取 |
| `<FEISHU_APP_ID>` | 飞书应用 App ID | 飞书开放平台获取 |
| `<FEISHU_APP_SECRET>` | 飞书应用 App Secret | 飞书开放平台获取 |
| `<FEISHU_CHAT_ID>` | 飞书目标群聊 ID | 飞书群设置中获取 |
| `<SNS_TOPIC_ARN>` | 告警 SNS 主题 ARN | `aws sns list-topics` 查看 |

## Lambda 配置

| 配置项 | 值 |
|---|---|
| Runtime | Python 3.12 |
| Handler | `lambda_function.lambda_handler` |
| Timeout | 60 秒 |
| Memory | 128 MB |

### 环境变量

| 变量名 | 值 | 说明 |
|---|---|---|
| `SECRET_ARN` | Webhook Secret 的 ARN | 必填，存储 Webhook URL 和签名密钥 |
| `FEISHU_BOT_SECRET` | 飞书 Secret 的 ARN | 可选，不设置则跳过飞书通知 |
| `FEISHU_CHAT_ID` | 飞书群聊 ID | 可选，不设置则跳过飞书通知 |

> 注意：`AWS_REGION` 是 Lambda 保留变量，无需手动设置，Lambda 会自动注入。

---

## 部署步骤

### 步骤一：创建 Secrets Manager 凭证

#### 1.1 创建 Webhook 凭证

```bash
aws secretsmanager create-secret \
  --name devops-agent-webhook \
  --description "DevOps Agent Webhook URL and signing secret" \
  --secret-string '{
    "DEVOPS_AGENT_WEBHOOK_URL": "<WEBHOOK_URL>",
    "DEVOPS_AGENT_WEBHOOK_SECRET": "<WEBHOOK_SECRET>"
  }' \
  --region <REGION>
```

记下输出中的 ARN，后续步骤用到。

#### 1.2 创建飞书凭证（如不存在）

```bash
aws secretsmanager create-secret \
  --name feishu-bot \
  --description "Feishu Bot App ID and App Secret" \
  --secret-string '{
    "FEISHU_APP_ID": "<FEISHU_APP_ID>",
    "FEISHU_APP_SECRET": "<FEISHU_APP_SECRET>"
  }' \
  --region <REGION>
```

### 步骤二：创建 IAM Role

```bash
# 创建 Lambda 执行角色
aws iam create-role \
  --role-name devops-alert-lambda-role \
  --assume-role-policy-document '{
    "Version": "2012-10-17",
    "Statement": [
      {
        "Effect": "Allow",
        "Principal": {"Service": "lambda.amazonaws.com"},
        "Action": "sts:AssumeRole"
      }
    ]
  }' \
  --description "Role for devops-alert-handler Lambda"

# 附加 CloudWatch Logs 写入权限（Lambda 基础权限）
aws iam attach-role-policy \
  --role-name devops-alert-lambda-role \
  --policy-arn arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole

# 添加 Secrets Manager 读取权限（限定到具体的两个 Secret）
aws iam put-role-policy \
  --role-name devops-alert-lambda-role \
  --policy-name secrets-access \
  --policy-document '{
    "Version": "2012-10-17",
    "Statement": [
      {
        "Effect": "Allow",
        "Action": "secretsmanager:GetSecretValue",
        "Resource": [
          "arn:aws:secretsmanager:<REGION>:<ACCOUNT_ID>:secret:devops-agent-webhook-*",
          "arn:aws:secretsmanager:<REGION>:<ACCOUNT_ID>:secret:feishu-bot-*"
        ]
      }
    ]
  }'
```

> IAM Role 创建后需要几秒钟才能被 Lambda 使用，如果下一步报 `InvalidParameterValueException`，等待 10 秒后重试。

### 步骤三：打包并创建 Lambda 函数

```bash
# 打包代码（lambda.py 重命名为 lambda_function.py 以匹配 handler）
cp lambda.py /tmp/lambda_function.py
cd /tmp && zip devops-alert-handler.zip lambda_function.py

# 获取步骤一中创建的 Secret ARN
WEBHOOK_SECRET_ARN=$(aws secretsmanager describe-secret \
  --secret-id devops-agent-webhook --region <REGION> \
  --query 'ARN' --output text)

FEISHU_SECRET_ARN=$(aws secretsmanager describe-secret \
  --secret-id feishu-bot --region <REGION> \
  --query 'ARN' --output text)

# 创建 Lambda 函数
aws lambda create-function \
  --function-name devops-alert-handler \
  --runtime python3.12 \
  --role arn:aws:iam::<ACCOUNT_ID>:role/devops-alert-lambda-role \
  --handler lambda_function.lambda_handler \
  --zip-file fileb:///tmp/devops-alert-handler.zip \
  --timeout 60 \
  --memory-size 128 \
  --environment "Variables={
    SECRET_ARN=${WEBHOOK_SECRET_ARN},
    FEISHU_BOT_SECRET=${FEISHU_SECRET_ARN},
    FEISHU_CHAT_ID=<FEISHU_CHAT_ID>
  }" \
  --region <REGION>
```

### 步骤四：连接 SNS 触发器

```bash
# 授权 SNS 调用 Lambda
aws lambda add-permission \
  --function-name devops-alert-handler \
  --statement-id sns-invoke \
  --action lambda:InvokeFunction \
  --principal sns.amazonaws.com \
  --source-arn <SNS_TOPIC_ARN> \
  --region <REGION>

# 订阅 SNS 主题
aws sns subscribe \
  --topic-arn <SNS_TOPIC_ARN> \
  --protocol lambda \
  --notification-endpoint arn:aws:lambda:<REGION>:<ACCOUNT_ID>:function:devops-alert-handler \
  --region <REGION>
```

### 步骤五：验证

```bash
# 构造测试事件
cat > /tmp/test-event.json << 'EOF'
{
  "Records": [
    {
      "Sns": {
        "Subject": "ALARM: test-alarm",
        "Message": "{\"AlarmName\":\"test-cpu-alarm\",\"NewStateValue\":\"ALARM\",\"NewStateReason\":\"Threshold crossed: CPU > 80%\",\"AlarmDescription\":\"Test alarm\",\"Region\":\"us-east-1\",\"StateChangeTime\":\"2026-04-24T12:00:00.000Z\"}"
      }
    }
  ]
}
EOF

# 调用 Lambda
aws lambda invoke \
  --function-name devops-alert-handler \
  --payload fileb:///tmp/test-event.json \
  --cli-binary-format raw-in-base64-out \
  --region <REGION> \
  /tmp/response.json

# 查看返回结果
cat /tmp/response.json
```

预期输出：

```json
{"statusCode": 200, "body": "{\"message\": \"DevOps Agent investigation triggered\", \"alarmName\": \"test-cpu-alarm\", \"webhookStatus\": 200}"}
```

同时检查：
- 飞书群是否收到红色告警卡片（含"查看告警详情"跳转按钮）
- CloudWatch Logs 中是否有执行日志：`aws logs tail /aws/lambda/devops-alert-handler --region <REGION>`

---

## 更新代码

修改 `lambda.py` 后重新部署：

```bash
cp lambda.py /tmp/lambda_function.py
cd /tmp && zip devops-alert-handler.zip lambda_function.py

aws lambda update-function-code \
  --function-name devops-alert-handler \
  --zip-file fileb:///tmp/devops-alert-handler.zip \
  --region <REGION>
```

---

## 告警卡片说明

Lambda 发送的飞书告警卡片包含：

- 红色头部标题：`[HIGH] CloudWatch Alarm: <alarm-name>` 或 `[HIGH] <Grafana alert title>`
- 详情字段：Timestamp、Service、Region、Status、Description
- 跳转按钮（如有）：
  - **CloudWatch Alarm** — 跳转到 AWS 控制台告警详情页
  - **Grafana Alert** — 跳转到 Grafana Dashboard 或告警规则页

