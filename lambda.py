"""
告警处理 Lambda：接收 SNS 告警 → 推送飞书群通知 → 触发 DevOps Agent 自动调查。

功能概述：
  1. 接收来自 SNS 的告警消息（支持 CloudWatch Alarm 和 Grafana Alerting 两种格式）
  2. 解析告警内容，提取标题、描述、服务名、区域、状态等关键信息
  3. 通过飞书 Bot 向指定群聊发送交互式告警卡片，让团队第一时间知晓
  4. 调用 DevOps Agent Webhook 触发自动化根因调查

执行流程：
  SNS 告警 → Lambda 解析 → 飞书群通知（先通知团队）→ DevOps Agent Webhook（触发调查）
  飞书推送失败不会阻断 Webhook 调用，确保核心调查链路不受影响。

所需环境变量：
  SECRET_ARN          - (必填) AWS Secrets Manager 中存储 Webhook 凭证的 Secret ARN
                        Secret 内容格式: {"DEVOPS_AGENT_WEBHOOK_URL": "...", "DEVOPS_AGENT_WEBHOOK_SECRET": "..."}
  FEISHU_BOT_SECRET   - (可选) AWS Secrets Manager 中存储飞书 Bot 凭证的 Secret ARN
                        Secret 内容格式: {"FEISHU_APP_ID": "...", "FEISHU_APP_SECRET": "..."}
                        不设置则跳过飞书通知
  FEISHU_CHAT_ID      - (可选) 飞书目标群聊的 chat_id（在飞书群设置中获取）
                        不设置则跳过飞书通知
  AWS_REGION          - (可选) AWS 区域，默认 us-east-1

所需 IAM 权限：
  secretsmanager:GetSecretValue  - 读取 SECRET_ARN 指定的 Webhook 凭证
  secretsmanager:GetSecretValue  - 读取 FEISHU_BOT_SECRET 指定的飞书凭证（如需飞书通知）

触发方式：
  由 SNS 主题触发（需在 SNS 订阅中配置此 Lambda 为目标）
  支持的 SNS 消息来源：
    - CloudWatch Alarm（标准 CloudWatch 告警 JSON 格式）
    - Grafana Alerting（Grafana 告警 JSON 格式或纯文本格式）
"""

import json
import logging
import os
import urllib3
import hmac
import hashlib
import base64
import boto3
from datetime import datetime

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# urllib3 连接池，复用 HTTP 连接以减少 Lambda 冷启动开销
http = urllib3.PoolManager()

# Secrets Manager 客户端，在 Lambda 容器生命周期内复用
secrets_client = boto3.client('secretsmanager')

# ── 飞书相关配置 ──────────────────────────────────────────────────────────
# 飞书 Bot 凭证在 Secrets Manager 中的 ARN，不设置则跳过飞书通知
FEISHU_BOT_SECRET = os.environ.get('FEISHU_BOT_SECRET', '')
# 飞书目标群聊 ID，消息将发送到此群
FEISHU_CHAT_ID = os.environ.get('FEISHU_CHAT_ID', '')

# 容器级缓存：Lambda 容器在多次调用之间可复用，避免重复请求 Secrets Manager 和飞书 API
_feishu_creds = None    # 缓存飞书 App ID/Secret
_tenant_token = None    # 缓存飞书 tenant_access_token


def get_webhook_credentials():
    """从 Secrets Manager 获取 DevOps Agent Webhook 的 URL 和签名密钥。

    Secret 内容格式：
    {
        "DEVOPS_AGENT_WEBHOOK_URL": "https://...",
        "DEVOPS_AGENT_WEBHOOK_SECRET": "..."
    }
    """
    secret_arn = os.environ['SECRET_ARN']
    response = secrets_client.get_secret_value(SecretId=secret_arn)
    return json.loads(response['SecretString'])


# ── 飞书辅助函数 ──────────────────────────────────────────────────────────

def _get_feishu_creds():
    """从 Secrets Manager 获取飞书 App ID 和 App Secret。

    结果在 Lambda 容器生命周期内缓存，避免每次调用都请求 Secrets Manager。

    Secret 内容格式：
    {
        "FEISHU_APP_ID": "cli_xxxx",
        "FEISHU_APP_SECRET": "xxxx"
    }
    """
    global _feishu_creds
    if _feishu_creds is None and FEISHU_BOT_SECRET:
        resp = secrets_client.get_secret_value(SecretId=FEISHU_BOT_SECRET)
        _feishu_creds = json.loads(resp['SecretString'])
    return _feishu_creds or {}


def _get_tenant_access_token():
    """获取飞书 tenant_access_token，用于以 Bot 身份调用飞书 API。

    调用飞书"自建应用获取 tenant_access_token"接口：
    POST https://open.feishu.cn/open-apis/auth/v3/tenant_access_token/internal

    token 在容器级缓存，同一 Lambda 容器的后续调用可直接复用。
    注意：tenant_access_token 有效期为 2 小时，若 Lambda 容器存活超过该时间需考虑刷新。
    """
    global _tenant_token
    if _tenant_token:
        return _tenant_token
    creds = _get_feishu_creds()
    if not creds:
        return ''
    payload = json.dumps({
        'app_id': creds['FEISHU_APP_ID'],
        'app_secret': creds['FEISHU_APP_SECRET'],
    })
    resp = http.request(
        'POST',
        'https://open.feishu.cn/open-apis/auth/v3/tenant_access_token/internal',
        body=payload,
        headers={'Content-Type': 'application/json'},
        timeout=10.0,
    )
    result = json.loads(resp.data.decode())
    if result.get('code') != 0:
        logger.error('获取 tenant_access_token 失败: %s', result)
        return ''
    _tenant_token = result['tenant_access_token']
    return _tenant_token


def _build_feishu_card(alert):
    """根据解析后的告警信息构建飞书交互式卡片。

    卡片包含：红色头部标题 + 告警详情字段（时间、服务、区域、状态、描述）。
    描述字段截断为 500 字符，避免卡片过长。

    参数：
        alert: 解析后的告警字典，包含 title/timestamp/service/region/state/description 字段
    """
    severity = 'high'
    color = 'red'
    elements = [
        {
            'tag': 'div',
            'fields': [
                {'is_short': True, 'text': {'tag': 'lark_md', 'content': f"**Timestamp**\n{alert['timestamp']}"}},
                {'is_short': True, 'text': {'tag': 'lark_md', 'content': f"**Service**\n{alert['service']}"}},
                {'is_short': True, 'text': {'tag': 'lark_md', 'content': f"**Region**\n{alert['region']}"}},
                {'is_short': True, 'text': {'tag': 'lark_md', 'content': f"**Status**\n{alert['state']}"}},
                {'is_short': False, 'text': {'tag': 'lark_md', 'content': f"**Description**\n{alert['description'][:500]}"}},
            ],
        },
    ]
    # 如果有告警详情链接，添加跳转按钮
    alert_url = alert.get('url', '')
    if alert_url:
        elements.append({'tag': 'hr'})
        elements.append({
            'tag': 'action',
            'actions': [
                {
                    'tag': 'button',
                    'text': {'tag': 'plain_text', 'content': '查看告警详情'},
                    'type': 'primary',
                    'url': alert_url,
                },
            ],
        })
    return {
        'header': {
            'title': {'tag': 'plain_text', 'content': f"[{severity.upper()}] {alert['title']}"},
            'template': color,
        },
        'elements': elements,
    }


def _send_feishu_card(card):
    """通过飞书 Bot 身份向指定群聊发送交互式卡片。

    调用飞书"发送消息"接口：
    POST https://open.feishu.cn/open-apis/im/v1/messages?receive_id_type=chat_id

    前置条件：
      - FEISHU_CHAT_ID 环境变量已设置
      - 飞书 Bot 已被添加到目标群聊中
      - Bot 拥有 im:message:send_as_bot 权限
    """
    if not FEISHU_CHAT_ID:
        logger.warning('FEISHU_CHAT_ID 未设置，跳过飞书通知')
        return
    token = _get_tenant_access_token()
    if not token:
        logger.error('无法获取 tenant_access_token，跳过飞书通知')
        return
    # 飞书消息接口要求 content 字段为 JSON 字符串（二次序列化）
    payload = json.dumps({
        'receive_id': FEISHU_CHAT_ID,
        'msg_type': 'interactive',
        'content': json.dumps(card),
    })
    try:
        resp = http.request(
            'POST',
            'https://open.feishu.cn/open-apis/im/v1/messages?receive_id_type=chat_id',
            body=payload,
            headers={
                'Content-Type': 'application/json',
                'Authorization': f'Bearer {token}',
            },
            timeout=10.0,
        )
        result = json.loads(resp.data.decode())
        if result.get('code') != 0:
            logger.error('飞书消息发送失败: %s', result)
        else:
            logger.info('飞书消息发送成功: message_id=%s',
                        result.get('data', {}).get('message_id'))
    except Exception as exc:
        logger.error('飞书消息发送异常: %s', exc)


# ── 告警解析函数 ──────────────────────────────────────────────────────────

def parse_cloudwatch_alarm(sns_message_str):
    """解析 CloudWatch Alarm 格式的 SNS 消息。

    CloudWatch Alarm 通过 SNS 发送的消息为 JSON 字符串，包含 AlarmName、
    NewStateValue、NewStateReason 等字段。

    仅处理 NewStateValue == 'ALARM' 的告警，OK 和 INSUFFICIENT_DATA 状态跳过。

    返回：解析后的告警字典，或 None（非告警状态/解析失败）
    """
    try:
        msg = json.loads(sns_message_str)
        if 'AlarmName' not in msg:
            return None
        # 仅处理 ALARM 状态，忽略 OK / INSUFFICIENT_DATA
        if msg.get('NewStateValue') != 'ALARM':
            print(f"CloudWatch alarm state is {msg.get('NewStateValue')}, skipping")
            return None
        alarm_name = msg['AlarmName']
        # Region 字段是显示名（如 "US East (N. Virginia)"），不能直接用于 URL
        # 优先从 AlarmArn 中提取 region code，fallback 到 Lambda 自身的 AWS_REGION
        alarm_arn = msg.get('AlarmArn', '')
        if alarm_arn:
            # ARN 格式: arn:aws:cloudwatch:<region>:<account>:alarm:<name>
            region = alarm_arn.split(':')[3]
        else:
            region = os.environ.get('AWS_REGION', 'us-east-1')
        # 拼接 CloudWatch 控制台告警详情页 URL
        alarm_url = f"https://{region}.console.aws.amazon.com/cloudwatch/home?region={region}#alarmsV2:alarm/{alarm_name}"
        return {
            'title': f"CloudWatch Alarm: {alarm_name}",
            'description': f"{msg.get('AlarmDescription', '')}\n\nReason: {msg.get('NewStateReason', '')}",
            'service': alarm_name,
            'region': region,
            'state': msg['NewStateValue'],
            'timestamp': msg.get('StateChangeTime', datetime.utcnow().isoformat()),
            'url': alarm_url,
        }
    except Exception:
        return None


def parse_grafana_alert(sns_record):
    """解析 Grafana Alerting 格式的 SNS 消息。

    Grafana 告警通过 SNS 发送时有两种格式：
      1. JSON 格式 — 包含 status/alerts 数组，每个 alert 有 labels/annotations
      2. 纯文本格式 — Subject 中包含 [FIRING:...] 标识，Message 为人类可读文本

    仅处理 firing 状态的告警，resolved 状态跳过。
    纯文本格式下会过滤掉 Source/Silence 行（可能包含内网 URL）。

    返回：解析后的告警字典，或 None（非 firing/解析失败）
    """
    subject = sns_record.get('Subject', '')
    message_str = sns_record.get('Message', '')

    # 尝试按 JSON 格式解析（Grafana 告警的标准格式）
    try:
        msg = json.loads(message_str)
        status = msg.get('status', '')
        if status == 'resolved':
            print("Grafana alert resolved, skipping")
            return None
        alerts = msg.get('alerts', [])
        # 只取 firing 状态的告警
        firing = [a for a in alerts if a.get('status') == 'firing']
        if not firing:
            print("No firing alerts in Grafana message, skipping")
            return None
        first = firing[0]
        labels = first.get('labels', {})
        annotations = first.get('annotations', {})
        # 从 Grafana 告警中提取跳转链接（优先 dashboardURL，其次 generatorURL）
        alert_url = first.get('dashboardURL') or first.get('generatorURL', '')
        return {
            'title': subject or msg.get('title', 'Grafana Alert Firing'),
            'description': annotations.get('description') or annotations.get('summary') or message_str,
            'service': labels.get('alertname', 'grafana'),
            'region': os.environ.get('AWS_REGION', 'us-east-1'),
            'state': 'ALARM',
            'timestamp': first.get('startsAt', datetime.utcnow().isoformat()),
            'url': alert_url,
        }
    except Exception:
        pass

    # JSON 解析失败，尝试按纯文本格式处理
    # 通过 Subject 中的 [FIRING 或 Firing 关键字判断是否为 firing 告警
    if '[FIRING' not in subject and 'Firing' not in subject:
        print(f"Grafana subject '{subject}' does not indicate firing, skipping")
        return None

    # 过滤掉 Source/Silence 行，这些行通常包含 Grafana 内网 URL（如 localhost），
    # 会被 Webhook 端点的内容安全策略拒绝
    filtered_lines = [
        line for line in message_str.splitlines()
        if not line.startswith('Source:') and not line.startswith('Silence:')
    ]
    description = '\n'.join(filtered_lines)

    # 尝试从消息体中提取 alertname，用作更精确的服务标签
    service = 'grafana'
    for line in filtered_lines:
        if 'alertname =' in line:
            service = line.split('alertname =', 1)[-1].strip()
            break

    return {
        'title': subject or 'Grafana Alert Firing',
        'description': description,
        'service': service,
        'region': os.environ.get('AWS_REGION', 'us-east-1'),
        'state': 'ALARM',
        'timestamp': datetime.utcnow().isoformat(),
        'url': '',
    }


# ── Lambda 入口函数 ───────────────────────────────────────────────────────

def lambda_handler(event, context):
    """Lambda 入口函数，由 SNS 触发。

    处理流程：
      1. 从 SNS 事件中提取消息内容
      2. 依次尝试 CloudWatch Alarm 和 Grafana Alerting 两种格式解析
      3. 解析成功后，先推送飞书群通知（非阻塞，失败不影响后续流程）
      4. 构造 Webhook 请求并调用 DevOps Agent 触发自动化调查
    """
    print(f"Received event: {json.dumps(event)}")

    # 从 SNS 事件中提取第一条记录的消息内容
    sns_record = event['Records'][0]['Sns']
    sns_message_str = sns_record['Message']

    # 优先尝试 CloudWatch Alarm 格式，失败则尝试 Grafana 格式
    alert = parse_cloudwatch_alarm(sns_message_str) or parse_grafana_alert(sns_record)

    if not alert:
        print("Not a firing alert, nothing to do")
        return {'statusCode': 200, 'body': 'Not a firing alert'}

    # 从 Secrets Manager 获取 Webhook 凭证
    credentials = get_webhook_credentials()
    webhook_url = credentials['DEVOPS_AGENT_WEBHOOK_URL']
    webhook_secret = credentials['DEVOPS_AGENT_WEBHOOK_SECRET']

    if not webhook_url or not webhook_secret:
        print("Webhook credentials not configured")
        return {'statusCode': 200, 'body': 'Webhook credentials not configured'}

    # 构造 DevOps Agent Webhook 请求体
    payload = {
        'eventType': 'incident',
        # incidentId 由服务名 + 时间戳组成，保证唯一性
        'incidentId': f"{alert['service']}-{int(datetime.utcnow().timestamp())}",
        'action': 'created',
        'priority': 'HIGH',
        'title': alert['title'],
        'description': alert['description'],
        'timestamp': alert['timestamp'],
        'service': alert['service'],
        'data': {
            'metadata': {
                'region': alert['region'],
                'environment': 'prod',
                'alarmName': alert['service'],
                'alarmState': alert['state'],
            }
        }
    }

    # 生成 HMAC-SHA256 签名，用于 Webhook 端点验证请求合法性
    # 签名格式：base64(HMAC-SHA256(secret, "timestamp:payload"))
    payload_str = json.dumps(payload)
    timestamp_str = datetime.utcnow().strftime('%Y-%m-%dT%H:%M:%S.000Z')
    message = f"{timestamp_str}:{payload_str}"
    signature = base64.b64encode(
        hmac.new(
            webhook_secret.encode('utf-8'),
            message.encode('utf-8'),
            hashlib.sha256
        ).digest()
    ).decode('utf-8')

    headers = {
        'Content-Type': 'application/json',
        'x-amzn-event-timestamp': timestamp_str,
        'x-amzn-event-signature': signature,
    }

    # ── 步骤一：推送飞书群通知（非阻塞）──────────────────────────────────
    # 飞书通知失败不影响 Webhook 调用，仅记录错误日志
    try:
        card = _build_feishu_card(alert)
        _send_feishu_card(card)
    except Exception as e:
        logger.error('飞书通知发送失败（非致命）: %s', e)

    # ── 步骤二：调用 DevOps Agent Webhook 触发自动调查 ─────────────────────
    try:
        response = http.request('POST', webhook_url, body=payload_str, headers=headers)
        print(f"Webhook response: {response.status} - {response.data.decode('utf-8')}")
        return {
            'statusCode': 200,
            'body': json.dumps({
                'message': 'DevOps Agent investigation triggered',
                'alarmName': alert['service'],
                'webhookStatus': response.status,
            })
        }
    except Exception as e:
        print(f"Error calling webhook: {str(e)}")
        return {'statusCode': 500, 'body': json.dumps({'error': str(e)})}
