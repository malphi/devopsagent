"""
飞书 Bot — AWS DevOps Agent SRE 对话助手 (EC2 部署版)

通过 lark-oapi SDK 建立 WebSocket 长连接，实时接收飞书群聊消息，
转发给 AWS DevOps Agent 进行自动化运维调查，并将结果以交互式卡片形式回复到飞书。

与 app.py (EKS 版) 的唯一区别：
  - 飞书凭证（App ID / App Secret / Space ID）从 AWS Secrets Manager 的
    feishu-bot 密钥获取，而非从环境变量读取
  - 适合部署在 EC2 实例上，通过 Instance Profile 获取 AWS 凭证

工作流程：
  飞书用户 @Bot 发送问题
    → Bot 通过 WebSocket 收到消息
    → 添加 emoji 表情确认收到（即时反馈）
    → 异步调用 AWS DevOps Agent API 获取回答
    → 将 Agent 回复转换为飞书交互式卡片
    → 回复到原消息（支持 Markdown 表格、代码块等）

所需：
  AWS Secrets Manager 密钥 feishu-bot，JSON 格式：
    {
      "FEISHU_APP_ID": "...",
      "FEISHU_APP_SECRET": "...",
      "DEVOPS_AGENT_SPACE_ID": "..."
    }
  环境变量（可选）：
    AWS_REGION  - AWS 区域，默认 us-east-1
"""

import json
import logging
import os
import re
import threading

import boto3
import lark_oapi as lark
from lark_oapi.api.im.v1 import (
    CreateMessageRequest,
    CreateMessageRequestBody,
    CreateMessageReactionRequest,
    CreateMessageReactionRequestBody,
    Emoji,
    ReplyMessageRequest,
    ReplyMessageRequestBody,
)

# ── 日志配置 ─────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("feishu-bot")

# ── 从 Secrets Manager 加载飞书凭证 ──────────────────────────────────────────
AWS_REGION = os.environ.get("AWS_REGION", "us-east-1")


def _load_secrets() -> dict:
    """从 AWS Secrets Manager 获取飞书凭证。

    密钥名称: feishu-bot
    JSON 格式: {"FEISHU_APP_ID": "...", "FEISHU_APP_SECRET": "...", "DEVOPS_AGENT_SPACE_ID": "..."}

    通过 EC2 Instance Profile 自动获取临时凭证，无需 Access Key。
    """
    sm = boto3.client("secretsmanager", region_name=AWS_REGION)
    resp = sm.get_secret_value(SecretId="feishu-bot")
    return json.loads(resp["SecretString"])


_secrets = _load_secrets()
FEISHU_APP_ID = _secrets["FEISHU_APP_ID"]
FEISHU_APP_SECRET = _secrets["FEISHU_APP_SECRET"]
AGENT_SPACE_ID = _secrets["DEVOPS_AGENT_SPACE_ID"]
logger.info("Loaded Feishu credentials from Secrets Manager")

# ── AWS DevOps Agent 客户端 ──────────────────────────────────────────────────
# 通过 EC2 Instance Profile 自动获取临时凭证，无需 Access Key
devops = boto3.client("devops-agent", region_name=AWS_REGION)

# ── 会话缓存 ─────────────────────────────────────────────────────────────────
# 每个飞书会话（群聊/私聊）对应一个 DevOps Agent 的 executionId，
# 保持上下文连贯，同一会话内的多轮对话共享同一个 execution。
# 进程重启后缓存清空，下次对话会自动创建新的 execution。
_sessions: dict[str, str] = {}
_processed_msgs: set[str] = set()  # 已处理的 message_id，防止飞书重复投递
_lock = threading.Lock()  # 多线程并发保护


def get_or_create_execution(session_key: str) -> str:
    """获取或创建 DevOps Agent 会话。

    每个飞书会话（按 chat_id 区分）维护一个独立的 Agent execution，
    实现多轮对话上下文保持。使用线程锁避免并发时重复创建。

    参数：
        session_key: 飞书会话标识（chat_id 或 open_id）

    返回：
        DevOps Agent 的 executionId
    """
    with _lock:
        if session_key not in _sessions:
            resp = devops.create_chat(agentSpaceId=AGENT_SPACE_ID)
            _sessions[session_key] = resp["executionId"]
            logger.info("Created execution %s for session %s",
                        resp["executionId"], session_key)
        return _sessions[session_key]


def ask_devops_agent(session_key: str, query: str) -> str:
    """向 DevOps Agent 发送消息并收集流式响应。

    Agent 以 EventStream 形式返回响应，每个事件包含一个文本片段（delta）。
    按 contentBlockIndex 分组收集，取最后一个 block 作为最终回复。

    参数：
        session_key: 飞书会话标识
        query: 用户发送的问题文本

    返回：
        Agent 的完整回复文本，或错误提示信息
    """
    execution_id = get_or_create_execution(session_key)
    try:
        resp = devops.send_message(
            agentSpaceId=AGENT_SPACE_ID,
            executionId=execution_id,
            content=query,
        )
        blocks: dict[int, list[str]] = {}
        for event in resp.get("events", []):
            if "contentBlockDelta" in event:
                block = event["contentBlockDelta"]
                idx = block.get("contentBlockIndex", 0)
                delta = block.get("delta", {})
                text_delta = delta.get("textDelta", {})
                if "text" in text_delta:
                    blocks.setdefault(idx, []).append(text_delta["text"])
            elif "responseFailed" in event:
                err = event["responseFailed"]
                logger.error("Agent response failed: %s", err.get("errorMessage"))
                return f"DevOps Agent 返回错误：{err.get('errorMessage', 'unknown')}"

        if not blocks:
            return "（DevOps Agent 未返回内容）"

        last_idx = max(blocks.keys())
        return "".join(blocks[last_idx])

    except Exception:
        logger.exception("DevOps Agent call failed")
        with _lock:
            _sessions.pop(session_key, None)
        return "调用 DevOps Agent 失败，已重置会话，请重试。"


# ── Markdown → 飞书 Post 富文本转换 ──────────────────────────────────────────

def _inline_parse(text: str) -> list[dict]:
    """解析行内 Markdown 格式，转换为飞书 Post 元素。

    支持的行内格式：
      - **粗体** → 飞书加粗文本
      - `行内代码` → 飞书加粗文本（用「」包裹）
      - [链接文字](URL) → 飞书超链接

    参数：
        text: 包含行内 Markdown 的文本

    返回：
        飞书 Post 元素列表
    """
    elements: list[dict] = []
    pattern = re.compile(
        r'\*\*(.+?)\*\*'              # 匹配 **粗体**
        r'|`([^`]+)`'                 # 匹配 `行内代码`
        r'|\[([^\]]+)\]\(([^)]+)\)'   # 匹配 [文字](链接)
    )
    last_end = 0
    for m in pattern.finditer(text):
        if m.start() > last_end:
            elements.append({"tag": "text", "text": text[last_end:m.start()]})
        if m.group(1) is not None:
            elements.append({"tag": "text", "text": m.group(1), "style": ["bold"]})
        elif m.group(2) is not None:
            elements.append({"tag": "text", "text": f"「{m.group(2)}」", "style": ["bold"]})
        elif m.group(3) is not None:
            elements.append({"tag": "a", "text": m.group(3), "href": m.group(4)})
        last_end = m.end()
    if last_end < len(text):
        elements.append({"tag": "text", "text": text[last_end:]})
    if not elements:
        elements.append({"tag": "text", "text": text})
    return elements


def markdown_to_post(md: str) -> dict:
    """将 Markdown 文本转换为飞书 Post 富文本格式。

    支持的 Markdown 语法：
      - # 标题（第一个标题作为 Post 标题，后续标题作为加粗段落）
      - ``` 代码块
      - | 表格 |（过滤分隔行，保留内容行）
      - - * + 无序列表（支持缩进层级）
      - 1. 2. 有序列表
      - --- 水平分隔线
      - 行内格式（粗体、代码、链接）

    参数：
        md: Markdown 格式的文本

    返回：
        飞书 Post 格式的字典，包含 title 和 content
    """
    lines = md.split("\n")
    title = ""
    content: list[list[dict]] = []
    i = 0
    while i < len(lines):
        line = lines[i]

        heading_match = re.match(r'^(#{1,3})\s+(.+)', line)
        if heading_match:
            heading_text = heading_match.group(2).strip()
            if not title:
                title = heading_text
            else:
                content.append([{"tag": "text", "text": heading_text, "style": ["bold"]}])
            i += 1
            continue

        if line.strip().startswith("```"):
            lang = line.strip().removeprefix("```").strip()
            code_lines: list[str] = []
            i += 1
            while i < len(lines) and not lines[i].strip().startswith("```"):
                code_lines.append(lines[i])
                i += 1
            i += 1
            code_text = "\n".join(code_lines)
            content.append([{"tag": "text", "text": f"```{lang}\n{code_text}\n```"}])
            continue

        if re.match(r'^\s*\|.+\|', line):
            table_lines: list[str] = []
            while i < len(lines) and re.match(r'^\s*\|.+\|', lines[i]):
                if not re.match(r'^\s*\|[\s\-:|]+\|$', lines[i]):
                    table_lines.append(lines[i].strip())
                i += 1
            if table_lines:
                content.append([{"tag": "text", "text": "\n".join(table_lines)}])
            continue

        bullet_match = re.match(r'^(\s*)[*\-+]\s+(.+)', line)
        if bullet_match:
            indent = len(bullet_match.group(1))
            prefix = "  " * (indent // 2) + "• "
            content.append(_inline_parse(prefix + bullet_match.group(2)))
            i += 1
            continue

        num_match = re.match(r'^(\s*)\d+[.)]\s+(.+)', line)
        if num_match:
            content.append(_inline_parse(line))
            i += 1
            continue

        if re.match(r'^-{3,}$|^\*{3,}$|^_{3,}$', line.strip()):
            content.append([{"tag": "text", "text": "─" * 20}])
            i += 1
            continue

        if not line.strip():
            i += 1
            continue

        content.append(_inline_parse(line))
        i += 1

    if not title:
        title = "DevOps Agent"

    return {"zh_cn": {"title": title, "content": content}}


def add_reaction(client: lark.Client, message_id: str,
                 emoji_type: str = "OnIt") -> None:
    """给消息添加 emoji 表情回应，作为收到消息的即时确认。

    在 Agent 处理耗时较长时，先给用户一个视觉反馈（OnIt 表情 = "正在处理"），
    让用户知道 Bot 已经收到消息。

    参数：
        client: 飞书 API 客户端
        message_id: 要添加表情的消息 ID
        emoji_type: 表情类型，默认 "OnIt"（竖大拇指）
    """
    request = (
        CreateMessageReactionRequest.builder()
        .message_id(message_id)
        .request_body(
            CreateMessageReactionRequestBody.builder()
            .reaction_type(Emoji.builder().emoji_type(emoji_type).build())
            .build()
        )
        .build()
    )
    response = client.im.v1.message_reaction.create(request)
    if not response.success():
        logger.error("Failed to add reaction: code=%s msg=%s",
                     response.code, response.msg)


# ── Markdown → 飞书交互式卡片转换 ────────────────────────────────────────────

def _parse_md_table(lines: list[str]) -> dict | None:
    """将 Markdown 表格转换为飞书卡片的原生表格组件。

    飞书卡片的 table 组件支持列定义、行数据、表头样式等，
    比纯文本表格有更好的对齐和展示效果。

    输入格式：
        | 列1 | 列2 |        ← 表头
        |-----|-----|        ← 分隔行
        | 值1 | 值2 |        ← 数据行

    参数：
        lines: Markdown 表格的原始行列表（包含表头、分隔行、数据行）

    返回：
        飞书卡片 table 元素字典，解析失败返回 None
    """
    if len(lines) < 3:
        return None

    headers = [c.strip() for c in lines[0].strip().strip("|").split("|")]
    rows = []
    for row_line in lines[2:]:
        cells = [c.strip() for c in row_line.strip().strip("|").split("|")]
        rows.append(cells)
    if not headers:
        return None

    columns = []
    for i, h in enumerate(headers):
        columns.append({
            "name": f"col_{i}",
            "display_name": h,
            "data_type": "text",
            "width": "auto",
        })

    table_rows = []
    for row in rows:
        row_data = {}
        for i, cell in enumerate(row):
            if i < len(headers):
                row_data[f"col_{i}"] = cell
        table_rows.append(row_data)

    return {
        "tag": "table",
        "page_size": len(table_rows),
        "row_height": "low",
        "header_style": {"text_align": "left", "bold": True},
        "columns": columns,
        "rows": table_rows,
    }


def _split_md_into_elements(text: str) -> list[dict]:
    """将 Markdown 文本拆分为飞书卡片元素：Markdown 文本块 + 原生表格组件。

    飞书卡片对 table 组件数量有限制，因此最多渲染 MAX_TABLES 个原生表格，
    超出的表格降级为 Markdown 纯文本渲染。

    参数：
        text: Agent 返回的 Markdown 文本

    返回：
        飞书卡片 elements 列表（包含 markdown 和 table 元素）
    """
    MAX_TABLES = 3
    lines = text.split("\n")
    elements: list[dict] = []
    buf: list[str] = []
    table_count = 0
    i = 0

    def flush_buf():
        content = "\n".join(buf).strip()
        if content:
            elements.append({"tag": "markdown", "content": content})
        buf.clear()

    while i < len(lines):
        line = lines[i]
        if (re.match(r'^\s*\|.+\|', line)
                and i + 1 < len(lines)
                and re.match(r'^\s*\|[\s\-:|]+\|$', lines[i + 1])):
            flush_buf()
            table_lines = []
            while i < len(lines) and re.match(r'^\s*\|.+\|', lines[i]):
                table_lines.append(lines[i])
                i += 1
            if table_count < MAX_TABLES:
                table_elem = _parse_md_table(table_lines)
                if table_elem:
                    elements.append(table_elem)
                    table_count += 1
                    continue
            elements.append({"tag": "markdown", "content": "\n".join(table_lines)})
        else:
            buf.append(line)
            i += 1

    flush_buf()
    return elements


def send_feishu_reply(client: lark.Client, message_id: str, text: str) -> None:
    """以飞书交互式卡片的形式回复消息。

    将 Agent 返回的 Markdown 文本转换为飞书卡片格式：
      - 第一个 # 标题作为卡片头部标题（蓝色主题）
      - 正文中的表格转换为原生 table 组件
      - 其余内容作为 markdown 元素渲染

    参数：
        client: 飞书 API 客户端
        message_id: 要回复的原始消息 ID
        text: Agent 返回的 Markdown 格式回复文本
    """
    title = "DevOps Agent"
    title_match = re.match(r'^#{1,3}\s+(.+)', text.strip())
    if title_match:
        title = title_match.group(1).strip()
        text = text.strip().split("\n", 1)[-1].strip()

    elements = _split_md_into_elements(text)
    if not elements:
        elements = [{"tag": "markdown", "content": text}]

    card = {
        "header": {
            "template": "blue",
            "title": {"tag": "plain_text", "content": title},
        },
        "elements": elements,
    }

    request = (
        ReplyMessageRequest.builder()
        .message_id(message_id)
        .request_body(
            ReplyMessageRequestBody.builder()
            .msg_type("interactive")
            .content(json.dumps(card))
            .build()
        )
        .build()
    )
    response = client.im.v1.message.reply(request)
    if not response.success():
        logger.error("Failed to reply: code=%s msg=%s",
                     response.code, response.msg)


# ── 消息事件处理 ─────────────────────────────────────────────────────────────

def build_message_handler(client: lark.Client):
    """构建飞书消息事件处理器。

    返回一个绑定了飞书客户端的回调函数，当收到 im.message.receive_v1 事件时触发。

    处理流程：
      1. 过滤非文本消息（只处理文本消息）
      2. 去除 @Bot 前缀，提取实际问题文本
      3. 立即添加 emoji 表情确认收到
      4. 在后台线程中异步调用 DevOps Agent 并回复

    参数：
        client: 飞书 API 客户端，用于发送回复和表情

    返回：
        消息事件回调函数
    """

    def on_message(data: lark.im.v1.P2ImMessageReceiveV1) -> None:
        event = data.event
        message = event.message

        # 去重：飞书 WebSocket 可能重复投递同一事件
        with _lock:
            if message.message_id in _processed_msgs:
                logger.info("Skipped duplicate message %s", message.message_id)
                return
            _processed_msgs.add(message.message_id)
            # 防止集合无限膨胀，保留最近 1000 条
            if len(_processed_msgs) > 1000:
                _processed_msgs.clear()

        if message.message_type != "text":
            return

        text = json.loads(message.content).get("text", "").strip()
        if text.startswith("@"):
            text = text.split(" ", 1)[-1].strip()
        if not text:
            return

        add_reaction(client, message.message_id)

        session_key = message.chat_id or event.sender.sender_id.open_id
        logger.info("Received [%s]: %s", session_key, text[:200])

        def _process():
            reply = ask_devops_agent(session_key, text)
            logger.info("Reply [%s]: %s", session_key, reply[:200])
            send_feishu_reply(client, message.message_id, reply)

        threading.Thread(target=_process, daemon=True).start()

    return on_message


# ── 主入口 ───────────────────────────────────────────────────────────────────

def main() -> None:
    """启动飞书 Bot。

    1. 创建飞书 API 客户端（用于发送消息、添加表情等）
    2. 注册消息事件处理器（处理 im.message.receive_v1 事件）
    3. 启动 WebSocket 长连接客户端，保持与飞书服务器的实时连接

    WebSocket 连接会自动重连，配合 systemd Restart=always 实现高可用。
    """
    client = (
        lark.Client.builder()
        .app_id(FEISHU_APP_ID)
        .app_secret(FEISHU_APP_SECRET)
        .log_level(lark.LogLevel.INFO)
        .build()
    )

    event_handler = (
        lark.EventDispatcherHandler.builder("", "")
        .register_p2_im_message_receive_v1(build_message_handler(client))
        .build()
    )

    ws_client = lark.ws.Client(
        FEISHU_APP_ID,
        FEISHU_APP_SECRET,
        event_handler=event_handler,
        log_level=lark.LogLevel.INFO,
    )
    logger.info("Starting Feishu Bot WebSocket client (EC2 mode) …")
    ws_client.start()


if __name__ == "__main__":
    main()
