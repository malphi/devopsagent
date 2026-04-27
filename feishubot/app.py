"""
飞书 Bot — AWS DevOps Agent SRE 对话助手

通过 lark-oapi SDK 建立 WebSocket 长连接，实时接收飞书群聊消息，
转发给 AWS DevOps Agent 进行自动化运维调查，并将结果以交互式卡片形式回复到飞书。

工作流程：
  飞书用户 @Bot 发送问题
    → Bot 通过 WebSocket 收到消息
    → 添加 emoji 表情确认收到（即时反馈）
    → 异步调用 AWS DevOps Agent API 获取回答
    → 将 Agent 回复转换为飞书交互式卡片
    → 回复到原消息（支持 Markdown 表格、代码块等）

所需环境变量：
  FEISHU_APP_ID          - 飞书应用的 App ID（在飞书开放平台获取）
  FEISHU_APP_SECRET      - 飞书应用的 App Secret
  DEVOPS_AGENT_SPACE_ID  - AWS DevOps Agent 的 Space ID
  AWS_REGION             - (可选) AWS 区域，默认 us-east-1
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

# ── 环境变量 ─────────────────────────────────────────────────────────────────
# 飞书应用凭证，通过 K8s Secret 以环境变量形式注入
FEISHU_APP_ID = os.environ["FEISHU_APP_ID"]
FEISHU_APP_SECRET = os.environ["FEISHU_APP_SECRET"]
# DevOps Agent 的 Space ID，标识要对话的 Agent 实例
AGENT_SPACE_ID = os.environ["DEVOPS_AGENT_SPACE_ID"]
AWS_REGION = os.environ.get("AWS_REGION", "us-east-1")

# ── AWS DevOps Agent 客户端 ──────────────────────────────────────────────────
# 通过 IRSA（IAM Roles for Service Accounts）自动获取临时凭证，无需 Access Key
devops = boto3.client("devops-agent", region_name=AWS_REGION)

# ── 会话缓存 ─────────────────────────────────────────────────────────────────
# 每个飞书会话（群聊/私聊）对应一个 DevOps Agent 的 executionId，
# 保持上下文连贯，同一会话内的多轮对话共享同一个 execution。
# Pod 重启后缓存清空，下次对话会自动创建新的 execution。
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
            # 调用 DevOps Agent API 创建新的对话会话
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
        # 发送消息到 Agent，返回流式事件
        resp = devops.send_message(
            agentSpaceId=AGENT_SPACE_ID,
            executionId=execution_id,
            content=query,
        )
        # 按内容块索引分组收集文本片段
        # Agent 可能返回多个 contentBlock（如思考过程 + 最终回答），
        # 我们取最后一个 block 作为用户可见的回复
        blocks: dict[int, list[str]] = {}
        for event in resp.get("events", []):
            if "contentBlockDelta" in event:
                # 文本增量事件：包含一个文本片段
                block = event["contentBlockDelta"]
                idx = block.get("contentBlockIndex", 0)
                delta = block.get("delta", {})
                text_delta = delta.get("textDelta", {})
                if "text" in text_delta:
                    blocks.setdefault(idx, []).append(text_delta["text"])
            elif "responseFailed" in event:
                # Agent 返回错误
                err = event["responseFailed"]
                logger.error("Agent response failed: %s", err.get("errorMessage"))
                return f"DevOps Agent 返回错误：{err.get('errorMessage', 'unknown')}"

        if not blocks:
            return "（DevOps Agent 未返回内容）"

        # 取最后一个内容块（索引最大的），拼接所有文本片段
        last_idx = max(blocks.keys())
        return "".join(blocks[last_idx])

    except Exception:
        logger.exception("DevOps Agent call failed")
        # 调用失败时清除会话缓存，下次对话会创建新的 execution，避免卡死在异常状态
        with _lock:
            _sessions.pop(session_key, None)
        return "调用 DevOps Agent 失败，已重置会话，请重试。"


# ── Markdown → 飞书 Post 富文本转换 ──────────────────────────────────────────
# 飞书的 Post（富文本）消息格式不支持原生 Markdown，
# 需要将 Agent 返回的 Markdown 转换为飞书的结构化元素。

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
        # 添加匹配位置之前的普通文本
        if m.start() > last_end:
            elements.append({"tag": "text", "text": text[last_end:m.start()]})
        if m.group(1) is not None:
            # **粗体** → 加粗文本
            elements.append({"tag": "text", "text": m.group(1), "style": ["bold"]})
        elif m.group(2) is not None:
            # `代码` → 用「」包裹的加粗文本（飞书 Post 不支持行内代码样式）
            elements.append({"tag": "text", "text": f"「{m.group(2)}」", "style": ["bold"]})
        elif m.group(3) is not None:
            # [文字](URL) → 超链接
            elements.append({"tag": "a", "text": m.group(3), "href": m.group(4)})
        last_end = m.end()
    # 添加最后一段普通文本
    if last_end < len(text):
        elements.append({"tag": "text", "text": text[last_end:]})
    # 如果没有任何匹配，整行作为普通文本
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

        # 标题行：第一个标题提取为 Post 标题，后续标题作为加粗段落
        heading_match = re.match(r'^(#{1,3})\s+(.+)', line)
        if heading_match:
            heading_text = heading_match.group(2).strip()
            if not title:
                title = heading_text
            else:
                content.append([{"tag": "text", "text": heading_text, "style": ["bold"]}])
            i += 1
            continue

        # 围栏代码块：``` 开始到 ``` 结束
        if line.strip().startswith("```"):
            lang = line.strip().removeprefix("```").strip()
            code_lines: list[str] = []
            i += 1
            while i < len(lines) and not lines[i].strip().startswith("```"):
                code_lines.append(lines[i])
                i += 1
            i += 1  # 跳过结束的 ```
            code_text = "\n".join(code_lines)
            content.append([{"tag": "text", "text": f"```{lang}\n{code_text}\n```"}])
            continue

        # Markdown 表格：以 | 开头的行，过滤掉分隔行（|---|---|）
        if re.match(r'^\s*\|.+\|', line):
            table_lines: list[str] = []
            while i < len(lines) and re.match(r'^\s*\|.+\|', lines[i]):
                # 跳过分隔行（只包含 -、:、|、空格的行）
                if not re.match(r'^\s*\|[\s\-:|]+\|$', lines[i]):
                    table_lines.append(lines[i].strip())
                i += 1
            if table_lines:
                content.append([{"tag": "text", "text": "\n".join(table_lines)}])
            continue

        # 无序列表项：以 *、-、+ 开头，支持缩进层级
        bullet_match = re.match(r'^(\s*)[*\-+]\s+(.+)', line)
        if bullet_match:
            indent = len(bullet_match.group(1))
            prefix = "  " * (indent // 2) + "• "  # 根据缩进深度添加缩进前缀
            content.append(_inline_parse(prefix + bullet_match.group(2)))
            i += 1
            continue

        # 有序列表项：以数字. 或数字) 开头
        num_match = re.match(r'^(\s*)\d+[.)]\s+(.+)', line)
        if num_match:
            content.append(_inline_parse(line))
            i += 1
            continue

        # 水平分隔线：三个以上的 -、*、_
        if re.match(r'^-{3,}$|^\*{3,}$|^_{3,}$', line.strip()):
            content.append([{"tag": "text", "text": "─" * 20}])
            i += 1
            continue

        # 空行：直接跳过
        if not line.strip():
            i += 1
            continue

        # 普通段落：解析行内格式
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
# 交互式卡片（Interactive Card）比 Post 富文本有更好的展示效果，
# 支持原生 Markdown 渲染和结构化表格组件。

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
    # 至少需要：表头 + 分隔行 + 1 行数据
    if len(lines) < 3:
        return None

    # 解析表头（第一行）
    headers = [c.strip() for c in lines[0].strip().strip("|").split("|")]
    # 第二行是分隔行（|---|---|），跳过
    # 解析数据行（第三行开始）
    rows = []
    for row_line in lines[2:]:
        cells = [c.strip() for c in row_line.strip().strip("|").split("|")]
        rows.append(cells)
    if not headers:
        return None

    # 构建列定义：每列包含内部名称、显示名称、数据类型
    columns = []
    for i, h in enumerate(headers):
        columns.append({
            "name": f"col_{i}",
            "display_name": h,
            "data_type": "text",
            "width": "auto",
        })

    # 构建行数据：每行是一个字典，key 为列名，value 为单元格内容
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

    处理逻辑：
      1. 逐行扫描，遇到表格时尝试解析为原生 table 组件
      2. 非表格内容累积到缓冲区，flush 时作为 markdown 元素输出
      3. 表格数量超限后，降级为 markdown 文本

    参数：
        text: Agent 返回的 Markdown 文本

    返回：
        飞书卡片 elements 列表（包含 markdown 和 table 元素）
    """
    MAX_TABLES = 3  # 飞书卡片单张卡片最多支持的表格组件数量
    lines = text.split("\n")
    elements: list[dict] = []
    buf: list[str] = []       # 非表格内容的缓冲区
    table_count = 0
    i = 0

    def flush_buf():
        """将缓冲区中的文本作为 markdown 元素输出。"""
        content = "\n".join(buf).strip()
        if content:
            elements.append({"tag": "markdown", "content": content})
        buf.clear()

    while i < len(lines):
        line = lines[i]
        # 检测表格：当前行以 | 开头，且下一行是分隔行（|---|---|）
        if (re.match(r'^\s*\|.+\|', line)
                and i + 1 < len(lines)
                and re.match(r'^\s*\|[\s\-:|]+\|$', lines[i + 1])):
            # 遇到表格，先 flush 之前积累的文本
            flush_buf()
            # 收集完整的表格行
            table_lines = []
            while i < len(lines) and re.match(r'^\s*\|.+\|', lines[i]):
                table_lines.append(lines[i])
                i += 1
            # 未超过表格数量限制，尝试解析为原生表格
            if table_count < MAX_TABLES:
                table_elem = _parse_md_table(table_lines)
                if table_elem:
                    elements.append(table_elem)
                    table_count += 1
                    continue
            # 超出限制或解析失败，降级为 markdown 文本渲染
            elements.append({"tag": "markdown", "content": "\n".join(table_lines)})
        else:
            # 非表格行，添加到缓冲区
            buf.append(line)
            i += 1

    # 处理剩余缓冲区内容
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
    # 提取第一个标题作为卡片标题
    title = "DevOps Agent"
    title_match = re.match(r'^#{1,3}\s+(.+)', text.strip())
    if title_match:
        title = title_match.group(1).strip()
        # 从正文中移除标题行
        text = text.strip().split("\n", 1)[-1].strip()

    # 将正文拆分为卡片元素（markdown 块 + 原生表格）
    elements = _split_md_into_elements(text)
    if not elements:
        elements = [{"tag": "markdown", "content": text}]

    # 构建交互式卡片结构
    card = {
        "header": {
            "template": "blue",  # 蓝色主题头部
            "title": {"tag": "plain_text", "content": title},
        },
        "elements": elements,
    }

    # 调用飞书 API 回复消息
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

    使用异步线程处理是因为 Agent 调用可能耗时较长（数十秒），
    不能阻塞 WebSocket 事件循环，否则会影响其他消息的接收。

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

        # 只处理文本消息，忽略图片、文件等其他类型
        if message.message_type != "text":
            return

        # 提取消息文本内容
        text = json.loads(message.content).get("text", "").strip()
        # 去除 @Bot 的 mention 前缀（格式为 "@Bot名 实际内容"）
        if text.startswith("@"):
            text = text.split(" ", 1)[-1].strip()
        if not text:
            return

        # 立即添加 emoji 表情，给用户即时反馈（"正在处理中"）
        add_reaction(client, message.message_id)

        # 使用 chat_id 作为会话标识（群聊场景），私聊场景用 open_id
        session_key = message.chat_id or event.sender.sender_id.open_id
        logger.info("Received [%s]: %s", session_key, text[:200])

        def _process():
            """后台线程：调用 Agent 并回复，避免阻塞 WebSocket 事件循环。"""
            reply = ask_devops_agent(session_key, text)
            logger.info("Reply [%s]: %s", session_key, reply[:200])
            send_feishu_reply(client, message.message_id, reply)

        # 启动守护线程异步处理，主线程继续接收新消息
        threading.Thread(target=_process, daemon=True).start()

    return on_message


# ── 主入口 ───────────────────────────────────────────────────────────────────

def main() -> None:
    """启动飞书 Bot。

    1. 创建飞书 API 客户端（用于发送消息、添加表情等）
    2. 注册消息事件处理器（处理 im.message.receive_v1 事件）
    3. 启动 WebSocket 长连接客户端，保持与飞书服务器的实时连接

    WebSocket 连接会自动重连，适合作为 K8s Deployment 长期运行。
    """
    # 创建飞书 API 客户端，用于调用飞书 Open API（发消息、加表情等）
    client = (
        lark.Client.builder()
        .app_id(FEISHU_APP_ID)
        .app_secret(FEISHU_APP_SECRET)
        .log_level(lark.LogLevel.INFO)
        .build()
    )

    # 注册事件处理器：当收到新消息时，调用 build_message_handler 返回的回调函数
    event_handler = (
        lark.EventDispatcherHandler.builder("", "")  # 空字符串表示不验证 encrypt key 和 verification token
        .register_p2_im_message_receive_v1(build_message_handler(client))
        .build()
    )

    # 创建 WebSocket 客户端，建立与飞书服务器的长连接
    # 连接建立后，飞书会通过这条连接实时推送事件（如新消息），
    # 无需配置 Webhook URL 或暴露公网端口
    ws_client = lark.ws.Client(
        FEISHU_APP_ID,
        FEISHU_APP_SECRET,
        event_handler=event_handler,
        log_level=lark.LogLevel.INFO,
    )
    logger.info("Starting Feishu Bot WebSocket client …")
    # start() 是阻塞调用，会一直运行直到进程退出
    ws_client.start()


if __name__ == "__main__":
    main()
