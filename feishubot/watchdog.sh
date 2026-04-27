#!/bin/bash
# feishu-bot 守护脚本
# 每 30 秒检查一次：
#   1. feishu-bot 进程是否存在
#   2. 是否有到飞书的 WebSocket 连接（443 端口的 ESTABLISHED 连接）
# 任一检查失败则重启服务

INTERVAL=30
SERVICE=feishu-bot
LOG_TAG=feishu-bot-watchdog

while true; do
    sleep $INTERVAL

    # 检查 systemd 服务是否 active
    if ! systemctl is-active --quiet $SERVICE; then
        logger -t $LOG_TAG "Service $SERVICE is not active, restarting..."
        systemctl restart $SERVICE
        sleep 10
        continue
    fi

    # 检查 python 进程是否存在
    PID=$(systemctl show -p MainPID --value $SERVICE)
    if [ "$PID" = "0" ] || ! kill -0 "$PID" 2>/dev/null; then
        logger -t $LOG_TAG "Process PID=$PID not found, restarting..."
        systemctl restart $SERVICE
        sleep 10
        continue
    fi

    # 检查是否有到外部 443 端口的 TCP 连接（飞书 WebSocket）
    if ! ss -tnp 2>/dev/null | grep "pid=$PID" | grep -q ":443"; then
        logger -t $LOG_TAG "No WebSocket connection found for PID=$PID, restarting..."
        systemctl restart $SERVICE
        sleep 10
        continue
    fi
done
