#!/bin/bash
# test_integration.sh
# 自动化端到端测试脚本

set -e

MYSQL_USER="root"
MYSQL_PASS="12345678"
MYSQL_DB="rmk"
KAFKA_BROKER="10.211.55.4:9092"
RULE_ID="test-rule-1"
RULE_TEXT="源端口=80and协议='TCP'"
TARGET_IP="10.211.55.4"
LOG_JSON='{"源端口":80,"协议":"TCP","事件名称":"网络攻击"}'

# 1. 插入测试规则到MySQL
/usr/local/mysql-8.0.30-macos12-arm64/bin/mysql -u$MYSQL_USER -p$MYSQL_PASS $MYSQL_DB <<EOF
DELETE FROM rules WHERE id='$RULE_ID';
INSERT INTO rules (id, rule_text, target_ip) VALUES ('$RULE_ID', "$RULE_TEXT", '$TARGET_IP');
EOF

echo "[TEST] 已插入测试规则到MySQL: $RULE_ID"

# 2. 发送测试日志到Kafka
~/Desktop/grpc-log-distributor/kafka_bin/bin/kafka-console-producer.sh --version > /dev/null 2>&1 || { echo "[ERROR] kafka-console-producer.sh 未找到或不可执行"; exit 1; }
echo "$LOG_JSON" | ~/Desktop/grpc-log-distributor/kafka_bin/bin/kafka-console-producer.sh --topic dcl-test --bootstrap-server $KAFKA_BROKER > /dev/null

echo "[TEST] 已发送测试日志到Kafka: $LOG_JSON"

# 3. 等待并抓取Java程序输出日志
# LOG_FILE="logs/grpc-log-distributor.log"
# echo "[TEST] 等待Java程序处理日志..."
# sleep 3

# echo "[TEST] 最近的Java程序输出："
# tail -n 30 $LOG_FILE | grep -E '\[Kafka日志\]|\[命中的规则\]' 