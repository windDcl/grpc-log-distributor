#!/bin/bash

# 有序日志消费者启动脚本
# 支持不同的配置模式

set -e

# 颜色定义
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# 日志函数
log_info() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

log_warn() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

log_debug() {
    echo -e "${BLUE}[DEBUG]${NC} $1"
}

# 显示帮助信息
show_help() {
    echo "有序日志消费者启动脚本"
    echo ""
    echo "用法: $0 [选项]"
    echo ""
    echo "选项:"
    echo "  -c, --config CONFIG    配置模式 (balanced|high-throughput|low-latency|custom)"
    echo "  -t, --topic TOPIC      Kafka主题名称"
    echo "  -g, --group GROUP      消费者组ID"
    echo "  -b, --bootstrap BOOTSTRAP  Kafka服务器地址"
    echo "  -m, --memory MEMORY    最大内存使用 (MB)"
    echo "  -d, --delay DELAY      最大容忍延迟 (毫秒)"
    echo "  -s, --batch-size SIZE  批次大小"
    echo "  -i, --interval INTERVAL 处理间隔 (毫秒)"
    echo "  -h, --help             显示此帮助信息"
    echo ""
    echo "配置模式说明:"
    echo "  balanced        平衡配置 (默认) - 平衡吞吐量和延迟"
    echo "  high-throughput 高吞吐量配置 - 优先考虑吞吐量"
    echo "  low-latency     低延迟配置 - 优先考虑延迟"
    echo "  custom          自定义配置 - 使用命令行参数"
    echo ""
    echo "示例:"
    echo "  $0 -c balanced -t dcl-test"
    echo "  $0 -c high-throughput -t dcl-test -m 2048"
    echo "  $0 -c custom -t dcl-test -m 1024 -d 500 -s 50"
}

# 默认配置
CONFIG_MODE="balanced"
TOPIC="dcl-test"
GROUP_ID="ordered-log-consumer"
BOOTSTRAP_SERVERS="10.211.55.4:9092,10.211.55.6:9092,10.211.55.7:9092"
MAX_MEMORY=1024
MAX_DELAY=1000
BATCH_SIZE=100
PROCESS_INTERVAL=100

# 解析命令行参数
while [[ $# -gt 0 ]]; do
    case $1 in
        -c|--config)
            CONFIG_MODE="$2"
            shift 2
            ;;
        -t|--topic)
            TOPIC="$2"
            shift 2
            ;;
        -g|--group)
            GROUP_ID="$2"
            shift 2
            ;;
        -b|--bootstrap)
            BOOTSTRAP_SERVERS="$2"
            shift 2
            ;;
        -m|--memory)
            MAX_MEMORY="$2"
            shift 2
            ;;
        -d|--delay)
            MAX_DELAY="$2"
            shift 2
            ;;
        -s|--batch-size)
            BATCH_SIZE="$2"
            shift 2
            ;;
        -i|--interval)
            PROCESS_INTERVAL="$2"
            shift 2
            ;;
        -h|--help)
            show_help
            exit 0
            ;;
        *)
            log_error "未知选项: $1"
            show_help
            exit 1
            ;;
    esac
done

# 验证配置模式
case $CONFIG_MODE in
    balanced|high-throughput|low-latency|custom)
        ;;
    *)
        log_error "无效的配置模式: $CONFIG_MODE"
        show_help
        exit 1
        ;;
esac

# 显示配置信息
log_info "启动有序日志消费者"
log_info "配置模式: $CONFIG_MODE"
log_info "Kafka主题: $TOPIC"
log_info "消费者组: $GROUP_ID"
log_info "Kafka服务器: $BOOTSTRAP_SERVERS"

if [[ "$CONFIG_MODE" == "custom" ]]; then
    log_info "自定义配置:"
    log_info "  最大内存: ${MAX_MEMORY}MB"
    log_info "  最大延迟: ${MAX_DELAY}ms"
    log_info "  批次大小: $BATCH_SIZE"
    log_info "  处理间隔: ${PROCESS_INTERVAL}ms"
fi

# 检查Java环境
if ! command -v java &> /dev/null; then
    log_error "Java未安装或不在PATH中"
    exit 1
fi

JAVA_VERSION=$(java -version 2>&1 | head -n 1 | cut -d'"' -f2)
log_info "Java版本: $JAVA_VERSION"

# 检查项目目录
if [[ ! -f "pom.xml" ]]; then
    log_error "当前目录不是Maven项目根目录"
    exit 1
fi

# 编译项目
log_info "编译项目..."
if ! mvn clean compile -q; then
    log_error "项目编译失败"
    exit 1
fi

# 创建启动类
log_info "创建启动类..."

cat > OrderedConsumerLauncher.java << EOF
import com.example.logdistributor.kafka.*;
import com.example.logdistributor.core.ExprTree;
import java.util.HashMap;
import java.util.Map;

public class OrderedConsumerLauncher {
    public static void main(String[] args) {
        try {
            // 创建规则树（这里需要根据实际情况创建）
            ExprTree exprTree = createExprTree();
            
            // 创建规则IP映射
            Map<String, String> ruleIpMap = createRuleIpMap();
            
            // 根据配置模式创建配置
            OrderedConsumerConfig config;
            switch ("$CONFIG_MODE") {
                case "high-throughput":
                    config = OrderedConsumerConfig.highThroughputConfig();
                    break;
                case "low-latency":
                    config = OrderedConsumerConfig.lowLatencyConfig();
                    break;
                case "custom":
                    config = new OrderedConsumerConfig();
                    config.setMaxBufferSize($((MAX_MEMORY * 1000))); // 转换为消息数量
                    config.setBatchSize($BATCH_SIZE);
                    config.setMaxDelayMs($MAX_DELAY);
                    config.setProcessIntervalMs($PROCESS_INTERVAL);
                    break;
                default:
                    config = OrderedConsumerConfig.balancedConfig();
                    break;
            }
            
            // 创建消费者
            OrderedLogConsumer consumer = new OrderedLogConsumer(
                exprTree, ruleIpMap, "$TOPIC", config
            );
            
            // 启动消费者
            Thread consumerThread = new Thread(consumer);
            consumerThread.setDaemon(false);
            consumerThread.start();
            
            // 定期打印统计信息
            while (true) {
                Thread.sleep(30000); // 每30秒打印一次统计
                consumer.printStats();
            }
            
        } catch (Exception e) {
            System.err.println("启动失败: " + e.getMessage());
            e.printStackTrace();
            System.exit(1);
        }
    }
    
    private static ExprTree createExprTree() {
        // 这里需要根据实际情况创建规则树
        // 暂时返回null，实际使用时需要创建
        System.out.println("警告: 需要创建实际的规则树");
        return null;
    }
    
    private static Map<String, String> createRuleIpMap() {
        Map<String, String> ruleIpMap = new HashMap<>();
        ruleIpMap.put("rule1", "192.168.1.100");
        ruleIpMap.put("rule2", "192.168.1.101");
        ruleIpMap.put("rule3", "192.168.1.102");
        return ruleIpMap;
    }
}
EOF

# 编译启动类
log_info "编译启动类..."
javac -cp "target/classes:$(mvn dependency:build-classpath -q -Dmdep.outputFile=/dev/stdout)" OrderedConsumerLauncher.java

# 启动消费者
log_info "启动消费者..."
java -cp ".:target/classes:$(mvn dependency:build-classpath -q -Dmdep.outputFile=/dev/stdout)" \
     -Xmx${MAX_MEMORY}m \
     -XX:+UseG1GC \
     -XX:MaxGCPauseMillis=200 \
     OrderedConsumerLauncher

# 清理临时文件
cleanup() {
    log_info "清理临时文件..."
    rm -f OrderedConsumerLauncher.java OrderedConsumerLauncher.class
}

trap cleanup EXIT
