package havingcount;

public class Main {
    public static void main(String[] args) {
        // 初始化规则管理器, 将规则管理抽象为一个管理者的类
        RuleManager ruleManager = new RuleManager();
        ruleManager.loadRulesFromDatabase();

        // 创建并启动 Kafka 消费者
        KafkaConsumerService kafkaConsumerService = new KafkaConsumerService("dcl-test", "group1", ruleManager);
        new Thread(kafkaConsumerService::consume).start();
    }
}

