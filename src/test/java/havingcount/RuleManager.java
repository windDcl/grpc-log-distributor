package havingcount;

import java.util.*;

public class RuleManager {
    private Map<Integer, Rule> ruleMap;

    public RuleManager() {
        this.ruleMap = new HashMap<>();
    }

    public void addRule(Rule rule) {
        ruleMap.put(rule.getRuleId(), rule);
    }

    public Rule getRule(int ruleId) {
        return ruleMap.get(ruleId);
    }

    // 从数据库加载规则（示例方法）
    public void loadRulesFromDatabase() {
        // 这里可以查询 MySQL 获取规则
        // 示例：从数据库加载规则并添加到规则管理器
        Rule rule1 = new Rule(123, 15000, 3);
        addRule(rule1);
    }
}
