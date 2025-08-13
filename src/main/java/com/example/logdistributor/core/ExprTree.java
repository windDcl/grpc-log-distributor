package com.example.logdistributor.core;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.*;

/**
 * 表达式树节点，代表一个原子条件及其子条件分支
 */
class ExprTreeNode {
    AtomExpr expr; // 当前节点表达式，根节点可为null
    Map<String, ExprTreeNode> children = new HashMap<>(); // key: expr唯一标识
    Set<String> ruleIds = new HashSet<>(); // 叶子节点命中的规则
    boolean isLeaf = false;

    /**
     * 构造根节点
     */
    public ExprTreeNode() {}
    /**
     * 构造普通节点
     * @param expr 原子表达式
     */
    public ExprTreeNode(AtomExpr expr) { this.expr = expr; }
}

/**
 * 表达式树，支持规则的插入、删除、修改、日志匹配等操作
 */
public class ExprTree {
    ExprTreeNode root = new ExprTreeNode();

    // 主干字段优先级列表
    private static final List<String> MAIN_FIELDS = Arrays.asList("源端口");
    private static final Map<String, String> ruleIpMap = new HashMap<>();

    /**
     * 获取原子表达式的主干优先级序号
     */
    private int exprOrder(AtomExpr expr) {
        int idx = MAIN_FIELDS.indexOf(expr.field);
        return idx == -1 ? MAIN_FIELDS.size() : idx;
    }

    /**
     * 插入一条AND分支
     * @param branch 分支原子表达式列表
     * @param ruleId 规则ID
     */
    public void insertBranch(List<AtomExpr> branch, String ruleId) {
        // 对分支内原子表达式排序，主干字段优先
        List<AtomExpr> sortedBranch = new ArrayList<>(branch);
        Collections.sort(sortedBranch, new Comparator<AtomExpr>() {
            @Override
            public int compare(AtomExpr a, AtomExpr b) {
                int oa = exprOrder(a), ob = exprOrder(b);
                if (oa != ob) return Integer.compare(oa, ob);
                int f = a.field.compareTo(b.field);
                if (f != 0) return f;
                int o = a.op.compareTo(b.op);
                if (o != 0) return o;
                return a.value.compareTo(b.value);
            }
        });
        ExprTreeNode node = root;
        for (AtomExpr expr : sortedBranch) {
            String key = expr.field + expr.op + expr.value;
            node = node.children.computeIfAbsent(key, k -> new ExprTreeNode(expr));
        }
        node.isLeaf = true;
        node.ruleIds.add(ruleId);
    }

    /**
     * 插入一组规则的所有分支
     * @param dnfBranches DNF分支列表
     * @param ruleId 规则ID
     */
    public void insertRule(List<List<AtomExpr>> dnfBranches, String ruleId) {
        for (List<AtomExpr> branch : dnfBranches) {
            insertBranch(branch, ruleId);
        }
    }

    /**
     * 删除一条规则的所有分支
     * @param dnfBranches DNF分支列表
     * @param ruleId 规则ID
     */
    public void removeRule(List<List<AtomExpr>> dnfBranches, String ruleId) {
        for (List<AtomExpr> branch : dnfBranches) {
            removeBranch(branch, ruleId, root, 0);
        }
    }

    /**
     * 递归移除分支
     * @return 是否应删除当前节点
     */
    private boolean removeBranch(List<AtomExpr> branch, String ruleId, ExprTreeNode node, int idx) {
        // 排序同插入
        List<AtomExpr> sortedBranch = new ArrayList<>(branch);
        Collections.sort(sortedBranch, new Comparator<AtomExpr>() {
            @Override
            public int compare(AtomExpr a, AtomExpr b) {
                int oa = exprOrder(a), ob = exprOrder(b);
                if (oa != ob) return Integer.compare(oa, ob);
                int f = a.field.compareTo(b.field);
                if (f != 0) return f;
                int o = a.op.compareTo(b.op);
                if (o != 0) return o;
                return a.value.compareTo(b.value);
            }
        });
        if (idx == sortedBranch.size()) {
            node.ruleIds.remove(ruleId);
            if (node.ruleIds.isEmpty()) node.isLeaf = false;
            return node.children.isEmpty() && node.ruleIds.isEmpty();
        }
        AtomExpr expr = sortedBranch.get(idx);
        String key = expr.field + expr.op + expr.value;
        ExprTreeNode child = node.children.get(key);
        if (child == null) return false;
        boolean shouldDelete = removeBranch(sortedBranch, ruleId, child, idx + 1);
        if (shouldDelete) node.children.remove(key);
        return node.children.isEmpty() && node.ruleIds.isEmpty();
    }

    /**
     * 修改规则（等价于先删后增）
     * @param oldDnf 旧DNF分支
     * @param newDnf 新DNF分支
     * @param ruleId 规则ID
     */
    public void updateRule(List<List<AtomExpr>> oldDnf, List<List<AtomExpr>> newDnf, String ruleId) {
        removeRule(oldDnf, ruleId);
        insertRule(newDnf, ruleId);
    }

    /**
     * 打印树结构（递归）
     * @param node 当前节点
     * @param indent 缩进层级
     */
    public static void printTree(ExprTreeNode node, int indent) {
        StringBuilder pad = new StringBuilder();
        for (int i = 0; i < indent; i++) pad.append("  ");
        if (node.expr != null) {
            System.out.print(pad + node.expr.field + node.expr.op + node.expr.value);
            if (node.isLeaf) System.out.print(" [RULES: " + node.ruleIds + "]");
            System.out.println();
        }
        for (ExprTreeNode child : node.children.values()) {
            printTree(child, indent + 1);
        }
    }

    /**
     * 日志匹配，返回所有命中的规则ID
     * @param jsonLog 日志JSON字符串
     * @return 命中的规则ID集合
     */
    public Set<String> matchLog(String jsonLog) {
        try {
            ObjectMapper mapper = new ObjectMapper();
            Map<String, Object> logMap = mapper.readValue(jsonLog, Map.class);
            Set<String> result = new HashSet<>();
            matchNode(root, logMap, result);
            return result;
        } catch (Exception e) {
            throw new RuntimeException("日志解析失败: " + e.getMessage(), e);
        }
    }

    /**
     * 递归匹配节点
     * @param node 当前节点
     * @param logMap 日志字段Map
     * @param result 命中规则ID集合
     */
    private void matchNode(ExprTreeNode node, Map<String, Object> logMap, Set<String> result) {
        if (node.expr != null) {
            Object v = logMap.get(node.expr.field);
            if (v == null) return;
            if ("=".equals(node.expr.op)) {
                if (!v.toString().equals(node.expr.value)) return;
            } else if ("like".equals(node.expr.op)) {
                if (!v.toString().contains(node.expr.value)) return;
            }
        }
        if (node.isLeaf) result.addAll(node.ruleIds);
        for (ExprTreeNode child : node.children.values()) {
            matchNode(child, logMap, result);
        }
    }

    // 测试
    public static void main(String[] args) {
        // 构造多样化规则
        // String[] rules = {
        //     // 简单规则
        //     "源端口=80and源地址='1.1.1.1'",
        //     "目的地址='2.2.2.2'and源端口=80",
        //     // 复杂嵌套
        //     "(源地址='1.1.1.1'or目的地址='2.2.2.2')and源端口=80",
        //     "(源地址='1.1.1.1'and源端口=80)or事件名称=\"网络攻击\"",
        //     // 多层嵌套
        //     "((源地址='1.1.1.1'or目的地址='2.2.2.2')and(协议='TCP'or协议='UDP'))and源端口=80",
        //     // 仅OR
        //     "源地址='3.3.3.3'or目的地址='4.4.4.4'",
        //     // 仅AND
        //     "协议='TCP'and源端口=443and目的端口=8080",
        //     // 复杂混合
        //     "(源地址='5.5.5.5'and(目的地址='6.6.6.6'or目的地址='7.7.7.7'))or(协议='ICMP'and事件名称=\"探测\")",
        //     // 规则完全包含
        //     "源端口=80and源地址='1.1.1.1'and协议='TCP'",
        //     // 规则部分重叠
        //     "源端口=80and协议='TCP'"
        // };
        // ExprTree tree = new ExprTree();
        // Map<String, List<List<AtomExpr>>> ruleIdToDnf = new HashMap<>();
        // for (int i = 0; i < rules.length; i++) {
        //     String rule = rules[i];
        //     String ruleId = "规则" + (i+1);
        //     Parser parser = new Parser(rule);
        //     Expr expr = parser.parse();
        //     List<List<AtomExpr>> dnf = DnfUtils.toDnf(expr);
        //     ruleIdToDnf.put(ruleId, dnf);
        //     tree.insertRule(dnf, ruleId);
        // }
        // System.out.println("初始表达式树结构:");
        // printTree(tree.root, 0);

        // // 删除部分规则
        // System.out.println("\n删除规则3和规则5后:");
        // tree.removeRule(ruleIdToDnf.get("规则3"), "规则3");
        // tree.removeRule(ruleIdToDnf.get("规则5"), "规则5");
        // printTree(tree.root, 0);

        // 修改规则4（变为更复杂的规则）
        // System.out.println("\n修改规则4后:");
        // String newRule4 = "(源端口=80and协议='TCP')or(事件名称=\"网络攻击\"and目的端口=8080)";
        // Parser parser = new Parser(newRule4);
        // Expr expr = parser.parse();
        // List<List<AtomExpr>> newDnf = DnfUtils.toDnf(expr);
        // tree.updateRule(ruleIdToDnf.get("规则4"), newDnf, "规则4");
        // printTree(tree.root, 0);

        // 修改规则10（变为仅协议='TCP'）
        // System.out.println("\n修改规则10后:");
        // String newRule10 = "协议='TCP'";
        // parser = new Parser(newRule10);
        // expr = parser.parse();
        // newDnf = DnfUtils.toDnf(expr);
        // tree.updateRule(ruleIdToDnf.get("规则10"), newDnf, "规则10");
        // printTree(tree.root, 0);

        // // 删除所有规则
        // System.out.println("\n全部删除后:");
        // for (String ruleId : new ArrayList<>(ruleIdToDnf.keySet())) {
        //     tree.removeRule(ruleIdToDnf.get(ruleId), ruleId);
        // }
        // printTree(tree.root, 0);

        // 添加like操作符规则
        // String likeRule = "事件名称 like \"攻击\"";
        // String likeRuleId = "规则_like";
        // Parser likeParser = new Parser(likeRule);
        // Expr likeExpr = likeParser.parse();
        // List<List<AtomExpr>> likeDnf = DnfUtils.toDnf(likeExpr);
        // ruleIdToDnf.put(likeRuleId, likeDnf);
        // tree.insertRule(likeDnf, likeRuleId);

        // 日志匹配测试
        System.out.println("\n日志匹配测试:");
        // String[] logs = {
        //     // 命中规则1、3、4、9、10、规则_like
        //     "{\"源端口\":80,\"源地址\":\"1.1.1.1\",\"协议\":\"TCP\",\"事件名称\":\"网络攻击\"}",
        //     // 命中规则2、3
        //     "{\"源端口\":80,\"目的地址\":\"2.2.2.2\"}",
        //     // 命中规则4（事件名称）和规则_like
        //     "{\"事件名称\":\"网络攻击\"}",
        //     // 命中规则5（多协议）
        //     "{\"源端口\":80,\"协议\":\"UDP\",\"目的地址\":\"2.2.2.2\"}",
        //     // 命中规则7
        //     "{\"协议\":\"TCP\",\"源端口\":443,\"目的端口\":8080}",
        //     // 命中规则8（ICMP探测）
        //     "{\"协议\":\"ICMP\",\"事件名称\":\"探测\",\"源地址\":\"5.5.5.5\",\"目的地址\":\"6.6.6.6\"}",
        //     // 不命中任何规则
        //     "{\"协议\":\"HTTP\",\"源端口\":1234}",
        //     // 只命中规则_like
        //     "{\"事件名称\":\"攻击测试\"}"
        // };
        // for (String log : logs) {
        //     Set<String> matched = tree.matchLog(log);
        //     System.out.println("日志: " + log);
        //     System.out.println("命中的规则: " + matched);
        // }

        // 以下为旧服务启动和线程代码，已被主流程替代，注释掉避免编译报错
        // RuleSyncService syncService = new RuleSyncService(tree);
        // syncService.startSync();
        // System.out.println("[主程序] 规则同步服务已启动，每10秒自动同步MySQL规则。");
        // KafkaLogConsumer kafkaConsumer = new KafkaLogConsumer(tree);
        // Thread kafkaThread = new Thread(kafkaConsumer);
        // kafkaThread.start();
        // System.out.println("[主程序] Kafka日志消费线程已启动。");
        // try { Thread.sleep(60000); } catch (InterruptedException e) { }
    }
} 