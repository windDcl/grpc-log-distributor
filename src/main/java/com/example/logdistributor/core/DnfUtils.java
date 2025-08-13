package com.example.logdistributor.core;

import java.util.ArrayList;
import java.util.List;

/**
 * DnfUtils 工具类：将表达式AST转换为析取范式（DNF）分支列表
 * 每个分支是一组AND的原子表达式，便于后续表达式树构建和规则复用
 */
public class DnfUtils {
    /**
     * 将表达式转换为DNF分支列表，每个分支是一组AND的原子表达式
     * @param expr 表达式AST
     * @return DNF分支列表
     */
    public static List<List<AtomExpr>> toDnf(Expr expr) {
        if (expr instanceof AtomExpr) {
            List<AtomExpr> branch = new ArrayList<>();
            branch.add((AtomExpr) expr);
            List<List<AtomExpr>> res = new ArrayList<>();
            res.add(branch);
            return res;
        } else if (expr instanceof BinaryExpr) {
            BinaryExpr bin = (BinaryExpr) expr;
            if (bin.type == ExprType.AND) {
                List<List<AtomExpr>> left = toDnf(bin.left);
                List<List<AtomExpr>> right = toDnf(bin.right);
                List<List<AtomExpr>> res = new ArrayList<>();
                for (List<AtomExpr> l : left) {
                    for (List<AtomExpr> r : right) {
                        List<AtomExpr> merged = new ArrayList<>();
                        merged.addAll(l);
                        merged.addAll(r);
                        res.add(merged);
                    }
                }
                return res;
            } else if (bin.type == ExprType.OR) {
                List<List<AtomExpr>> left = toDnf(bin.left);
                List<List<AtomExpr>> right = toDnf(bin.right);
                List<List<AtomExpr>> res = new ArrayList<>();
                res.addAll(left);
                res.addAll(right);
                return res;
            }
        }
        throw new RuntimeException("Unknown expr type");
    }

    /**
     * 测试方法：演示DNF转换效果
     */
    public static void main(String[] args) {
        String rule = "(源地址='1.1.1.1'or目的地址='2.2.2.2')and源端口=80";
        Parser parser = new Parser(rule);
        Expr expr = parser.parse();
        List<List<AtomExpr>> dnf = toDnf(expr);
        System.out.println("DNF分支:");
        for (List<AtomExpr> branch : dnf) {
            System.out.print("[");
            for (int i = 0; i < branch.size(); i++) {
                AtomExpr atom = branch.get(i);
                System.out.print(atom.field + atom.op + atom.value);
                if (i < branch.size() - 1) System.out.print(" AND ");
            }
            System.out.println("]");
        }
    }
} 