package com.example.logdistributor.core;

public class ExprParserDemo {
    public static void main(String[] args) {
        // 测试表达式解析
        String[] testExprs = {
            "源端口=80",
            "源端口=80 and 目标端口=443",
            "源端口=80 or 目标端口=443",
            "(源端口=80 and 目标端口=443) or 源端口=8080",
            "源端口 like '80%' and 目标端口=443"
        };

        for (String expr : testExprs) {
            System.out.println("解析表达式: " + expr);
            try {
                Parser parser = new Parser(expr);
                Expr ast = parser.parse();
                System.out.println("AST:");
                printAST(ast, 0);
                System.out.println();
            } catch (Exception e) {
                System.err.println("解析失败: " + e.getMessage());
            }
        }
    }

    // 打印AST
    static void printAST(Expr expr, int indent) {
        StringBuilder spaces = new StringBuilder();
        for (int i = 0; i < indent; i++) {
            spaces.append("  ");
        }
        String indentStr = spaces.toString();
        
        if (expr instanceof AtomExpr) {
            AtomExpr atom = (AtomExpr) expr;
            System.out.println(indentStr + "ATOM(" + atom.getField() + " " + atom.getOp() + " " + atom.getValue() + ")");
        } else if (expr instanceof BinaryExpr) {
            BinaryExpr binary = (BinaryExpr) expr;
            System.out.println(indentStr + binary.type + "(");
            printAST(binary.getLeft(), indent + 1);
            printAST(binary.getRight(), indent + 1);
            System.out.println(indentStr + ")");
        }
    }
} 