package com.example.logdistributor.core;

/**
 * 简单的递归下降表达式解析器，支持AND、OR、括号、=、like等操作符
 */
public class Parser {
    private String input;
    private int pos;

    /**
     * 构造解析器
     * @param input HQL表达式字符串
     */
    public Parser(String input) {
        this.input = input.replaceAll("\\s+", ""); // 去空格
        this.pos = 0;
    }

    /**
     * 解析入口
     * @return 表达式AST
     */
    public Expr parse() {
        return parseOr();
    }

    // 解析OR表达式
    private Expr parseOr() {
        Expr left = parseAnd();
        while (match("or")) {
            Expr right = parseAnd();
            left = new BinaryExpr(ExprType.OR, left, right);
        }
        return left;
    }

    // 解析AND表达式
    private Expr parseAnd() {
        Expr left = parseAtom();
        while (match("and")) {
            Expr right = parseAtom();
            left = new BinaryExpr(ExprType.AND, left, right);
        }
        return left;
    }

    // 解析原子表达式（字段 op 值）
    private Expr parseAtom() {
        if (match("(")) {
            Expr expr = parseOr();
            expect(")");
            return expr;
        }
        // 解析字段 op 值
        String field = parseField();
        String op = parseOp();
        String value = parseValue();
        return new AtomExpr(field, op, value);
    }

    // 解析操作符
    private String parseOp() {
        if (match("=")) return "=";
        if (match("like")) return "like";
        throw new RuntimeException("Unexpected operator at position " + pos);
    }

    // 解析字段名
    private String parseField() {
        StringBuilder sb = new StringBuilder();
        while (pos < input.length() && Character.isLetterOrDigit(input.charAt(pos))) {
            sb.append(input.charAt(pos++));
        }
        return sb.toString();
    }

    // 解析值
    private String parseValue() {
        if (match("'")) {
            StringBuilder sb = new StringBuilder();
            while (pos < input.length() && input.charAt(pos) != '\'') {
                sb.append(input.charAt(pos++));
            }
            expect("'");
            return sb.toString();
        } else {
            StringBuilder sb = new StringBuilder();
            while (pos < input.length() && Character.isLetterOrDigit(input.charAt(pos))) {
                sb.append(input.charAt(pos++));
            }
            return sb.toString();
        }
    }

    // 匹配字符串
    private boolean match(String s) {
        if (pos + s.length() <= input.length() && 
            input.substring(pos, pos + s.length()).equalsIgnoreCase(s)) {
            pos += s.length();
            return true;
        }
        return false;
    }

    // 期望匹配字符串
    private void expect(String s) {
        if (!match(s)) {
            throw new RuntimeException("Expected '" + s + "' at position " + pos);
        }
    }
} 