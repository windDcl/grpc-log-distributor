package com.example.logdistributor.core;

// 原子表达式，如 字段=值 或 字段 like 值
public class AtomExpr extends Expr {
    String field; // 字段名
    String op;    // 操作符（= 或 like）
    String value; // 匹配值

    /**
     * 构造原子表达式
     * @param field 字段名
     * @param op 操作符（= 或 like）
     * @param value 匹配值
     */
    public AtomExpr(String field, String op, String value) {
        this.type = ExprType.ATOM;
        this.field = field;
        this.op = op;
        this.value = value;
    }
    
    // 添加getter方法
    public String getField() { return field; }
    public String getOp() { return op; }
    public String getValue() { return value; }
} 