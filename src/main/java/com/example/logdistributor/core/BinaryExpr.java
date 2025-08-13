package com.example.logdistributor.core;

// 二元表达式，AND/OR
public class BinaryExpr extends Expr {
    Expr left;  // 左子表达式
    Expr right; // 右子表达式

    /**
     * 构造二元表达式
     * @param type 表达式类型（AND/OR）
     * @param left 左子表达式
     * @param right 右子表达式
     */
    public BinaryExpr(ExprType type, Expr left, Expr right) {
        this.type = type;
        this.left = left;
        this.right = right;
    }
    
    // 添加getter方法
    public Expr getLeft() { return left; }
    public Expr getRight() { return right; }
} 