package com.topview.orderlog.calculateandrank;

import java.io.Serializable;

public class OrderMessage implements Serializable {

    private Double amount;
    private String customerId;
    private String orderId;
    private String time;

    public OrderMessage() {
    }

    public OrderMessage(Double amount, String customerId, String orderId, String time) {
        this.amount = amount;
        this.customerId = customerId;
        this.orderId = orderId;
        this.time = time;
    }

    public Double getAmount() {
        return amount;
    }

    public void setAmount(Double amount) {
        this.amount = amount;
    }

    public String getCustomerId() {
        return customerId;
    }

    public void setCustomerId(String customerId) {
        this.customerId = customerId;
    }

    public String getOrderId() {
        return orderId;
    }

    public void setOrderId(String orderId) {
        this.orderId = orderId;
    }

    public String getTime() {
        return time;
    }

    public void setTime(String time) {
        this.time = time;
    }

    @Override
    public String toString() {
        return "OrderMessage{" +
                "amount=" + amount +
                ", customerId='" + customerId + '\'' +
                ", orderId='" + orderId + '\'' +
                ", time='" + time + '\'' +
                '}';
    }
}
