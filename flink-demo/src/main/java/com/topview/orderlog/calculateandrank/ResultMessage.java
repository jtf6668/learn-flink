package com.topview.orderlog.calculateandrank;

public class ResultMessage {//按客户分区，按小时分窗，记录窗口时间和该窗口内订单数量和金额的类
    private String customerId;
    private Long hourSumCount;
    private Double hourSumAmount;
    private String startTime;
    private String endTime;

    public ResultMessage() {
    }

    public ResultMessage(String customerId, Long hourSumCount, Double hourSumAmount, String startTime, String endTime) {
        this.customerId = customerId;
        this.hourSumCount = hourSumCount;
        this.hourSumAmount = hourSumAmount;
        this.startTime = startTime;
        this.endTime = endTime;
    }

    public String getCustomerId() {
        return customerId;
    }

    public void setCustomerId(String customerId) {
        this.customerId = customerId;
    }

    public Long getHourSumCount() {
        return hourSumCount;
    }

    public void setHourSumCount(Long hourSumCount) {
        this.hourSumCount = hourSumCount;
    }

    public Double getHourSumAmount() {
        return hourSumAmount;
    }

    public void setHourSumAmount(Double hourSumAmount) {
        this.hourSumAmount = hourSumAmount;
    }

    public String getStartTime() {
        return startTime;
    }

    public void setStartTime(String startTime) {
        this.startTime = startTime;
    }

    public String getEndTime() {
        return endTime;
    }

    public void setEndTime(String endTime) {
        this.endTime = endTime;
    }

    @Override
    public String toString() {
        return "ResultMessage{" +
                "customerId='" + customerId + '\'' +
                ", hourSumCount=" + hourSumCount +
                ", hourSumAmount=" + hourSumAmount +
                ", startTime=" + startTime +
                ", endTime=" + endTime +
                '}';
    }
}
