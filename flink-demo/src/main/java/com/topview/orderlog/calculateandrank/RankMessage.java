package com.topview.orderlog.calculateandrank;

public class RankMessage {//记录排序后的订单金额排名的类
    private String customerId;
    private Double theFirstAmount;
    private String theFirstTime;
    private Double theSecondAmount;
    private String theSecondTime;
    private Double theThirdAmount;
    private String theThirdTime;

    public RankMessage() {
    }

    public RankMessage(String customerId, Double theFirstAmount, String theFirstTime, Double theSecondAmount, String theSecondTime, Double theThirdAmount, String theThirdTime) {
        this.customerId = customerId;
        this.theFirstAmount = theFirstAmount;
        this.theFirstTime = theFirstTime;
        this.theSecondAmount = theSecondAmount;
        this.theSecondTime = theSecondTime;
        this.theThirdAmount = theThirdAmount;
        this.theThirdTime = theThirdTime;
    }


    public String getCustomerId() {
        return customerId;
    }

    public void setCustomerId(String customerId) {
        this.customerId = customerId;
    }

    public Double getTheFirstAmount() {
        return theFirstAmount;
    }

    public void setTheFirstAmount(Double theFirstAmount) {
        this.theFirstAmount = theFirstAmount;
    }

    public String getTheFirstTime() {
        return theFirstTime;
    }

    public void setTheFirstTime(String theFirstTime) {
        this.theFirstTime = theFirstTime;
    }

    public Double getTheSecondAmount() {
        return theSecondAmount;
    }

    public void setTheSecondAmount(Double theSecondAmount) {
        this.theSecondAmount = theSecondAmount;
    }

    public String getTheSecondTime() {
        return theSecondTime;
    }

    public void setTheSecondTime(String theSecondTime) {
        this.theSecondTime = theSecondTime;
    }

    public Double getTheThirdAmount() {
        return theThirdAmount;
    }

    public void setTheThirdAmount(Double theThirdAmount) {
        this.theThirdAmount = theThirdAmount;
    }

    public String getTheThirdTime() {
        return theThirdTime;
    }

    public void setTheThirdTime(String theThirdTime) {
        this.theThirdTime = theThirdTime;
    }

    @Override
    public String toString() {
        return "RankMessage{" +
                "customerId='" + customerId + '\'' +
                ", theFirstAmount=" + theFirstAmount +
                ", theFirstTime='" + theFirstTime + '\'' +
                ", theSecondAmount=" + theSecondAmount +
                ", theSecondTime='" + theSecondTime + '\'' +
                ", theThirdAmount=" + theThirdAmount +
                ", theThirdTime='" + theThirdTime + '\'' +
                '}';
    }
}
