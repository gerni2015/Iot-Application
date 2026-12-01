package com.iot.platform.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.io.Serializable;

@JsonIgnoreProperties(ignoreUnknown = true)
public class EnergyBill implements Serializable {
    private String user;
    private Long activeMinutes = 0L;
    private Double energyKwh = 0.0;
    private Double cost = 0.0;
    private Double comfortPercent = 100.0;
    private String day;
    private String timestamp;

    public EnergyBill() {}

    public EnergyBill(String user, Long activeMinutes, Double energyKwh, Double cost, Double comfortPercent, String day, String timestamp) {
        this.user = user;
        this.activeMinutes = activeMinutes;
        this.energyKwh = energyKwh;
        this.cost = cost;
        this.comfortPercent = comfortPercent;
        this.day = day;
        this.timestamp = timestamp;
    }

    public String getUser() { return user; }
    public void setUser(String user) { this.user = user; }

    public Long getActiveMinutes() { return activeMinutes; }
    public void setActiveMinutes(Long activeMinutes) { this.activeMinutes = activeMinutes; }

    public Double getEnergyKwh() { return energyKwh; }
    public void setEnergyKwh(Double energyKwh) { this.energyKwh = energyKwh; }

    public Double getCost() { return cost; }
    public void setCost(Double cost) { this.cost = cost; }

    public Double getComfortPercent() { return comfortPercent; }
    public void setComfortPercent(Double comfortPercent) { this.comfortPercent = comfortPercent; }

    public String getDay() { return day; }
    public void setDay(String day) { this.day = day; }

    public String getTimestamp() { return timestamp; }
    public void setTimestamp(String timestamp) { this.timestamp = timestamp; }

    @Override
    public String toString() {
        return "EnergyBill{" +
                "user='" + user + '\'' +
                ", activeMinutes=" + activeMinutes +
                ", energyKwh=" + energyKwh +
                ", cost=" + cost +
                ", day='" + day + '\'' +
                ", timestamp='" + timestamp + '\'' +
                '}';
    }
}
