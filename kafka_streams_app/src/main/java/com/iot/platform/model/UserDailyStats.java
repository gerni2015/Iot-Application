package com.iot.platform.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.io.Serializable;

@JsonIgnoreProperties(ignoreUnknown = true)
public class UserDailyStats implements Serializable {
    private String user;
    private long activeMinutes = 0L;
    private double energyKwh = 0.0;
    private double cost = 0.0;
    private long comfortableCount = 0L;
    private long totalReadings = 0L;

    public UserDailyStats() {}

    public UserDailyStats(String user) {
        this.user = user;
    }

    public void addReading(boolean heatpumpOn, int hour, boolean isComfortable) {
        this.totalReadings++;
        if (isComfortable) {
            this.comfortableCount++;
        }

        if (heatpumpOn) {
            this.activeMinutes++;
            double kwhPerMinute = 2.0 / 60.0; // 2 kW * (1/60) h
            this.energyKwh += kwhPerMinute;

            // Tariff calculation based on hour
            double ratePerKwh;
            if (hour >= 0 && hour < 8) {
                // Night (00-08 h): 0.10 €/kWh
                ratePerKwh = 0.10;
            } else if (hour >= 18 && hour < 22) {
                // Peak (18-22 h): 0.25 €/kWh
                ratePerKwh = 0.25;
            } else {
                // Day (08-18 h and 22-24 h): 0.15 €/kWh
                ratePerKwh = 0.15;
            }
            this.cost += kwhPerMinute * ratePerKwh;
        }
    }

    public double getComfortPercent() {
        if (totalReadings == 0) return 100.0;
        return (comfortableCount * 100.0) / totalReadings;
    }

    public String getUser() { return user; }
    public void setUser(String user) { this.user = user; }

    public long getActiveMinutes() { return activeMinutes; }
    public void setActiveMinutes(long activeMinutes) { this.activeMinutes = activeMinutes; }

    public double getEnergyKwh() { return energyKwh; }
    public void setEnergyKwh(double energyKwh) { this.energyKwh = energyKwh; }

    public double getCost() { return cost; }
    public void setCost(double cost) { this.cost = cost; }

    public long getComfortableCount() { return comfortableCount; }
    public void setComfortableCount(long comfortableCount) { this.comfortableCount = comfortableCount; }

    public long getTotalReadings() { return totalReadings; }
    public void setTotalReadings(long totalReadings) { this.totalReadings = totalReadings; }
}
