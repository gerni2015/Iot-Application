package com.iot.platform.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.io.Serializable;

@JsonIgnoreProperties(ignoreUnknown = true)
public class LeaderboardEntry implements Serializable {
    private String user;
    private Double energyCost = 0.0;
    private Integer rankEnergy = 1;
    private Double comfortPercent = 100.0;
    private String timestamp;

    public LeaderboardEntry() {}

    public LeaderboardEntry(String user, Double energyCost, Integer rankEnergy, Double comfortPercent, String timestamp) {
        this.user = user;
        this.energyCost = energyCost;
        this.rankEnergy = rankEnergy;
        this.comfortPercent = comfortPercent;
        this.timestamp = timestamp;
    }

    public String getUser() { return user; }
    public void setUser(String user) { this.user = user; }

    public Double getEnergyCost() { return energyCost; }
    public void setEnergyCost(Double energyCost) { this.energyCost = energyCost; }

    public Integer getRankEnergy() { return rankEnergy; }
    public void setRankEnergy(Integer rankEnergy) { this.rankEnergy = rankEnergy; }

    public Double getComfortPercent() { return comfortPercent; }
    public void setComfortPercent(Double comfortPercent) { this.comfortPercent = comfortPercent; }

    public String getTimestamp() { return timestamp; }
    public void setTimestamp(String timestamp) { this.timestamp = timestamp; }

    @Override
    public String toString() {
        return "LeaderboardEntry{" +
                "user='" + user + '\'' +
                ", energyCost=" + energyCost +
                ", rankEnergy=" + rankEnergy +
                ", comfortPercent=" + comfortPercent +
                ", timestamp='" + timestamp + '\'' +
                '}';
    }
}
