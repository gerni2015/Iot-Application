package com.iot.platform.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.io.Serializable;

@JsonIgnoreProperties(ignoreUnknown = true)
public class UserSettings implements Serializable {
    private String user;
    private String mode = "comfort"; // comfort, eco, away
    private Double min = 20.0;
    private Double max = 25.0;
    private String timestamp;

    public UserSettings() {}

    public UserSettings(String user, String mode, Double min, Double max, String timestamp) {
        this.user = user;
        this.mode = mode != null ? mode.toLowerCase() : "comfort";
        this.min = min != null ? min : 20.0;
        this.max = max != null ? max : 25.0;
        this.timestamp = timestamp;
    }

    public static UserSettings defaultFor(String user) {
        return new UserSettings(user, "comfort", 20.0, 25.0, null);
    }

    public String getUser() { return user; }
    public void setUser(String user) { this.user = user; }

    public String getMode() { return mode != null ? mode.toLowerCase() : "comfort"; }
    public void setMode(String mode) { this.mode = mode != null ? mode.toLowerCase() : "comfort"; }

    public Double getMin() { return min; }
    public void setMin(Double min) { this.min = min; }

    public Double getMax() { return max; }
    public void setMax(Double max) { this.max = max; }

    public String getTimestamp() { return timestamp; }
    public void setTimestamp(String timestamp) { this.timestamp = timestamp; }

    public double getEffectiveMin() {
        String m = getMode();
        switch (m) {
            case "eco":
                return 17.0;
            case "away":
                return 12.0; // Anti-freeze threshold
            case "comfort":
            default:
                return (min != null) ? min : 20.0;
        }
    }

    public double getEffectiveMax() {
        String m = getMode();
        switch (m) {
            case "eco":
                return 20.0;
            case "away":
                return 12.0;
            case "comfort":
            default:
                return (max != null) ? max : 25.0;
        }
    }

    @Override
    public String toString() {
        return "UserSettings{" +
                "user='" + user + '\'' +
                ", mode='" + mode + '\'' +
                ", min=" + min +
                ", max=" + max +
                ", timestamp='" + timestamp + '\'' +
                '}';
    }
}
