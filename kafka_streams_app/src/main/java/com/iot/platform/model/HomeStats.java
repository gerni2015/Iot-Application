package com.iot.platform.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.io.Serializable;

@JsonIgnoreProperties(ignoreUnknown = true)
public class HomeStats implements Serializable {
    private String user;
    private Double mean;
    private Double min;
    private Double max;
    private Long count = 0L;
    private Double sum = 0.0;
    private String windowStart;
    private String windowEnd;

    public HomeStats() {}

    public HomeStats(String user, Double mean, Double min, Double max, Long count, Double sum, String windowStart, String windowEnd) {
        this.user = user;
        this.mean = mean;
        this.min = min;
        this.max = max;
        this.count = count;
        this.sum = sum;
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
    }

    public HomeStats add(CleanReading reading) {
        if (reading == null || reading.getValue() == null) return this;
        this.user = reading.getUser();
        double val = reading.getValue();
        this.count++;
        this.sum += val;
        this.min = (this.min == null) ? val : Math.min(this.min, val);
        this.max = (this.max == null) ? val : Math.max(this.max, val);
        this.mean = this.sum / this.count;
        return this;
    }

    public String getUser() { return user; }
    public void setUser(String user) { this.user = user; }

    public Double getMean() { return mean; }
    public void setMean(Double mean) { this.mean = mean; }

    public Double getMin() { return min; }
    public void setMin(Double min) { this.min = min; }

    public Double getMax() { return max; }
    public void setMax(Double max) { this.max = max; }

    public Long getCount() { return count; }
    public void setCount(Long count) { this.count = count; }

    public Double getSum() { return sum; }
    public void setSum(Double sum) { this.sum = sum; }

    public String getWindowStart() { return windowStart; }
    public void setWindowStart(String windowStart) { this.windowStart = windowStart; }

    public String getWindowEnd() { return windowEnd; }
    public void setWindowEnd(String windowEnd) { this.windowEnd = windowEnd; }

    @Override
    public String toString() {
        return "HomeStats{" +
                "user='" + user + '\'' +
                ", mean=" + mean +
                ", min=" + min +
                ", max=" + max +
                ", count=" + count +
                ", windowStart='" + windowStart + '\'' +
                ", windowEnd='" + windowEnd + '\'' +
                '}';
    }
}
