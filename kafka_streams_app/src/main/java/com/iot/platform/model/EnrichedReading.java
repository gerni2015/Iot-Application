package com.iot.platform.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.io.Serializable;

@JsonIgnoreProperties(ignoreUnknown = true)
public class EnrichedReading implements Serializable {
    private CleanReading reading;
    private UserSettings settings;

    public EnrichedReading() {}

    public EnrichedReading(CleanReading reading, UserSettings settings) {
        this.reading = reading;
        this.settings = (settings != null) ? settings : UserSettings.defaultFor(reading != null ? reading.getUser() : "unknown");
    }

    public CleanReading getReading() { return reading; }
    public void setReading(CleanReading reading) { this.reading = reading; }

    public UserSettings getSettings() { return settings; }
    public void setSettings(UserSettings settings) { this.settings = settings; }

    @Override
    public String toString() {
        return "EnrichedReading{" +
                "reading=" + reading +
                ", settings=" + settings +
                '}';
    }
}
