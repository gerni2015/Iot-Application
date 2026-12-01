package com.iot.platform.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.io.Serializable;

@JsonIgnoreProperties(ignoreUnknown = true)
public class RawReading implements Serializable {
    private String user;
    private String room;
    private String timestamp;
    private Double value;

    public RawReading() {}

    public RawReading(String user, String room, String timestamp, Double value) {
        this.user = user;
        this.room = room;
        this.timestamp = timestamp;
        this.value = value;
    }

    public String getUser() { return user; }
    public void setUser(String user) { this.user = user; }

    public String getRoom() { return room; }
    public void setRoom(String room) { this.room = room; }

    public String getTimestamp() { return timestamp; }
    public void setTimestamp(String timestamp) { this.timestamp = timestamp; }

    public Double getValue() { return value; }
    public void setValue(Double value) { this.value = value; }

    public String getRoomKey() {
        return (user != null ? user : "unknown") + "/" + (room != null ? room : "unknown");
    }

    @Override
    public String toString() {
        return "RawReading{" +
                "user='" + user + '\'' +
                ", room='" + room + '\'' +
                ", timestamp='" + timestamp + '\'' +
                ", value=" + value +
                '}';
    }
}
