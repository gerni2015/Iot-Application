package com.iot.platform.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.io.Serializable;

@JsonIgnoreProperties(ignoreUnknown = true)
public class AlertRecord implements Serializable {
    private String user;
    private String room;
    private String type; // dead_sensor, out_of_safe_range, needs_maintenance
    private String message;
    private String timestamp;

    public AlertRecord() {}

    public AlertRecord(String user, String room, String type, String message, String timestamp) {
        this.user = user;
        this.room = room;
        this.type = type;
        this.message = message;
        this.timestamp = timestamp;
    }

    public String getUser() { return user; }
    public void setUser(String user) { this.user = user; }

    public String getRoom() { return room; }
    public void setRoom(String room) { this.room = room; }

    public String getType() { return type; }
    public void setType(String type) { this.type = type; }

    public String getMessage() { return message; }
    public void setMessage(String message) { this.message = message; }

    public String getTimestamp() { return timestamp; }
    public void setTimestamp(String timestamp) { this.timestamp = timestamp; }

    @Override
    public String toString() {
        return "AlertRecord{" +
                "user='" + user + '\'' +
                ", room='" + room + '\'' +
                ", type='" + type + '\'' +
                ", message='" + message + '\'' +
                ", timestamp='" + timestamp + '\'' +
                '}';
    }
}
