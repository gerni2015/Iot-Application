package com.iot.platform.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.io.Serializable;

@JsonIgnoreProperties(ignoreUnknown = true)
public class HeatpumpCommand implements Serializable {
    private String user;
    private String room;
    private Integer status; // 1 = ON, 0 = OFF
    private String reason;
    private String timestamp;

    public HeatpumpCommand() {}

    public HeatpumpCommand(String user, String room, Integer status, String reason, String timestamp) {
        this.user = user;
        this.room = room;
        this.status = status;
        this.reason = reason;
        this.timestamp = timestamp;
    }

    public String getUser() { return user; }
    public void setUser(String user) { this.user = user; }

    public String getRoom() { return room; }
    public void setRoom(String room) { this.room = room; }

    public Integer getStatus() { return status; }
    public void setStatus(Integer status) { this.status = status; }

    public String getReason() { return reason; }
    public void setReason(String reason) { this.reason = reason; }

    public String getTimestamp() { return timestamp; }
    public void setTimestamp(String timestamp) { this.timestamp = timestamp; }

    public String getRoomKey() {
        return (user != null ? user : "unknown") + "/" + (room != null ? room : "unknown");
    }

    @Override
    public String toString() {
        return "HeatpumpCommand{" +
                "user='" + user + '\'' +
                ", room='" + room + '\'' +
                ", status=" + status +
                ", reason='" + reason + '\'' +
                ", timestamp='" + timestamp + '\'' +
                '}';
    }
}
