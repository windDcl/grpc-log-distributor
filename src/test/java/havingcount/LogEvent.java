package havingcount;

import com.fasterxml.jackson.databind.ObjectMapper;

public class LogEvent {
    private String eventName;
    private String srcAddress;
    private long timestamp;
    private int ruleId;

    public static LogEvent fromJson(String json) {
        try {
            ObjectMapper mapper = new ObjectMapper();
            return mapper.readValue(json, LogEvent.class);
        } catch (Exception e) {
            e.printStackTrace();
            return null;
        }
    }

    // Getter and Setter methods
    public String getEventName() {
        return eventName;
    }

    public String getSrcAddress() {
        return srcAddress;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public int getRuleId() {
        return ruleId;
    }
}

