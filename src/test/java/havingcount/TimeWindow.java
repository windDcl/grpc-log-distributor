package havingcount;

import java.util.*;

public class TimeWindow {
    private Deque<LogEvent> windowQueue;
    private long windowSizeMillis;

    public TimeWindow(long windowSizeMillis) {
        this.windowQueue = new LinkedList<>();
        this.windowSizeMillis = windowSizeMillis;
    }

    public void addEvent(LogEvent event) {
        // 清理过期事件
        long currentTime = event.getTimestamp();
        while (!windowQueue.isEmpty() && windowQueue.peek().getTimestamp() < currentTime - windowSizeMillis) {
            windowQueue.poll();
        }
        windowQueue.add(event);
    }

    public int getEventCount() {
        return windowQueue.size();
    }

    public void clearWindow() {
        windowQueue.clear();
    }
}

