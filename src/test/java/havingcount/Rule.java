package havingcount;

public class Rule {
    private int ruleId;
    private TimeWindow timeWindow;
    private AggregationService aggregationService;
    private int threshold;

    public Rule(int ruleId, long windowSizeMillis, int threshold) {
        this.ruleId = ruleId;
        this.timeWindow = new TimeWindow(windowSizeMillis);
        this.aggregationService = new AggregationService(this);
        this.threshold = threshold;
    }

    public int getRuleId() {
        return ruleId;
    }

    public TimeWindow getTimeWindow() {
        return timeWindow;
    }

    public AggregationService getAggregationService() {
        return aggregationService;
    }

    public int getThreshold() {
        return threshold;
    }
}
