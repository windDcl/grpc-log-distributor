package havingcount;

public class AggregationService {
    private Rule rule;

    public AggregationService(Rule rule) {
        this.rule = rule;
    }

    public void aggregate(LogEvent event) {
        TimeWindow timeWindow = rule.getTimeWindow();
        if (timeWindow.getEventCount() >= rule.getThreshold()) {
            triggerAlert();
        }
    }

    private void triggerAlert() {
        System.out.println("Alert triggered for rule: " + rule.getRuleId());
        // 可以在这里调用告警服务，例如发送邮件或推送通知
        AlertService.sendAlert(rule);
        // 清空窗口
        rule.getTimeWindow().clearWindow();
    }
}
