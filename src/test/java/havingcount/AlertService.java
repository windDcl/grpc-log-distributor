package havingcount;

public class AlertService {
    public static void sendAlert(Rule rule) {
        // 这里可以实现实际的告警逻辑，比如发邮件、HTTP请求、短信等
        System.out.println("Alert: Rule " + rule.getRuleId() + " triggered!");
    }
}

