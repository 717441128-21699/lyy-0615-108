public enum Event {
    PAY("支付"),
    SHIP("发货"),
    CONFIRM("确认收货"),
    CANCEL("取消"),
    APPLY_REFUND("申请退款"),
    COMPLETE_REFUND("完成退款");

    private final String description;

    Event(String description) {
        this.description = description;
    }

    public String getDescription() {
        return description;
    }
}
