@FunctionalInterface
public interface SideEffectHandler {
    void execute(String transactionId, State from, State to, Event event, Object context) throws Exception;
}
