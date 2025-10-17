package util;

import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Stores all constants for RabbitMQ exchanges, queues, etc.
 * Use these constants to avoid magic strings in code.
 */
public class Constants {
    // Jackson object mapper is thread-safe; one per process is fine
    public final static ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    // empty message body for commands without arguments
    public final static byte[] NO_ARGUMENTS = new byte[0];

    // Exchange: Client ↔ Agent communication (direct routing)
    public static final String CLIENT_AGENT_EXCHANGE = "client-agent-ex";

    // Queue: Client requests to agents (shared, round-robin)
    public static final String AGENT_REQUEST_QUEUE = "agent-request";

    // Exchange: Building → Agent registration broadcasts (fanout)
    public static final String BUILDING_REG_EXCHANGE = "building-reg-ex";

    // Queue: Building registrations (shared, round-robin)
    public static final String REGISTRATION_QUEUE = "agent-registration";

    // Queue: Agent receives reservation responses from buildings (shared)
    public static final String AGENT_RESERVE_TEMP_QUEUE = "agent-reserve-temp";

    // Exchange: Agent → Building communication (direct routing)
    public static final String AGENT_BUILDING_EXCHANGE = "agent-building-ex";
}