package agent;

import com.rabbitmq.client.*;
import domain.*;
import util.Constants;
import util.RabbitMQUtil;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.ConsoleHandler;
import java.util.logging.Logger;

import static util.Constants.*;

/**
 * Agent Process - Intermediary between Clients and Buildings
 * Flow: Client → Agent → Building → Agent → Client
 *
 * Key Feature: Agents get building registry via fanout from buildings (no agent-agent sync needed)
 */
public class Agent {
    private final static Logger LOGGER = Logger.getLogger(Agent.class.getName());

    static {
        LOGGER.setLevel(java.util.logging.Level.INFO);
        ConsoleHandler handler = new ConsoleHandler();
        handler.setLevel(java.util.logging.Level.INFO);
        LOGGER.addHandler(handler);
        LOGGER.setUseParentHandlers(false);
    }

    // Cache (synced via building fanout registration)
    // ConcurrentHashMap = thread-safe without explicit locking
    private final Map<String, String> buildingNameToId = new ConcurrentHashMap<>();
    private final Map<String, String> buildingIdToQueue = new ConcurrentHashMap<>();

    public void live() {
        try (Connection connection = RabbitMQUtil.createConnection();
             Channel channel = RabbitMQUtil.createChannel(connection)) {

            setupRabbitMQ(channel);
            LOGGER.info("[Agent] ✓ Ready");

            // Keep alive loop
            while (true) Thread.sleep(1000);

        } catch (Exception e) {
            LOGGER.severe("[Agent] Fatal error: " + e.getMessage());
            e.printStackTrace();
        }
    }

    private void setupRabbitMQ(Channel channel) throws IOException {
        // Exchanges
        channel.exchangeDeclare(Constants.CLIENT_AGENT_EXCHANGE, "direct");       // Client ↔ Agent
        channel.exchangeDeclare(Constants.BUILDING_REG_EXCHANGE, "fanout");       // Building → Agent (registration)
        channel.exchangeDeclare(Constants.AGENT_BUILDING_EXCHANGE, "direct");     // Agent → Building

        // Queues (shared = round-robin load balancing across multiple agents)
        channel.queueDeclare(Constants.AGENT_REQUEST_QUEUE, false, false, false, null);
        channel.queueBind(Constants.AGENT_REQUEST_QUEUE, Constants.CLIENT_AGENT_EXCHANGE, Constants.AGENT_REQUEST_QUEUE);

        channel.queueDeclare(Constants.REGISTRATION_QUEUE, false, false, false, null);
        channel.queueBind(Constants.REGISTRATION_QUEUE, Constants.BUILDING_REG_EXCHANGE, ""); // Empty routing key = fanout

        channel.queueDeclare(Constants.AGENT_RESERVE_TEMP_QUEUE, false, false, false, null);
        channel.queueBind(Constants.AGENT_RESERVE_TEMP_QUEUE, Constants.AGENT_BUILDING_EXCHANGE, Constants.AGENT_RESERVE_TEMP_QUEUE);

        // Consumers
        channel.basicConsume(Constants.AGENT_REQUEST_QUEUE, true, (tag, delivery) ->
                handleRequest(delivery, channel), tag -> {});

        channel.basicConsume(Constants.REGISTRATION_QUEUE, true, (tag, delivery) ->
                handleRequest(delivery, channel), tag -> {});

        channel.basicConsume(Constants.AGENT_RESERVE_TEMP_QUEUE, true, (tag, delivery) ->
                handleReserveResponse(delivery, channel), tag -> {});

        LOGGER.info("[Agent] ✓ All consumers registered");
    }

    // Route requests to handlers based on message type (selector pattern)
    private void handleRequest(Delivery delivery, Channel channel) throws IOException {
        String selector = delivery.getProperties().getType(); // Message type as routing key
        String correlationId = delivery.getProperties().getCorrelationId();
        String replyTo = delivery.getProperties().getReplyTo();
        byte[] body = delivery.getBody();

        LOGGER.info(String.format("[Agent] ← %s", selector));

        switch (selector) {
            case "registerBuilding" -> handleRegisterBuilding(body, channel, correlationId, replyTo);
            case "getBuildings" -> handleGetBuildings(channel, correlationId, replyTo);
            case "reserveRooms" -> handleReserveRoom(body, channel, correlationId, replyTo);
            case "confirmReservation" -> handleConfirmReservation(body, channel, correlationId, replyTo);
            case "cancelReservation" -> handleCancelReservation(body, channel, correlationId, replyTo);
        }
    }

    // Register building fanout
    private void handleRegisterBuilding(byte[] body, Channel channel, String correlationId, String replyTo) throws IOException {
        BuildingRegistration reg = OBJECT_MAPPER.readValue(body, BuildingRegistration.class);
        String buildingName = reg.buildingName();
        String buildingQueue = reg.buildingQueue();

        // Check for duplicates (silent fail - should send error response ideally)
        if (buildingNameToId.containsKey(buildingName)) {
            LOGGER.info("[Agent] ⚠ '" + buildingName + "' already registered");
            return;
        }

        // generate unique buildingId
        String buildingId = UUID.randomUUID().toString();
        buildingIdToQueue.put(buildingId, buildingQueue);
        buildingNameToId.put(buildingName, buildingId);

        LOGGER.info("[Agent] ✓ Registered '" + buildingName + "' as " + buildingId);

        // Send success response to building (with buildingId)
        var response = new ActionResult(true, "Registered|" + buildingId);
        AMQP.BasicProperties props = RabbitMQUtil.buildProperties("registerBuildingResponse", buildingQueue, correlationId);
        channel.basicPublish(Constants.AGENT_BUILDING_EXCHANGE, buildingQueue, props, OBJECT_MAPPER.writeValueAsBytes(response));
    }

    // Return list of all buildings (from local cache, synced via fanout)
    private void handleGetBuildings(Channel channel, String correlationId, String replyTo) throws IOException {
        List<BuildingInfo> buildings = new ArrayList<>();
        for (var entry : buildingNameToId.entrySet()) {
            buildings.add(new BuildingInfo(entry.getValue(), entry.getKey(), List.of()));
        }

        LOGGER.info(String.format("[Agent] → Sending %d buildings", buildings.size()));
        AMQP.BasicProperties props = RabbitMQUtil.buildProperties("getBuildingsResponse", replyTo, correlationId);
        channel.basicPublish(Constants.CLIENT_AGENT_EXCHANGE, replyTo, props, OBJECT_MAPPER.writeValueAsBytes(buildings));
    }

    // Forward reservation request to building (or send error if not found)
    private void handleReserveRoom(byte[] body, Channel channel, String correlationId, String replyTo) throws IOException {
        ReservationRequest request = OBJECT_MAPPER.readValue(body, ReservationRequest.class);
        String buildingId = buildingNameToId.get(request.buildingName());

        if (buildingId == null) {
            // Building not found - send error to client
            Reservation error = new Reservation();
            error.setStatus(ReservationStatus.UNAVAILABLE);
            AMQP.BasicProperties props = RabbitMQUtil.buildProperties("reserveRoomsResponse", replyTo, correlationId);
            channel.basicPublish(Constants.CLIENT_AGENT_EXCHANGE, replyTo, props, OBJECT_MAPPER.writeValueAsBytes(error));
        } else {
            // Forward to building with headers for callback routing
            String buildingQueue = buildingIdToQueue.get(buildingId);

            // Headers contain client callback info (multi-hop routing)
            AMQP.BasicProperties props = RabbitMQUtil.buildProperties(
                    "reserveRooms",
                    Constants.AGENT_RESERVE_TEMP_QUEUE, // Building sends response here
                    correlationId,
                    Map.of("clientReplyTo", replyTo, "buildingQueue", buildingQueue)
            );
            channel.basicPublish(Constants.AGENT_BUILDING_EXCHANGE, buildingQueue, props, body);
            LOGGER.info("[Agent] → Forwarded to '" + request.buildingName() + "'");
        }
    }

    // Receive response from building and forward to client
    private void handleReserveResponse(Delivery delivery, Channel channel) throws IOException {
        Map<String, Object> headers = delivery.getProperties().getHeaders();
        if (headers == null) return;

        // Extract client callback queue from headers
        String clientReplyTo = headers.get("clientReplyTo").toString();

        // Forward response directly to client
        LOGGER.info("[Agent] → Forwarding reservation response to client");
        AMQP.BasicProperties props = RabbitMQUtil.buildProperties("reserveRoomsResponse", clientReplyTo,
                delivery.getProperties().getCorrelationId());
        channel.basicPublish(Constants.CLIENT_AGENT_EXCHANGE, clientReplyTo, props, delivery.getBody());
    }

    // Forward confirm to building (extract buildingQueue from reservationId)
    private void handleConfirmReservation(byte[] body, Channel channel, String correlationId, String replyTo) throws IOException {
        ConfirmRequest request = OBJECT_MAPPER.readValue(body, ConfirmRequest.class);
        String reservationId = request.reservationId();

        LOGGER.info(String.format("[Agent] ← Confirm: %s", reservationId));

        // ReservationId format: "uuid:buildingQueue" (embedded routing)
        String[] parts = reservationId.split(":", 2);

        if (parts.length != 2) {
            // Invalid format - send error to client
            LOGGER.warning("[Agent] ✗ Invalid reservation ID format");
            ActionResult error = new ActionResult(false, "Invalid reservation ID");
            AMQP.BasicProperties props = RabbitMQUtil.buildProperties("confirmReservationResponse", replyTo, correlationId);
            channel.basicPublish(Constants.CLIENT_AGENT_EXCHANGE, replyTo, props, OBJECT_MAPPER.writeValueAsBytes(error));
            return;
        }

        String buildingQueue = parts[1]; // Extract buildingQueue from reservationId

        LOGGER.info(String.format("[Agent] → Forwarding CONFIRM to %s", buildingQueue));

        // Forward to building (with client callback in headers)
        AMQP.BasicProperties props = RabbitMQUtil.buildProperties(
                "confirmReservation",
                null, // No replyTo needed (building sends directly to client)
                correlationId,
                Map.of("clientReplyTo", replyTo)
        );
        channel.basicPublish(Constants.AGENT_BUILDING_EXCHANGE, buildingQueue, props, body);
    }

    // Forward cancel to building (same logic as confirm)
    private void handleCancelReservation(byte[] body, Channel channel, String correlationId, String replyTo) throws IOException {
        CancelRequest request = OBJECT_MAPPER.readValue(body, CancelRequest.class);
        String reservationId = request.reservationId();

        LOGGER.info(String.format("[Agent] ← Cancel: %s", reservationId));

        // Extract buildingQueue from reservationId (format: "uuid:buildingQueue")
        String[] parts = reservationId.split(":", 2);

        if (parts.length != 2) {
            LOGGER.warning("[Agent] ✗ Invalid reservation ID format");
            ActionResult error = new ActionResult(false, "Invalid reservation ID");
            AMQP.BasicProperties props = RabbitMQUtil.buildProperties("cancelReservationResponse", replyTo, correlationId);
            channel.basicPublish(Constants.CLIENT_AGENT_EXCHANGE, replyTo, props, OBJECT_MAPPER.writeValueAsBytes(error));
            return;
        }

        String buildingQueue = parts[1];

        LOGGER.info(String.format("[Agent] → Forwarding CANCEL to %s", buildingQueue));

        // Forward to building
        AMQP.BasicProperties props = RabbitMQUtil.buildProperties(
                "cancelReservation",
                null,
                correlationId,
                Map.of("clientReplyTo", replyTo)
        );
        channel.basicPublish(Constants.AGENT_BUILDING_EXCHANGE, buildingQueue, props, body);
    }

    public static void main(String[] args) {
        System.out.println("=".repeat(60));
        System.out.println("   AGENT PROCESS STARTING");
        System.out.println("=".repeat(60));
        new Agent().live();
    }
}