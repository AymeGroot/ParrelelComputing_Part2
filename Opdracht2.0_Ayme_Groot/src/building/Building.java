package building;

import com.rabbitmq.client.*;
import domain.*;
import util.Constants;
import util.RabbitMQUtil;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Scanner;
import java.util.UUID;
import java.util.concurrent.TimeoutException;
import java.util.logging.ConsoleHandler;
import java.util.logging.Logger;

import static util.Constants.*;

/**
 * Building Process - Manages meeting room reservations
 * Flow: Client → Agent → Building → Agent → Client
 */
public class Building {
    private final static Logger LOGGER = Logger.getLogger(Building.class.getName());

    // Logger configuratie
    static {
        LOGGER.setLevel(java.util.logging.Level.INFO);
        ConsoleHandler handler = new ConsoleHandler();
        handler.setLevel(java.util.logging.Level.INFO);
        LOGGER.addHandler(handler);
        LOGGER.setUseParentHandlers(false);
    }

    private String buildingName;
    private int nrOfRooms;
    private String buildingId;
    private String buildingQueue;
    private final Map<String, Reservation> reservations = new HashMap<>();
    private boolean registered = false;
    private final Object roomLock = new Object(); // Voor thread-safe toegang tot kamers

    // Constructor: initialiseer gebouwnaam en aantal kamers
    public Building(String buildingName, int nrOfRooms) {
        this.buildingName = buildingName;
        this.nrOfRooms = nrOfRooms;
    }

    // Hoofdmethode: start de building process
    public void live() {
        try (Connection connection = RabbitMQUtil.createConnection();
             Channel channel = RabbitMQUtil.createChannel(connection)) {

            // Declareer exchanges voor communicatie
            channel.exchangeDeclare(Constants.BUILDING_REG_EXCHANGE, "fanout");
            channel.exchangeDeclare(Constants.CLIENT_AGENT_EXCHANGE, "direct");
            channel.exchangeDeclare(Constants.AGENT_BUILDING_EXCHANGE, "direct");

            // Maak unieke queue voor dit gebouw
            buildingQueue = "building-queue-" + buildingName + "-" + UUID.randomUUID();
            channel.queueDeclare(buildingQueue, false, false, false, null);
            channel.queueBind(buildingQueue, Constants.AGENT_BUILDING_EXCHANGE, buildingQueue);

            // Start consumer: verwerk berichten van agent
            channel.basicConsume(buildingQueue, true, (consumerTag, delivery) -> {
                handleMessage(delivery, channel);
            }, consumerTag -> {});

            LOGGER.info("[Building] ✓ Consumer started, now periodic registration loop starts.");

            // Periodieke registratie loop: stuur elke 5 seconden registratie via fanout
            while (true) {
                BuildingRegistration registration = new BuildingRegistration(buildingName, buildingQueue);
                String correlationId = RabbitMQUtil.generateCorrelationId();

                AMQP.BasicProperties props = RabbitMQUtil.buildProperties(
                        "registerBuilding", buildingQueue, correlationId);

                channel.basicPublish(Constants.BUILDING_REG_EXCHANGE, "", props,
                        OBJECT_MAPPER.writeValueAsBytes(registration));

                LOGGER.info("[Building] Periodic registration sent via fanout!");
                Thread.sleep(5000); // Wacht 5 seconden
            }

        } catch (IOException | TimeoutException | InterruptedException e) {
            LOGGER.severe("[Building] Error: " + e.getMessage());
            e.printStackTrace();
        }
    }

    // Routeer inkomende berichten op basis van type
    private void handleMessage(Delivery delivery, Channel channel) throws IOException {
        String selector = delivery.getProperties().getType();
        byte[] body = delivery.getBody();

        switch (selector) {
            case "registerBuildingResponse" -> handleRegistrationResponse(body);
            case "reserveRooms" -> handleReserveRoom(body, delivery.getProperties(), channel);
            case "confirmReservation" -> handleConfirmReservation(body, delivery.getProperties(), channel);
            case "cancelReservation" -> handleCancelReservation(body, delivery.getProperties(), channel);
        }
    }

    // Verwerk registratie response: haal buildingId op
    private void handleRegistrationResponse(byte[] body) throws IOException {
        ActionResult result = OBJECT_MAPPER.readValue(body, ActionResult.class);
        if (result.success()) {
            String[] parts = result.message().split("\\|");
            if (parts.length >= 2) {
                buildingId = parts[1];
                registered = true;
                LOGGER.info("[Building] ✓ Assigned ID: " + buildingId);
            }
        }
    }

    // Verwerk kamer reservering: controleer capaciteit en maak PENDING reservering
    // Flow: Agent → Building → Agent (met headers voor client callback)
    private void handleReserveRoom(byte[] body, AMQP.BasicProperties props, Channel channel) throws IOException {
        ReservationRequest request = OBJECT_MAPPER.readValue(body, ReservationRequest.class);
        String customerId = request.clientId();
        int requested = request.numberOfRooms();

        // Haal client callback info uit headers
        Map<String, Object> headers = props.getHeaders();
        String clientReplyTo = headers != null ? headers.get("clientReplyTo").toString() : null;
        String buildingQueueInfo = headers != null ? headers.get("buildingQueue").toString() : buildingQueue;

        Reservation reservation;

        // Thread-safe controle en update van kamers
        synchronized (roomLock) {
            if (requested <= 0) {
                // Ongeldige aanvraag
                reservation = new Reservation();
                reservation.setStatus(ReservationStatus.INVALID);
            } else if (nrOfRooms < requested) {
                // Niet genoeg kamers beschikbaar
                reservation = new Reservation();
                reservation.setStatus(ReservationStatus.UNAVAILABLE);
            } else {
                // Reservering mogelijk: trek kamers af
                nrOfRooms -= requested;

                String reservationId = UUID.randomUUID().toString() + ":" + buildingQueue;

                reservation = new Reservation(reservationId, buildingId, customerId, requested, ReservationStatus.PENDING);
                reservations.put(reservationId, reservation);
                LOGGER.info("[Building] ✓ Reserved " + requested + " rooms, ID: " + reservationId);
            }
        }

        // Stuur response terug naar agent
        String agentQueue = props.getReplyTo();
        if (agentQueue != null && clientReplyTo != null) {
            Map<String, Object> responseHeaders = new HashMap<>();
            responseHeaders.put("clientReplyTo", clientReplyTo);
            responseHeaders.put("buildingQueue", buildingQueueInfo);

            AMQP.BasicProperties responseProps = RabbitMQUtil.buildProperties(
                    "reserveRoomsResponse", agentQueue, props.getCorrelationId(), responseHeaders);

            channel.basicPublish(Constants.AGENT_BUILDING_EXCHANGE, agentQueue, responseProps,
                    OBJECT_MAPPER.writeValueAsBytes(reservation));
        }
    }

    // Bevestig reservering: wijzig status van PENDING → CONFIRMED
    // Flow: Client → Agent → Building → Agent → Client
    private void handleConfirmReservation(byte[] body, AMQP.BasicProperties props, Channel channel) throws IOException {
        ConfirmRequest request = OBJECT_MAPPER.readValue(body, ConfirmRequest.class);
        String reservationId = request.reservationId();

        // Haal client callback uit headers
        Map<String, Object> headers = props.getHeaders();
        String clientReplyTo = headers != null ? headers.get("clientReplyTo").toString() : null;

        ActionResult result;

        // Thread-safe controle en update van reservering
        synchronized (roomLock) {
            Reservation res = reservations.get(reservationId);
            if (res == null) {
                result = new ActionResult(false, "Reservation not found");
            } else if (!res.getCustomerId().equals(request.clientId())) {
                result = new ActionResult(false, "Not your reservation");
            } else if (res.getStatus() == ReservationStatus.CONFIRMED) {
                result = new ActionResult(false, "Already confirmed");
            } else if (res.getStatus() == ReservationStatus.CANCELLED) {
                result = new ActionResult(false, "Already cancelled");
            } else {
                // Bevestig reservering
                res.setStatus(ReservationStatus.CONFIRMED);
                result = new ActionResult(true, "Reservation confirmed");
                LOGGER.info("[Building] ✓ Confirmed: " + reservationId);
            }
        }

        // Stuur response direct naar client (via CLIENT_AGENT_EXCHANGE)
        if (clientReplyTo != null) {
            AMQP.BasicProperties responseProps = RabbitMQUtil.buildProperties(
                    "confirmReservationResponse", clientReplyTo, props.getCorrelationId());
            channel.basicPublish(Constants.CLIENT_AGENT_EXCHANGE, clientReplyTo, responseProps,
                    OBJECT_MAPPER.writeValueAsBytes(result));
        }
    }

    // Annuleer reservering: wijzig status naar CANCELLED en geef kamers vrij
    private void handleCancelReservation(byte[] body, AMQP.BasicProperties props, Channel channel) throws IOException {
        CancelRequest request = OBJECT_MAPPER.readValue(body, CancelRequest.class);
        String reservationId = request.reservationId();

        // Haal client callback uit headers
        Map<String, Object> headers = props.getHeaders();
        String clientReplyTo = headers != null ? headers.get("clientReplyTo").toString() : null;

        ActionResult result;

        // Thread-safe controle en update
        synchronized (roomLock) {
            Reservation res = reservations.get(reservationId);
            if (res == null) {
                result = new ActionResult(false, "Reservation not found");
            } else if (!res.getCustomerId().equals(request.clientId())) {
                result = new ActionResult(false, "Not your reservation");
            } else if (res.getStatus() == ReservationStatus.CANCELLED) {
                result = new ActionResult(false, "Already cancelled");
            } else if (res.getStatus() == ReservationStatus.CONFIRMED) {
                result = new ActionResult(false, "Cannot cancel confirmed reservation");
            } else {
                // Geef kamers terug en annuleer reservering
                nrOfRooms += res.getNumberOfRooms();
                res.setStatus(ReservationStatus.CANCELLED);
                result = new ActionResult(true, "Reservation cancelled");
                LOGGER.info("[Building] ✓ Cancelled: " + reservationId);
            }
        }

        // Stuur response direct naar client
        if (clientReplyTo != null) {
            AMQP.BasicProperties responseProps = RabbitMQUtil.buildProperties(
                    "cancelReservationResponse", clientReplyTo, props.getCorrelationId());
            channel.basicPublish(Constants.CLIENT_AGENT_EXCHANGE, clientReplyTo, responseProps,
                    OBJECT_MAPPER.writeValueAsBytes(result));
        }
    }

    // start building process met user input
    public static void main(String[] args) {
        Scanner scanner = new Scanner(System.in);
        System.out.print("[Building] Enter building name: ");
        String name = scanner.nextLine().trim();
        System.out.print("[Building] Enter number of rooms: ");
        int nrOfRooms = Integer.parseInt(scanner.nextLine().trim());

        new Building(name, nrOfRooms).live();
    }
}