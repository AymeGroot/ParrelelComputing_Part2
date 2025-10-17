package client;

import com.rabbitmq.client.*;
import domain.*;
import util.Constants;
import util.RabbitMQUtil;

import java.io.IOException;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;

import static util.Constants.*;

// RPC Client voor communicatie met de server via RabbitMQ
public class RPCClient implements AutoCloseable {
    private final Connection connection;
    private final Channel channel;

    //maakt verbinding en channel aan
    public RPCClient() throws IOException, TimeoutException {
        this.connection = RabbitMQUtil.createConnection();
        this.channel = RabbitMQUtil.createChannel(connection);
    }

    // Vraag lijst van gebouwen op van de server
    public List<BuildingInfo> getBuildings() {
        try {
            // Verstuur RPC request
            byte[] response = call(CLIENT_AGENT_EXCHANGE, AGENT_REQUEST_QUEUE, "getBuildings", NO_ARGUMENTS);
            // Parseer response naar lijst van BuildingInfo objecten
            var reader = OBJECT_MAPPER.readerForListOf(BuildingInfo.class);
            return reader.readValue(response);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    // Reserveer een aantal kamers in een gebouw
    public Reservation reserveRooms(String buildingName, String clientId, int numberOfRooms) {
        try {
            // Maak reserveringsverzoek
            ReservationRequest request = new ReservationRequest(buildingName, clientId, numberOfRooms);
            byte[] requestBody = OBJECT_MAPPER.writeValueAsBytes(request);
            // Verstuur RPC request
            byte[] response = call(CLIENT_AGENT_EXCHANGE, AGENT_REQUEST_QUEUE, "reserveRooms", requestBody);
            // Parseer response naar Reservation object
            return OBJECT_MAPPER.readValue(response, Reservation.class);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    // Bevestig een reservering
    public ActionResult confirmReservation(String reservationId, String clientId) {
        try {
            // Maak bevestigingsverzoek
            ConfirmRequest request = new ConfirmRequest(reservationId, clientId);
            byte[] requestBody = OBJECT_MAPPER.writeValueAsBytes(request);
            // Verstuur RPC request
            byte[] response = call(CLIENT_AGENT_EXCHANGE, AGENT_REQUEST_QUEUE, "confirmReservation", requestBody);
            // Parseer response naar ActionResult
            return OBJECT_MAPPER.readValue(response, ActionResult.class);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    // Annuleer een reservering
    public ActionResult cancelReservation(String reservationId, String clientId) {
        try {
            // Maak annuleringsverzoek
            CancelRequest request = new CancelRequest(reservationId, clientId);
            byte[] requestBody = OBJECT_MAPPER.writeValueAsBytes(request);
            // Verstuur RPC request
            byte[] response = call(CLIENT_AGENT_EXCHANGE, AGENT_REQUEST_QUEUE, "cancelReservation", requestBody);
            // Parseer response naar ActionResult
            return OBJECT_MAPPER.readValue(response, ActionResult.class);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    // Voer een RPC call uit en wacht op response
    private byte[] call(String exchange, String routingKey, String type, byte[] body) throws Exception {
        // Maak unieke callback queue aan
        String callbackQueue = "rpc-callback-" + UUID.randomUUID();
        channel.queueDeclare(callbackQueue, false, false, true, null);
        channel.queueBind(callbackQueue, exchange, callbackQueue);

        // Genereer correlationId voor request/response matching
        String correlationId = RabbitMQUtil.generateCorrelationId();
        AMQP.BasicProperties props = RabbitMQUtil.buildProperties(type, callbackQueue, correlationId);

        // Verstuur bericht
        channel.basicPublish(exchange, routingKey, props, body);

        // Wacht op response met CompletableFuture
        CompletableFuture<byte[]> future = new CompletableFuture<>();
        String tag = channel.basicConsume(callbackQueue, true, (consumerTag, delivery) -> {
            // Controleer of correlationId overeenkomt
            if (delivery.getProperties().getCorrelationId().equals(correlationId)) {
                future.complete(delivery.getBody());
            }
        }, consumerTag -> {});

        // Haal response op en ruim op
        byte[] response = future.get();
        channel.basicCancel(tag);
        channel.queueDelete(callbackQueue);

        return response;
    }

    // Sluit verbinding en channel
    @Override
    public void close() throws Exception {
        channel.close();
        connection.close();
    }
}