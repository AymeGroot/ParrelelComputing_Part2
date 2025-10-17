package util;

import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.AMQP;

import java.io.IOException;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeoutException;

/**
 * Utility class for creating RabbitMQ connections and channels,
 * and for building AMQP.BasicProperties with type, replyTo, correlationId.
 */
public class RabbitMQUtil {
    public static Connection createConnection() throws IOException, TimeoutException {
        ConnectionFactory factory = new ConnectionFactory();
        return factory.newConnection();
    }

    public static Channel createChannel(Connection connection) throws IOException {
        return connection.createChannel();
    }

    public static AMQP.BasicProperties buildProperties(String type, String replyTo, String correlationId) {
        return buildProperties(type, replyTo, correlationId, null);
    }

    public static AMQP.BasicProperties buildProperties(String type, String replyTo, String correlationId, Map<String, Object> headers) {
        AMQP.BasicProperties.Builder builder = new AMQP.BasicProperties.Builder()
                .type(type)
                .replyTo(replyTo)
                .correlationId(correlationId);

        if (headers != null) {
            builder.headers(headers);
        }
        return builder.build();
    }

    public static String generateCorrelationId() {
        return UUID.randomUUID().toString();
    }
}