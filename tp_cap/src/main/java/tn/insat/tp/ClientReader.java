package tn.insat.tp;

import com.rabbitmq.client.*;
import java.util.concurrent.CompletableFuture;

public class ClientReader {
    private final static String QUERY_EXCHANGE = "query_exchange";

    public static void main(String[] argv) throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");
        try (Connection connection = factory.newConnection();
             Channel channel = connection.createChannel()) {

            channel.exchangeDeclare(QUERY_EXCHANGE, BuiltinExchangeType.FANOUT);
            
            // Create a temporary private queue for replies
            String replyQueueName = channel.queueDeclare().getQueue();
            
            final CompletableFuture<String> response = new CompletableFuture<>();

            DeliverCallback deliverCallback = (consumerTag, delivery) -> {
                String message = new String(delivery.getBody(), "UTF-8");
                System.out.println(" [x] Received response from a replica: '" + message + "'");
                if (!response.isDone()) {
                    response.complete(message);
                }
            };

            channel.basicConsume(replyQueueName, true, deliverCallback, consumerTag -> {});

            String request = "Read Last";
            AMQP.BasicProperties props = new AMQP.BasicProperties
                    .Builder()
                    .replyTo(replyQueueName)
                    .build();

            System.out.println(" [x] Sending request: 'Read Last'");
            channel.basicPublish(QUERY_EXCHANGE, "", props, request.getBytes("UTF-8"));

            System.out.println(" [x] Waiting for at least one response...");
            String result = response.get(); // Blocking wait for first response
            System.out.println(" --- Final Display (First response) ---");
            System.out.println(result);
        }
    }
}
