package tn.insat.tp;

import com.rabbitmq.client.*;
import java.util.*;
import java.util.concurrent.*;

public class ClientReaderV2 {
    private final static String QUERY_EXCHANGE = "query_exchange";
    private final static int TOTAL_REPLICAS = 3;

    public static void main(String[] argv) throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");
        try (Connection connection = factory.newConnection();
             Channel channel = connection.createChannel()) {

            channel.exchangeDeclare(QUERY_EXCHANGE, BuiltinExchangeType.FANOUT);
            String replyQueueName = channel.queueDeclare().getQueue();
            
            // Outer map key: original line text. Inner map key: frequency (not quite right)
            // Actually, the format is "ID Content". So we can use ID as key.
            // Map<String, Map<String, Integer>> votes = new HashMap<>(); 
            // key: line (e.g., "1 Texte 1"), value: count
            Map<String, Integer> lineCounts = new HashMap<>();
            Set<String> finishedReplicas = new HashSet<>();
            CountDownLatch latch = new CountDownLatch(TOTAL_REPLICAS);

            DeliverCallback deliverCallback = (consumerTag, delivery) -> {
                String message = new String(delivery.getBody(), "UTF-8");
                if (message.startsWith("EOF_REPLICA_")) {
                    String repId = message.substring("EOF_REPLICA_".length());
                    if (finishedReplicas.add(repId)) {
                        latch.countDown();
                    }
                } else if (!"EMPTY".equals(message)) {
                    lineCounts.put(message, lineCounts.getOrDefault(message, 0) + 1);
                }
            };

            channel.basicConsume(replyQueueName, true, deliverCallback, consumerTag -> {});

            String request = "Read All";
            AMQP.BasicProperties props = new AMQP.BasicProperties
                    .Builder()
                    .replyTo(replyQueueName)
                    .build();

            System.out.println(" [x] Sending request: 'Read All'");
            channel.basicPublish(QUERY_EXCHANGE, "", props, request.getBytes("UTF-8"));

            System.out.println(" [x] Waiting for all 3 replicas to respond...");
            if(!latch.await(5, TimeUnit.SECONDS)) {
                System.out.println(" [!] Timeout waiting for replicas. Proceeding with partial data.");
            }

            System.out.println("\n--- Final Consistent Display (Majority Voting) ---");
            // Sort lines content to display in order (optional but nice)
            List<String> sortedLines = new ArrayList<>(lineCounts.keySet());
            Collections.sort(sortedLines);

            for (String line : sortedLines) {
                int count = lineCounts.get(line);
                if (count >= 2) {
                    System.out.println(line + " (Votes: " + count + ")");
                } else {
                    System.out.println(line + " (Discarded - Votes: " + count + ")");
                }
            }
        }
    }
}
