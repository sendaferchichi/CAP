package tn.insat.tp;

import com.rabbitmq.client.*;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.ArrayList;
import java.util.List;

public class Replica {
    private final static String REPLICATION_EXCHANGE = "replication_exchange";
    private final static String QUERY_EXCHANGE = "query_exchange";
    private String replicaId;
    private String dataFilePath;

    public Replica(String id) {
        this.replicaId = id;
        this.dataFilePath = "replica_" + id + "/data.txt";
        try {
            Files.createDirectories(Paths.get("replica_" + id));
            File file = new File(dataFilePath);
            if (!file.exists()) {
                file.createNewFile();
            }
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    public void start() throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");
        Connection connection = factory.newConnection();
        Channel channel = connection.createChannel();

        // 1. Setup Replication Consumer
        channel.exchangeDeclare(REPLICATION_EXCHANGE, BuiltinExchangeType.FANOUT);
        String replicationQueueName = channel.queueDeclare("replica_Q_" + replicaId, false, false, false, null).getQueue();
        channel.queueBind(replicationQueueName, REPLICATION_EXCHANGE, "");

        DeliverCallback writeCallback = (consumerTag, delivery) -> {
            String message = new String(delivery.getBody(), StandardCharsets.UTF_8);
            System.out.println(" [Replica " + replicaId + "] Received for writing: '" + message + "'");
            writeToFile(message);
        };
        channel.basicConsume(replicationQueueName, true, writeCallback, consumerTag -> {});

        // 2. Setup Query Consumer
        channel.exchangeDeclare(QUERY_EXCHANGE, BuiltinExchangeType.FANOUT);
        String queryQueueName = channel.queueDeclare("replica_query_Q_" + replicaId, false, false, false, null).getQueue();
        channel.queueBind(queryQueueName, QUERY_EXCHANGE, "");

        DeliverCallback queryCallback = (consumerTag, delivery) -> {
            String request = new String(delivery.getBody(), StandardCharsets.UTF_8);
            AMQP.BasicProperties props = delivery.getProperties();
            String replyTo = props.getReplyTo();
            
            if (replyTo == null) return;

            System.out.println(" [Replica " + replicaId + "] Received query: '" + request + "'");

            if ("Read Last".equalsIgnoreCase(request)) {
                String lastLine = readLastLine();
                channel.basicPublish("", replyTo, null, (lastLine == null ? "EMPTY" : lastLine).getBytes(StandardCharsets.UTF_8));
            } else if ("Read All".equalsIgnoreCase(request)) {
                List<String> allLines = readAllLines();
                for (String line : allLines) {
                    channel.basicPublish("", replyTo, null, line.getBytes(StandardCharsets.UTF_8));
                }
                // Send an END signal or just finish. 
                // Given the instructions, we send line by line.
                channel.basicPublish("", replyTo, null, ("EOF_REPLICA_" + replicaId).getBytes(StandardCharsets.UTF_8));
            }
        };
        channel.basicConsume(queryQueueName, true, queryCallback, consumerTag -> {});

        System.out.println(" [*] Replica " + replicaId + " started. Waiting for messages...");
    }

    private synchronized void writeToFile(String line) {
        try (PrintWriter out = new PrintWriter(new BufferedWriter(new FileWriter(dataFilePath, true)))) {
            out.println(line);
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    private String readLastLine() {
        String lastLine = null;
        try (BufferedReader br = new BufferedReader(new FileReader(dataFilePath))) {
            String line;
            while ((line = br.readLine()) != null) {
                lastLine = line;
            }
        } catch (IOException e) {
            e.printStackTrace();
        }
        return lastLine;
    }

    private List<String> readAllLines() {
        List<String> lines = new ArrayList<>();
        try (BufferedReader br = new BufferedReader(new FileReader(dataFilePath))) {
            String line;
            while ((line = br.readLine()) != null) {
                lines.add(line);
            }
        } catch (IOException e) {
            e.printStackTrace();
        }
        return lines;
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            System.out.println("Usage: Java Replica <id>");
            return;
        }
        new Replica(args[0]).start();
    }
}
