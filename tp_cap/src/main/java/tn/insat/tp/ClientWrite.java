package tn.insat.tp;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.BuiltinExchangeType;

import java.util.Scanner;

public class ClientWrite {
    private final static String EXCHANGE_NAME = "replication_exchange";

    public static void main(String[] argv) throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");
        try (Connection connection = factory.newConnection();
             Channel channel = connection.createChannel()) {

            // Declare a fanout exchange for replication
            channel.exchangeDeclare(EXCHANGE_NAME, BuiltinExchangeType.FANOUT);

            Scanner scanner = new Scanner(System.in);
            System.out.println("--- ClientWrite ---");
            System.out.println("Enter text to replicate (or 'exit' to quit):");

            while (true) {
                System.out.print("> ");
                String message = scanner.nextLine();
                if ("exit".equalsIgnoreCase(message)) break;

                channel.basicPublish(EXCHANGE_NAME, "", null, message.getBytes("UTF-8"));
                System.out.println(" [x] Sent '" + message + "'");
            }
        }
    }
}
