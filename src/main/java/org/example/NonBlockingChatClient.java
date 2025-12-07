package org.example;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.SocketChannel;
import java.util.Iterator;
import java.util.Set;
import java.util.logging.Level;
import java.util.logging.Logger;

public class NonBlockingChatClient {

    private static final Logger LOGGER = Logger.getLogger(NonBlockingChatClient.class.getName());
    private static final String HOST = "localhost";
    private static final int PORT = 8080;

    private final ByteBuffer readBuffer = ByteBuffer.allocate(256);
    private Selector selector;
    private SocketChannel clientChannel;

    public static void main(String[] args) {
        try {
            new NonBlockingChatClient().startClient();
        } catch (IOException e) {
            LOGGER.log(Level.SEVERE, "Client failed with an error", e);
        }
    }

    public void startClient() throws IOException {
        selector = Selector.open();
        clientChannel = SocketChannel.open();
        clientChannel.configureBlocking(false);

        clientChannel.connect(new InetSocketAddress(HOST, PORT));

        clientChannel.register(selector, SelectionKey.OP_CONNECT);

        new Thread(this::readInputAndSend).start();

        while (!Thread.currentThread().isInterrupted()) {
            selector.select();

            Set<SelectionKey> selectedKeys = selector.selectedKeys();
            Iterator<SelectionKey> keyIterator = selectedKeys.iterator();

            while (keyIterator.hasNext()) {
                SelectionKey key = keyIterator.next();
                keyIterator.remove();

                try {
                    if (key.isConnectable()) {
                        handleConnect(key);
                    } else if (key.isReadable()) {
                        handleRead(key);
                    }
                } catch (IOException e) {
                    LOGGER.log(Level.WARNING, "Connection error: " + e.getMessage());
                    key.cancel();
                    key.channel().close();
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }


    private void handleConnect(SelectionKey key) throws IOException {
        SocketChannel channel = (SocketChannel) key.channel();
        if (channel.isConnectionPending()) {
            channel.finishConnect();
        }

        LOGGER.info("Successfully connected to the chat server.");


        key.interestOps(SelectionKey.OP_READ);
    }


    private void handleRead(SelectionKey key) throws IOException {
        SocketChannel channel = (SocketChannel) key.channel();
        readBuffer.clear();

        int bytesRead = channel.read(readBuffer);

        if (bytesRead == -1) {

            LOGGER.info("Server closed the connection.");
            channel.close();
            key.cancel();
            Thread.currentThread().interrupt();
        } else if (bytesRead > 0) {
            readBuffer.flip();
            String response = new String(readBuffer.array(), 0, readBuffer.limit()).trim();
            System.out.println("\n[Server] " + response);

            System.out.print("> ");
        }
    }


    private void readInputAndSend() {
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(System.in))) {
            while (!Thread.currentThread().isInterrupted()) {
                System.out.print("> ");
                String message = reader.readLine();
                if (message == null || message.equalsIgnoreCase("/quit")) {
                    clientChannel.close();
                    break;
                }
                sendMessage(message);
            }
        } catch (IOException e) {
            LOGGER.log(Level.WARNING, "Error in input stream or client channel", e);
        } finally {
            try {
                if (clientChannel.isOpen()) clientChannel.close();
            } catch (IOException e) {
                LOGGER.log(Level.SEVERE, "Error closing client channel", e);
            }
            selector.wakeup();
        }
    }


    private void sendMessage(String message) throws IOException {
        ByteBuffer writeBuffer = ByteBuffer.wrap(message.getBytes());
        while (writeBuffer.hasRemaining()) {
            clientChannel.write(writeBuffer);
        }
    }
}