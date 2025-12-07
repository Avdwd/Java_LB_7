package org.example;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.Iterator;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Level;
import java.util.logging.Logger;

public class NonBlockingChatServer {

    private static final Logger LOGGER = Logger.getLogger(NonBlockingChatServer.class.getName());
    private static final int PORT = 8080;

    private static final Set<SocketChannel> activeClients = ConcurrentHashMap.newKeySet();

    private final ByteBuffer buffer = ByteBuffer.allocate(256);

    public static void main(String[] args) {
        try {
            new NonBlockingChatServer().startServer();
        } catch (IOException e) {
            LOGGER.log(Level.SEVERE, "Server failed to start or encountered a critical error", e);
        }
    }

    public void startServer() throws IOException {
        Selector selector = Selector.open();

        ServerSocketChannel serverChannel = ServerSocketChannel.open();
        serverChannel.socket().bind(new InetSocketAddress(PORT));
        serverChannel.configureBlocking(false);

        serverChannel.register(selector, SelectionKey.OP_ACCEPT);

        LOGGER.info("Server started on port " + PORT);


        while (true) {
            selector.select();
            Set<SelectionKey> selectedKeys = selector.selectedKeys();
            Iterator<SelectionKey> keyIterator = selectedKeys.iterator();

            while (keyIterator.hasNext()) {
                SelectionKey key = keyIterator.next();
                keyIterator.remove();

                try {
                    if (key.isAcceptable()) {
                        handleAccept(selector, key);
                    } else if (key.isReadable()) {
                        handleRead(key);
                    }
                } catch (IOException e) {
                    handleClientDisconnect(key, e);
                }
            }
        }
    }

    private void handleAccept(Selector selector, SelectionKey key) throws IOException {
        ServerSocketChannel serverChannel = (ServerSocketChannel) key.channel();
        SocketChannel clientChannel = serverChannel.accept();
        clientChannel.configureBlocking(false);
        clientChannel.register(selector, SelectionKey.OP_READ);

        activeClients.add(clientChannel);

        LOGGER.info("Accepted connection from: " + clientChannel.getRemoteAddress());
    }


    private void handleRead(SelectionKey key) throws IOException {
        SocketChannel clientChannel = (SocketChannel) key.channel();
        buffer.clear();

        int bytesRead = clientChannel.read(buffer);
        if (bytesRead == -1) {
            throw new IOException("Client closed connection.");
        } else if (bytesRead > 0) {
            buffer.flip();
            String message = new String(buffer.array(), 0, buffer.limit()).trim();
            if (message.isEmpty()) return;

            LOGGER.info("Received from " + clientChannel.getRemoteAddress() + ": " + message);
            String broadcastMessage = "Client " + clientChannel.getRemoteAddress() + ": " + message;
            broadcastMessage(broadcastMessage, clientChannel);
        }
    }

    private void broadcastMessage(String message, SocketChannel sender) {
        ByteBuffer writeBuffer = ByteBuffer.wrap(message.getBytes());
        for (SocketChannel client : activeClients) {
            if (client.equals(sender)) {
                continue;
            }
            try {
                writeBuffer.rewind();
                client.write(writeBuffer);
            } catch (IOException e) {
                LOGGER.warning("Could not send message to " + client + ". Disconnecting.");
                try {
                    client.close();
                    activeClients.remove(client);
                } catch (IOException closeException) {
                    LOGGER.log(Level.WARNING, "Error closing disconnected client channel", closeException);
                }
            }
        }
    }

    private void handleClientDisconnect(SelectionKey key, IOException e) {
        SocketChannel clientChannel = (SocketChannel) key.channel();
        try {
            clientChannel.close();
            activeClients.remove(clientChannel);
            key.cancel();
            LOGGER.info("Client disconnected: " + clientChannel.getRemoteAddress() + ". Reason: " + e.getMessage());
        } catch (IOException closeException) {
            LOGGER.log(Level.SEVERE, "Error closing client channel", closeException);
        }
    }
}