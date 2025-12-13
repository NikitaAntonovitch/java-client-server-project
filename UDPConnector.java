import java.io.*;
import java.net.*;

public class UDPConnector extends Connector {
    private static final int BUFFER_SIZE = 4100; // Should be enough for our text protocol

    public UDPConnector(String host, int port) {
        super(host, port);
    }

    @Override
    public String sendRequest(String request) throws IOException {
        DatagramSocket socket = null;
        try {
            socket = new DatagramSocket();
            socket.setSoTimeout(5000); // 5 second timeout

            InetAddress address = InetAddress.getByName(host);
            byte[] buf = (request + "\n").getBytes();
            DatagramPacket packet = new DatagramPacket(buf, buf.length, address, port);

            socket.send(packet);

            byte[] receiveBuf = new byte[BUFFER_SIZE];
            DatagramPacket receivePacket = new DatagramPacket(receiveBuf, receiveBuf.length);

            socket.receive(receivePacket);

            // Trim to actual data length
            String response = new String(receivePacket.getData(), 0, receivePacket.getLength());

            // The protocol says response is one line, possibly terminated with newline.
            // We should trim any trailing whitespace/newlines for consistency.
            return response.trim();

        } catch (SocketTimeoutException e) {
            throw new IOException("UDP Request timed out to " + host + ":" + port);
        } finally {
            if (socket != null && !socket.isClosed()) {
                socket.close();
            }
        }
    }

    @Override
    public void close() throws IOException {
        // UDP is connectionless, nothing permanent to close
    }

    @Override
    public boolean isConnected() {
        return true; // Virtual connection
    }
}
