import java.io.*;
import java.net.*;

public class TCPConnector extends Connector {
    private Socket socket;
    private PrintWriter out;
    private BufferedReader in;

    public TCPConnector(String host, int port) throws IOException {
        super(host, port);
        connect();
    }

    private void connect() throws IOException {
        socket = new Socket(host, port);
        // Disable Nagle's algorithm for lower latency on small packets
        socket.setTcpNoDelay(true);
        // Set a timeout to avoid hanging indefinitely
        socket.setSoTimeout(5000);
        out = new PrintWriter(socket.getOutputStream(), true);
        in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
    }

    @Override
    public String sendRequest(String request) throws IOException {
        int retries = 0;
        while (retries < 2) {
            try {
                if (socket == null || socket.isClosed()) {
                    connect();
                }
                out.println(request);
                if (out.checkError()) { // Check for print stream errors
                    throw new IOException("Write failed");
                }
                String response = in.readLine();
                if (response == null) {
                    close(); // Remote closed
                    if (retries == 0) {
                        retries++;
                        continue; // Retry connection
                    }
                    throw new IOException("Connection closed by remote host");
                }
                return response;
            } catch (IOException e) {
                close();
                if (retries == 0) {
                    retries++;
                } else {
                    throw e;
                }
            }
        }
        throw new IOException("Failed to send request after retries");
    }

    @Override
    public void close() throws IOException {
        if (socket != null && !socket.isClosed()) {
            socket.close();
        }
        socket = null;
    }

    @Override
    public boolean isConnected() {
        return socket != null && !socket.isClosed() && socket.isConnected();
    }
}
