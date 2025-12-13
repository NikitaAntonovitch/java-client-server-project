import java.io.IOException;

public abstract class Connector {
    protected String host;
    protected int port;

    public Connector(String host, int port) {
        this.host = host;
        this.port = port;
    }

    // Sends a request and waits for a response (blocking)
    public abstract String sendRequest(String request) throws IOException;

    public abstract void close() throws IOException;
    
    public abstract boolean isConnected();

    public String getAddress() {
        return host + ":" + port;
    }
}
