import java.io.*;
import java.net.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

public class Proxy {
    private int port;
    private List<InetSocketAddress> targetNodes = new ArrayList<>();

    // Map of Key -> Connector (The node that holds the key)
    private Map<String, Connector> keyRoutingTable = new ConcurrentHashMap<>();

    // List of all active connectors to targets
    private List<Connector> connectors = new CopyOnWriteArrayList<>();

    private AtomicBoolean isRunning = new AtomicBoolean(true);
    private ExecutorService executor = Executors.newCachedThreadPool();

    public static void main(String[] args) {
        Proxy proxy = new Proxy();
        if (!proxy.parseArgs(args)) {
            System.err.println("Usage: java Proxy -port <port> -server <address> <port> ...");
            System.exit(1);
        }
        proxy.start();
    }

    private boolean parseArgs(String[] args) {
        try {
            for (int i = 0; i < args.length;) {
                if (args[i].equals("-port")) {
                    port = Integer.parseInt(args[i + 1]);
                    i += 2;
                } else if (args[i].equals("-server")) {
                    String host = args[i + 1];
                    int p = Integer.parseInt(args[i + 2]);
                    targetNodes.add(new InetSocketAddress(host, p));
                    i += 3;
                } else {
                    System.err.println("Unknown argument: " + args[i]);
                    return false;
                }
            }
            return port > 0 && !targetNodes.isEmpty();
        } catch (Exception e) {
            return false;
        }
    }

    public void start() {
        System.out.println("Proxy starting on port " + port);

        // 1. Discovery Phase
        discoverNodes();

        // 2. Start Listeners
        executor.submit(this::startTCPListener);
        executor.submit(this::startUDPListener);
        System.out.println("Proxy ready and listening.");
    }

    private void discoverNodes() {
        for (InetSocketAddress addr : targetNodes) {
            Connector connector = probeNode(addr.getHostString(), addr.getPort());
            if (connector != null) {
                connectors.add(connector);
                System.out.println("Connected to " + connector.getClass().getSimpleName() + " at " + addr);
            } else {
                System.err.println("Failed to connect to node at " + addr);
            }
        }
        updateRoutingTable();
    }

    private Connector probeNode(String host, int port) { // probe Node
        // Try TCP first
        try {
            TCPConnector tcp = new TCPConnector(host, port);
            tcp.sendRequest("GET NAMES"); // Just to check if alive
            return tcp;
        } catch (IOException e) {
            e.printStackTrace();
            // TCP failed, try UDP
        }

        try {
            UDPConnector udp = new UDPConnector(host, port);
            udp.sendRequest("GET NAMES");
            return udp;
        } catch (IOException e) {
            // UDP failed
        }
        return null;
    }

    private synchronized void updateRoutingTable() {
        String uuid = UUID.randomUUID().toString();

        for (Connector c : connectors) {
            try {
                String response = c.sendRequest("PNAMES " + uuid);
                if (response.startsWith("NA")) {
                    // Likely a standard server, try standard GET NAMES
                    response = c.sendRequest("GET NAMES");
                }

                parseNamesResponse(c, response);

            } catch (IOException e) {
                System.err.println("Error updating routes from " + c.getAddress() + ": " + e.getMessage());
            }
        }

        // Print Routing Table
        System.out.println("Routing Table Updated:");
        for (String key : keyRoutingTable.keySet()) {
            System.out.println("Key: " + key + " -> " + keyRoutingTable.get(key).getAddress());
        }
    }

    private void parseNamesResponse(Connector c, String response) {
        // Expected: OK <number> [name1] [name2] ...
        if (response != null && response.startsWith("OK")) {
            try (Scanner sc = new Scanner(response)) {
                sc.next(); // OK
                if (sc.hasNextInt()) {
                    int count = sc.nextInt();
                    for (int i = 0; i < count; i++) {
                        if (sc.hasNext()) {
                            String key = sc.next();
                            keyRoutingTable.put(key, c);
                        }
                    }
                }
            }
        }
    }

    //  Request Handling

    private String handleRequest(String request, String sourceInfo) {
        // Basic parsing
        try (Scanner sc = new Scanner(request)) {
            if (!sc.hasNext())
                return "NA";
            String cmd = sc.next();

            String response = "NA";

            try {
                switch (cmd) {
                    case "GET":
                        if (!sc.hasNext())
                            return "NA";
                        String sub = sc.next();
                        if (sub.equals("NAMES")) {
                            response = handleGetNames();
                        } else if (sub.equals("VALUE")) {
                            if (sc.hasNext()) {
                                String key = sc.next();
                                response = handleGetValue(key);
                            }
                        }
                        break;
                    case "SET":
                        if (sc.hasNext()) {
                            String key = sc.next();
                            if (sc.hasNextInt()) {
                                int val = sc.nextInt();
                                response = handleSet(key, val);
                            }
                        }
                        break;
                    case "PNAMES":
                        if (sc.hasNext()) {
                            String uuid = sc.next();
                            response = handlePNames(uuid);
                        }
                        break;
                    case "QUIT":
                        shutdown();
                        return null; // Signals to close connection without response
                    default:
                        return "NA";
                }
            } catch (Exception e) {
                System.err.println("Error processing request: " + request);
                return "NA";
            }
            return response;
        }
    }

    // Cache for processed PNAMES UUIDs to detect cycles
    private Set<String> processedUuids = Collections.newSetFromMap(new ConcurrentHashMap<String, Boolean>());  // Cycle Detection

    private String handlePNames(String uuid) { // Arbitrary graph (cycles), both protocols, with proxies
        if (processedUuids.contains(uuid)) {
            // Cycle detected or already processed
            return "OK 0";
        }
        processedUuids.add(uuid);

        // Aggregation logic similar to updateRoutingTable but returns list
        StringBuilder sb = new StringBuilder();
        Set<String> keys = new HashSet<>();

        // Query all downstream
        for (Connector c : connectors) {
            try {
                String resp = c.sendRequest("PNAMES " + uuid);
                if (resp.startsWith("NA")) {
                    resp = c.sendRequest("GET NAMES");
                }

                if (resp.startsWith("OK")) {
                    try (Scanner sc = new Scanner(resp)) {
                        sc.next(); // OK
                        if (sc.hasNextInt()) {
                            int count = sc.nextInt();
                            for (int i = 0; i < count; i++) {
                                if (sc.hasNext()) {
                                    String k = sc.next();
                                    keys.add(k);
                                    keyRoutingTable.put(k, c); // Update routing while we are at it
                                }
                            }
                        }
                    }
                }
            } catch (IOException e) {
                // Ignore failed nodes
            }
        }

        sb.append("OK ").append(keys.size());
        for (String k : keys) {
            sb.append(" ").append(k);
        }
        return sb.toString();
    }

    private String handleGetNames() {
        // Start a new aggregation with a fresh UUID
        String uuid = UUID.randomUUID().toString();
        // Clear old cache eventually? For now, we just generate new UUID.

        // This acts exactly like handlePNames but we generate the UUID
        return handlePNames(uuid);
    }

    private String handleGetValue(String key) {
        Connector c = keyRoutingTable.get(key);
        if (c == null) {
            updateRoutingTable();
            c = keyRoutingTable.get(key);
        }

        if (c != null) {
            try {
                return c.sendRequest("GET VALUE " + key);
            } catch (IOException e) {
                return "NA";
            }
        }
        return "NA";
    }

    private String handleSet(String key, int value) {
        Connector c = keyRoutingTable.get(key);
        if (c == null) {
            updateRoutingTable();
            c = keyRoutingTable.get(key);
        }

        if (c != null) {
            try {
                return c.sendRequest("SET " + key + " " + value);
            } catch (IOException e) {
                return "NA";
            }
        }
        return "NA";
    }

    private void shutdown() {
        if (isRunning.compareAndSet(true, false)) {
            System.out.println("Shutting down...");
            // Propagate QUIT
            for (Connector c : connectors) {
                try {
                    c.sendRequest("QUIT");
                    c.close();
                } catch (Exception e) {
                }
            }
            executor.shutdownNow();
            System.exit(0);
        }
    }

    // Listeners

    private void startTCPListener() { // TCP listener
        try (ServerSocket serverSocket = new ServerSocket(port)) {
            while (isRunning.get()) {
                Socket client = serverSocket.accept();
                executor.submit(() -> handleTCPClient(client));
            }
        } catch (IOException e) {
            if (isRunning.get())
                e.printStackTrace();
        }
    }

    private void handleTCPClient(Socket client) {
        try (
                Socket c = client;
                PrintWriter out = new PrintWriter(c.getOutputStream(), true);
                Scanner in = new Scanner(c.getInputStream())) {
            if (in.hasNextLine()) {
                String req = in.nextLine();
                System.out.println("TCP REQ: " + req);
                String resp = handleRequest(req, "TCP:" + c.getRemoteSocketAddress());
                if (resp != null) { // Null means QUIT was processed
                    out.println(resp);
                    System.out.println("TCP RESP: " + resp);
                }
            }
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    private void startUDPListener() { // UDP listener
        byte[] buf = new byte[4096];
        try (DatagramSocket socket = new DatagramSocket(port)) {
            while (isRunning.get()) {
                DatagramPacket packet = new DatagramPacket(buf, buf.length);
                socket.receive(packet);
                executor.submit(
                        () -> handleUDPClient(socket, packet, Arrays.copyOf(packet.getData(), packet.getLength())));
            }
        } catch (IOException e) {
            if (isRunning.get())
                e.printStackTrace();
        }
    }

    private void handleUDPClient(DatagramSocket socket, DatagramPacket origin, byte[] data) {
        try {
            String req = new String(data).trim();
            System.out.println("UDP REQ: " + req + " from " + origin.getSocketAddress());
            String resp = handleRequest(req, "UDP:" + origin.getSocketAddress());

            if (resp != null) {
                byte[] respData = resp.getBytes();
                DatagramPacket respPacket = new DatagramPacket(respData, respData.length, origin.getAddress(),
                        origin.getPort());
                socket.send(respPacket);
                System.out.println("UDP RESP: " + resp);
            }
        } catch (IOException e) {
            e.printStackTrace();
        }
    }
}
