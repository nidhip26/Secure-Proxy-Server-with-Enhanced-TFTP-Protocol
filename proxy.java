import java.io.*;
import java.net.*;
import java.security.*;
import java.util.*;


public class proxy {
    private static final int DEFAULT_PORT = 8081;
    private static final int CACHE_SIZE = 10; // Cache size in number of entries
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final boolean SIMULATE_PACKET_LOSS = false; // Default value, can be overridden by command line

    // Simple LRU cache implementation
    private final Map<String, CacheEntry> cacheMap;
    private final LinkedList<String> cacheOrder;
    private final int port;
    private final boolean simulatePacketLoss;

    public proxy(int port, boolean simulatePacketLoss) {
        this.port = port;
        this.simulatePacketLoss = simulatePacketLoss;
        this.cacheMap = Collections.synchronizedMap(new HashMap<>());
        this.cacheOrder = new LinkedList<>(); // Will track access order
    }

    // Add to cache with LRU eviction policy
    private synchronized void addToCache(String url, byte[] data) {
        // If URL is already in cache, remove it from the order list
        if (cacheMap.containsKey(url)) {
            cacheOrder.remove(url);
        }
        // If cache is full, remove least recently used item
        else if (cacheMap.size() >= CACHE_SIZE) {
            String lruUrl = cacheOrder.removeLast();
            cacheMap.remove(lruUrl);
            System.out.println("Cache full, evicting: " + lruUrl);
        }

        // Add new entry to cache and put it at the front of the order list
        cacheMap.put(url, new CacheEntry(url, data));
        cacheOrder.addFirst(url);
        System.out.println("Added to cache: " + url);
    }

    public void start() {
        try (ServerSocket serverSocket = new ServerSocket(port)) {
            System.out.println("Proxy server started on port " + port);

            while (true) {
                Socket clientSocket = serverSocket.accept();
                System.out.println("New client connected: " + clientSocket.getInetAddress());

//                // Handle each client in a separate thread
//                new Thread(() -> handleClient(clientSocket)).start();
            }
        } catch (IOException e) {
            System.err.println("Server error: " + e.getMessage());
        }
    }
    // Get from cache - updates access order
    private synchronized byte[] getFromCache(String url) {
        CacheEntry entry = cacheMap.get(url);
        if (entry != null) {
            // Update access order by moving to front
            cacheOrder.remove(url);
            cacheOrder.addFirst(url);
            return entry.getData();
        }
        return null;
    }


    private void handleClient(Socket clientSocket) {
        try (
                DataInputStream in = new DataInputStream(clientSocket.getInputStream());
                DataOutputStream out = new DataOutputStream(clientSocket.getOutputStream())
        ) {
            // Step 1: Exchange IDs and generate encryption key
            int clientId = in.readInt();
            int serverId = RANDOM.nextInt();
            int randomNum = RANDOM.nextInt();

            out.writeInt(serverId);
            out.writeInt(randomNum);
            out.flush();

            int key = clientId ^ serverId ^ randomNum;
            System.out.println("Established session with key: " + key);

            // Step 2: Receive URL request
            String url = TFTPUtils.receiveMessage(in, key);
            System.out.println("Client requested URL: " + url);

            // Step 3: Check cache or fetch content
            byte[] content;
            long fetchStartTime = System.currentTimeMillis();
            boolean cacheHit = false;

            // Check cache first
            content = getFromCache(url);

            if (content != null) {
                System.out.println("Cache hit for URL: " + url);
                cacheHit = true;
            } else {
                System.out.println("Cache miss, fetching URL: " + url);
                content = fetchContent(url);

                // Store in cache if successful
                if (content != null && content.length > 0) {
                    addToCache(url, content);
                }
            }


            // Step 4: Send content to client using modified TFTP protocol
            if (content == null) {
                TFTPUtils.sendMessage("ERROR: Content not available", out, key);


            }

        } catch (IOException e) {
            System.err.println("Error handling client: " + e.getMessage());
        } finally {
            try {
                clientSocket.close();
            } catch (IOException e) {
                System.err.println("Error closing client socket: " + e.getMessage());
            }
        }
    }

    private byte[] fetchContent(String urlString) {
        try {
            URL url = new URL(urlString);
            HttpURLConnection connection = (HttpURLConnection) url.openConnection();
            connection.setRequestMethod("GET");

            int responseCode = connection.getResponseCode();
            if (responseCode == HttpURLConnection.HTTP_OK) {
                ByteArrayOutputStream output = new ByteArrayOutputStream();
                try (InputStream inputStream = connection.getInputStream()) {
                    byte[] buffer = new byte[4096];
                    int bytesRead;
                    while ((bytesRead = inputStream.read(buffer)) != -1) {
                        output.write(buffer, 0, bytesRead);
                    }
                }
                return output.toByteArray();
            } else {
                System.err.println("HTTP request failed with response code: " + responseCode);
                return null;
            }
        } catch (IOException e) {
            System.err.println("Error fetching content: " + e.getMessage());
            return null;
        }
    }

    private void sendContent(byte[] content, DataInputStream in, DataOutputStream out, int key) throws IOException {


        // Implement TCP-style sliding window protocol
        int windowSize = 5;
        int segmentSize = 512; // Standard TFTP block size
        int numSegments = (int) Math.ceil((double) content.length / segmentSize);
        int base = 0; // Base of the window
        int nextSeqNum = 0; // Next sequence number to send
        boolean[] acked = new boolean[numSegments];

        // Set up timers for retransmission
        long[] sentTime = new long[numSegments];
        double[] rto = new double[numSegments]; // RTO in milliseconds
        for (int i = 0; i < numSegments; i++) {
            rto[i] = 1000; // Initial RTO of 1 second
        }
        double alpha = 0.125;
        double beta = 0.25;
        double srtt = 0;
        double rttvar = 0;

        // For throughput calculations
        int totalBytesSent = 0;
        int retransmissions = 0;
        long startTime = System.currentTimeMillis();

        // Send initial metadata (total size, segments, etc.)
        TFTPUtils.sendMessage("METADATA:" + content.length + ":" + segmentSize + ":" + numSegments, out, key);

        while (base < numSegments) {
            // Send packets within the window
            while (nextSeqNum < base + windowSize && nextSeqNum < numSegments) {
                if (!acked[nextSeqNum]) {
                    int offset = nextSeqNum * segmentSize;
                    int length = Math.min(segmentSize, content.length - offset);
                    byte[] segment = new byte[length];
                    System.arraycopy(content, offset, segment, 0, length);

                    // Simulate packet loss if enabled
                    if (simulatePacketLoss && RANDOM.nextInt(100) < 1) {
                        System.out.println("Simulating packet loss for segment " + nextSeqNum);
                    } else {
                        // Create and send DATA packet with segment number
                        TFTPUtils.sendPacket(TFTPUtils.PacketType.DATA, nextSeqNum, segment, out, key);
                        sentTime[nextSeqNum] = System.currentTimeMillis();
                        totalBytesSent += length;
                    }
                    nextSeqNum++;
                } else {
                    nextSeqNum++;
                }
            }

            // Wait for ACKs or timeout
            try {
                // Set a timeout to handle potential packet loss
                out.flush();

                // Check for retransmissions
                for (int i = base; i < nextSeqNum; i++) {
                    if (!acked[i] && System.currentTimeMillis() - sentTime[i] > rto[i]) {
                        System.out.println("Timeout for segment " + i + ", retransmitting");
                        int offset = i * segmentSize;
                        int length = Math.min(segmentSize, content.length - offset);
                        byte[] segment = new byte[length];
                        System.arraycopy(content, offset, segment, 0, length);

                        TFTPUtils.sendPacket(TFTPUtils.PacketType.DATA, i, segment, out, key);
                        sentTime[i] = System.currentTimeMillis();
                        // Exponential backoff for RTO
                        rto[i] *= 2;

                        retransmissions++;
                        totalBytesSent += length;
                    }
                }

                // Non-blocking check for ACKs
                try {
                    // Check if there's data available to read
                    if (in.available() > 0) {
                        TFTPUtils.Packet packet = TFTPUtils.receivePacket(in, key);
                        if (packet.getType() == TFTPUtils.PacketType.ACK) {
                            int ackNum = packet.getBlockNum();
                            if (ackNum >= base && ackNum < nextSeqNum) {
                                long rtt = System.currentTimeMillis() - sentTime[ackNum];

                                // Update RTT estimates using TCP algorithm
                                if (srtt == 0) {
                                    srtt = rtt;
                                    rttvar = rtt / 2;
                                } else {
                                    rttvar = (1 - beta) * rttvar + beta * Math.abs(srtt - rtt);
                                    srtt = (1 - alpha) * srtt + alpha * rtt;
                                }

                                // Calculate new RTO
                                rto[ackNum] = srtt + 4 * rttvar;

                                System.out.println("Received ACK for segment " + ackNum + ", RTT: " + rtt + "ms, RTO: " + rto[ackNum] + "ms");
                                acked[ackNum] = true;

                                // Advance the window if base is acknowledged
                                if (ackNum == base) {
                                    while (base < numSegments && acked[base]) {
                                        base++;
                                    }
                                }
                            }
                        }
                    }
                } catch (IOException e) {
                    System.err.println("Error checking for ACKs: " + e.getMessage());
                }

                Thread.sleep(10); // Small pause to avoid CPU spinning

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                System.err.println("Thread interrupted during transmission");
                break;
            }
        }

        // Send END packet to indicate completion
        TFTPUtils.sendPacket(TFTPUtils.PacketType.END, 0, new byte[0], out, key);

        // Calculate and print throughput statistics
        long endTime = System.currentTimeMillis();
        double duration = (endTime - startTime) / 1000.0; // seconds


        System.out.println("\n===== Transmission Statistics =====");
        System.out.printf("Content size: %.2f KB\n", content.length / 1024.0);
        System.out.printf("Total bytes sent (including retransmissions): %.2f KB\n", totalBytesSent / 1024.0);

        System.out.printf("Retransmissions: %d\n", retransmissions);
        System.out.printf("Average RTT: %.2f ms\n", srtt);
        System.out.println("==================================");
    }

    private static class CacheEntry {
        private final String url;
        private final byte[] data;
        private final long timestamp;

        public CacheEntry(String url, byte[] data) {
            this.url = url;
            this.data = data;
            this.timestamp = System.currentTimeMillis();
        }

        public String getUrl() {
            return url;
        }

        public byte[] getData() {
            return data;
        }

        public long getTimestamp() {
            return timestamp;
        }
    }

    public static void main(String[] args) {
        boolean simulatePacketLoss = SIMULATE_PACKET_LOSS;


        for (int i = 0; i < args.length; i++) {
            if (args[i].equals("-d")) {
                simulatePacketLoss = true;
            }
        }

        proxy server = new proxy(DEFAULT_PORT, simulatePacketLoss);
        server.start();
    }
}