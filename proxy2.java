import java.io.*;
import java.net.*;
import java.util.*;


public class proxy2 {
    private static final int DEFAULT_PORT = 8081;
    private static final Random RANDOM = new Random();

    private static final boolean SIMULATE_PACKET_LOSS = false;

    private final Map<String, CacheEntry> cache;
    private final int port;
    private final boolean simulatePacketLoss;
    private final Queue<String> cacheOrder; // tracks order


    public proxy2(int port, boolean simulatePacketLoss) {
        this.port = port;
        this.simulatePacketLoss = simulatePacketLoss;
        this.cache = new HashMap<>();


        this.cacheOrder = new LinkedList<>();

    }

    public void start() {
        try (ServerSocket serverSocket = new ServerSocket(port)) {
            System.out.println("Proxy server started on port " + port);

            Socket clientSocket = serverSocket.accept();
            System.out.println("New client connected: " + clientSocket.getInetAddress());

            handleClient(clientSocket);
        } catch (IOException e) {
            System.err.println("Server error: " + e.getMessage());
        }
    }

    public void accessCache(String url, byte[] data) {
        if (cache.containsKey(url)) {
            cacheOrder.remove(url);
            cacheOrder.add(url);
        } else {
            // add to cache and queue
            cache.put(url, new CacheEntry(url, data));
            cacheOrder.add(url);
        }

        // remove least recently used entry
        if (cache.size() > 10) {
            String evictUrl = cacheOrder.poll(); // remove from queue
            cache.remove(evictUrl); // remove from cache map
        }
    }
    private void handleClient(Socket clientSocket) {
        try (
                DataInputStream in = new DataInputStream(clientSocket.getInputStream());
                DataOutputStream out = new DataOutputStream(clientSocket.getOutputStream())
        ) {
            // generate encryption key
            int clientId = in.readInt();
            int serverId = RANDOM.nextInt();
            int randomNum = RANDOM.nextInt();

            out.writeInt(serverId);
            out.writeInt(randomNum);
            out.flush();

            int key = clientId ^ serverId ^ randomNum;
            System.out.println("Established session with key: " + key);

            // receive request
            String url = TFTPUtils.receiveMessage(in, key);
            System.out.println("Client requested URL: " + url);

            // cache or fetch image
            byte[] content;
            CacheEntry cachedContent = cache.get(url);


            boolean cacheHit = false;

            if (cachedContent != null) {
                System.out.println("Cache hit for URL: " + url);
                content = cachedContent.getData();
                cacheHit = true;
            } else {
                System.out.println("Cache miss, fetching URL: " + url);
                content = fetchContent(url);
                accessCache(url, content);
                // store in cache if successful
                if (content != null && content.length > 0) {
                    cache.put(url, new CacheEntry(url, content));
                }
            }


            // send with TFTP protocol
            if (content != null) {
                sendContent(content, in, out, key);

            } else {
                // error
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
        // sliding windows
        int windowSize = 8;
        int segmentSize = 512;
        int numSegments = (int) Math.ceil((double) content.length / segmentSize);
        int base = 0; //start of window
        int nextSeqNum = 0;
        boolean[] acked = new boolean[numSegments];

        // timers for retransmission
        long[] sentTime = new long[numSegments];
        double[] rto = new double[numSegments];
        for (int i = 0; i < numSegments; i++) {
            rto[i] = 1000; //  1 second
        }
        double alpha = 0.125;
        double beta = 0.25;
        double srtt = 0;
        double rttvar = 0;



        TFTPUtils.sendMessage("METADATA:" + content.length + ":" + segmentSize + ":" + numSegments, out, key);

        while (base < numSegments) {
            // Send packets within the window   base to numsegments
            while (nextSeqNum < base + windowSize && nextSeqNum < numSegments) {
                if (!acked[nextSeqNum]) {
                    int offset = nextSeqNum * segmentSize;
                    int length = Math.min(segmentSize, content.length - offset);
                    byte[] segment = new byte[length];
                    System.arraycopy(content, offset, segment, 0, length);

                    // packet loss if enabled
                    if (simulatePacketLoss && RANDOM.nextInt(100) < 1) {
                        System.out.println("Simulating packet loss for segment " + nextSeqNum);
                    } else {
                        // Create and send DATA packet with segment number
                        TFTPUtils.sendPacket(TFTPUtils.PacketType.DATA, nextSeqNum, segment, out, key);
                        sentTime[nextSeqNum] = System.currentTimeMillis();

                    }
                    nextSeqNum++;
                } else {
                    nextSeqNum++;
                }
            }

            // wait for ACKs or timeout
            try {
                out.flush();

                // check for retransmissions
                for (int i = base; i < nextSeqNum; i++) {
                    if (!acked[i] && System.currentTimeMillis() - sentTime[i] > rto[i]) {
                        System.out.println("Timeout for segment " + i + ", retransmitting");
                        int offset = i * segmentSize;
                        int length = Math.min(segmentSize, content.length - offset);
                        byte[] segment = new byte[length];
                        System.arraycopy(content, offset, segment, 0, length);

                        TFTPUtils.sendPacket(TFTPUtils.PacketType.DATA, i, segment, out, key);
                        sentTime[i] = System.currentTimeMillis();
                        rto[i] *= 2;

                    }
                }

                try {
                    // check for more data
                    if (in.available() > 0) {
                        TFTPUtils.Packet packet = TFTPUtils.receivePacket(in, key);
                        if (packet.getType() == TFTPUtils.PacketType.ACK) {
                            int ackNum = packet.getBlockNum();
                            if (ackNum >= base && ackNum < nextSeqNum) {
                                long rtt = System.currentTimeMillis() - sentTime[ackNum];

                                // update RTT estimates
                                if (srtt == 0) {
                                    srtt = rtt;
                                    rttvar = rtt / 2;
                                } else {
                                    rttvar = (1 - beta) * rttvar + beta * Math.abs(srtt - rtt);
                                    srtt = (1 - alpha) * srtt + alpha * rtt;
                                }

                                // calc new RTO
                                rto[ackNum] = srtt + 4 * rttvar;

                                System.out.println("Received ACK for segment " + ackNum + ", RTT: " + rtt + "ms, RTO: " + rto[ackNum] + "ms");
                                acked[ackNum] = true;

                                // advance window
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

                Thread.sleep(10);

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                System.err.println("Thread interrupted during transmission");
                break;
            }
        }

        // end packet at the end
        TFTPUtils.sendPacket(TFTPUtils.PacketType.END, 0, new byte[0], out, key);

    }

    private static class CacheEntry {
        private final String url;
        private final byte[] data;


        public CacheEntry(String url, byte[] data) {
            this.url = url;
            this.data = data;
        }

        public String getUrl() {
            return url;
        }

        public byte[] getData() {
            return data;
        }


    }

    public static void main(String[] args) {

        boolean simulatePacketLoss = SIMULATE_PACKET_LOSS;

        for (int i = 0; i < args.length; i++) {
           if (args[i].equals("-d")) {
                simulatePacketLoss = true;
            }
        }

        proxy2 server = new proxy2(DEFAULT_PORT, simulatePacketLoss);
        server.start();
    }
}