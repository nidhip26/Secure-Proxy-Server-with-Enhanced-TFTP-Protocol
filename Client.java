import java.io.*;
import java.net.*;
import java.util.Random;


public class Client {
    private static final Random RANDOM = new Random();

    private static final String DEFAULT_HOST = "129.3.20.26";
    private static final int DEFAULT_PORT = 8081;
    private static final String DEFAULT_TEMP_DIR = "/tmp";

    private final String host;
    private final int port;
    private final String tempDir;

    private static final boolean SIMULATE_PACKET_LOSS = false;
    private final boolean simulatePacketLoss;
    public Client(String host, int port, String tempDir, boolean simulatePacketLoss) {
        this.host = host;
        this.port = port;
        this.tempDir = tempDir;
        this.simulatePacketLoss = simulatePacketLoss;
    }

    public void fetchUrl(String url) {
        try {
            System.out.println("Connecting to  " + host + ":" + port);
            Socket socket = new Socket(host, port);
            System.out.println("Connected to server");

            DataInputStream in = new DataInputStream(socket.getInputStream());
            DataOutputStream out = new DataOutputStream(socket.getOutputStream());

            long startTime = System.currentTimeMillis();

            // send client ID
            int clientId = RANDOM.nextInt();
            System.out.println("Sending client ID: " + clientId);
            out.writeInt(clientId);
            out.flush();
            System.out.println("Client ID sent, waiting for server response...");

            //server ID and random number received
            int serverId = in.readInt();
            System.out.println("Received server ID: " + serverId);

            int randomNum = in.readInt();
            System.out.println("Received random number: " + randomNum);

            //  encryption key
            int key = clientId ^ serverId ^ randomNum;
            System.out.println("Established session with key: " + key);

            // send URL request
            System.out.println("Sending URL request: " + url);
            TFTPUtils.sendMessage(url, out, key);
            System.out.println("URL request sent, waiting for response...");

            System.out.println("Waiting for metadata...");
            String metadataStr = TFTPUtils.receiveMessage(in, key);
            System.out.println("Received: " + metadataStr);

            if (!metadataStr.startsWith("METADATA:")) {
                System.err.println("Protocol error: Expected metadata, received: " + metadataStr);
                return;
            }

            String[] metadata = metadataStr.split(":");
            int totalSize = Integer.parseInt(metadata[1]);
            int segmentSize = Integer.parseInt(metadata[2]);
            int numSegments = Integer.parseInt(metadata[3]);

            System.out.println("File size: " + totalSize + " bytes, " + numSegments + " segments");

            // receive with sliding window
            receiveContent(in, out, key, totalSize, segmentSize, numSegments, url);

            in.close();
            out.close();
            socket.close();

        } catch (ConnectException e) {
            System.err.println("Failed to connect to server at " + host + ":" + port);
            System.err.println("Make sure the server is running and the host/port are correct");
            System.err.println("Error details: " + e.getMessage());
        } catch (IOException e) {
            System.err.println("Client error: " + e.getMessage());
            e.printStackTrace();
        } catch (Exception e) {
            System.err.println("Unexpected error: " + e.getMessage());
            e.printStackTrace();
        }
    }

    private void receiveContent(DataInputStream in, DataOutputStream out, int key,
                                int totalSize, int segmentSize, int numSegments, String url) throws IOException, InterruptedException {

        int windowSize = 1;
        boolean[] received = new boolean[numSegments];
        byte[][] segments = new byte[numSegments][];
        int expectedSeqNum = 0;

        long startTime = System.currentTimeMillis();
        int totalBytesReceived = 0;
        int duplicateSegments = 0;

        String filename = "forest";
        String tempFilename = "tmp_" + System.currentTimeMillis() + "_" + filename;
        File tempFile = new File("/Users/nidhipatel/Desktop/CSC445/HW2/tmp", tempFilename);

        System.out.println("temporary location: " + tempFile.getAbsolutePath());

        System.out.println("Receiving now, expects: " + numSegments + " segments");

        while (expectedSeqNum < numSegments) {
            System.out.println("Waiting, expected seq num: " + expectedSeqNum);
            TFTPUtils.Packet packet = TFTPUtils.receivePacket(in, key);
            System.out.println("Received type: " + packet.getType());

            if (packet.getType() == TFTPUtils.PacketType.DATA) {
                int seqNum = packet.getBlockNum();
                byte[] data = packet.getData();

                System.out.println("Received segment " + seqNum + ", length: " + data.length);
                totalBytesReceived += data.length;

                // store the segment if within window
                if (seqNum >= expectedSeqNum && seqNum < expectedSeqNum + windowSize) {
                    if (received[seqNum]) {
                        duplicateSegments++;
                        System.out.println("Duplicate segment " + seqNum + " received");
                    } else {
                        segments[seqNum] = data;
                        received[seqNum] = true;
                    }

                    // Send ACK
                    System.out.println("Sending ACK for segment " + seqNum);
                    if (simulatePacketLoss && RANDOM.nextInt(100) < 1) {
                        System.out.println("Simulating packet loss for ACK " + seqNum);
                    } else {
                        System.out.println("Sending ACK for segment " + seqNum);
                        TFTPUtils.sendPacket(TFTPUtils.PacketType.ACK, seqNum, new byte[0], out, key);
                    }

                    while (expectedSeqNum < numSegments && received[expectedSeqNum]) {
                        expectedSeqNum++;
                    }
                    System.out.println("New expected sequence: " + expectedSeqNum);
                } else if (seqNum < expectedSeqNum) {
                    // duplicate packet, just ACK it
                    duplicateSegments++;
                    System.out.println("Received old segment " + seqNum + ", sending ACK");
                    TFTPUtils.sendPacket(TFTPUtils.PacketType.ACK, seqNum, new byte[0], out, key);
                }
            } else if (packet.getType() == TFTPUtils.PacketType.END) {
                System.out.println("Received END packet, transfer complete");
                break;
            }
        }

        // save the file
        try (FileOutputStream fos = new FileOutputStream(tempFile)) {
            int actualSize = 0;
            for (int i = 0; i < numSegments; i++) {
                if (segments[i] != null) {
                    fos.write(segments[i]);
                    actualSize += segments[i].length;
                }
            }

            System.out.println("File saved to: " + tempFile.getAbsolutePath());

            // Calculate throughput
            long endTime = System.currentTimeMillis();
            double duration = (endTime - startTime) / 1000.0; // seconds
            double throughput = (totalBytesReceived / 1024.0) / duration; // KB/s

            System.out.println("\n===== Statistics =====");
            System.out.printf("File size: %.2f KB\n", actualSize / 1024.0);
            System.out.printf("Total bytes received: %.2f KB\n", totalBytesReceived / 1024.0);
            System.out.printf("Duration: %.2f seconds\n", duration);
            System.out.printf("Duplicate segments received: %d\n", duplicateSegments);
            System.out.printf("Throughput: %.2f KB/s\n", throughput);
            System.out.printf("Window size: %d segments\n", windowSize);
            System.out.println("================================");
        }

        // validate
        boolean isValid = validateFilesWithCmp("/Users/nidhipatel/Desktop/CSC445/HW2/original.jpeg", tempFile.getAbsolutePath());

        if (isValid) {
            System.out.println("File validation successful: files are identical.");
        } else {
            System.err.println("File validation FAILED: files differ." + tempFile.getAbsolutePath());
        }
    }

    public static boolean validateFilesWithCmp(String file1, String file2) throws IOException, InterruptedException {
        ProcessBuilder pb = new ProcessBuilder("cmp", "-s", file1, file2); // -s suppresses output
        Process process = pb.start();
        int exitCode = process.waitFor();
        return exitCode == 0;
    }


    public static void main(String[] args) {
        String host = DEFAULT_HOST;
        int port = DEFAULT_PORT;
        String tempDir = DEFAULT_TEMP_DIR;
        String url = "https://www.w3schools.com/css/img_forest.jpg";
        boolean simulatePacketLoss = SIMULATE_PACKET_LOSS;

        for (int i = 0; i < args.length; i++) {

            if (args[i].equals("-d")) {
                simulatePacketLoss = true;
                break;
            }
        }

        System.out.println("Starting client with the following parameters:");
        System.out.println("Host: " + host);
        System.out.println("Port: " + port);
        System.out.println("Temp directory: " + tempDir);
        System.out.println("URL to fetch: " + url);

        Client client = new Client(host, port, tempDir, simulatePacketLoss);
        client.fetchUrl(url);
    }


}
