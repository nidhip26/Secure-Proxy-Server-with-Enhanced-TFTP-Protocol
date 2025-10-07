import java.io.*;
import java.nio.ByteBuffer;


public class TFTPUtils {
    public enum PacketType {

        DATA(3),   // data type
        ACK(4),
        ERROR(5),  // error
        END(7);    // show it ended

        private final int value;

        PacketType(int value) {
            this.value = value;
        }

        public int getValue() {
            return value;
        }

        public static PacketType fromValue(int value) {
            for (PacketType type : values()) {
                if (type.getValue() == value) {
                    return type;
                }
            }
            throw new IllegalArgumentException("Unknown: " + value);
        }
    }

    public static class Packet {
        private final PacketType type;
        private final int blockNum;
        private final byte[] data;

        public Packet(PacketType type, int blockNum, byte[] data) {
            this.type = type;
            this.blockNum = blockNum;
            this.data = data;
        }

        public PacketType getType() {
            return type;
        }

        public int getBlockNum() {
            return blockNum;
        }

        public byte[] getData() {
            return data;
        }
    }

    public static byte[] encrypt(byte[] data, int key) {
        byte[] result = new byte[data.length];
        for (int i = 0; i < data.length; i++) {
            result[i] = (byte) (data[i] ^ (key & 0xFF));
        }
        return result;
    }


    public static void sendMessage(String message, DataOutputStream out, int key) throws IOException {
        byte[] msgBytes = message.getBytes();
        byte[] encrypted = encrypt(msgBytes, key);
        out.writeInt(encrypted.length);
        out.write(encrypted);
        out.flush();
    }

    public static String receiveMessage(DataInputStream in, int key) throws IOException {
        int length = in.readInt();
        byte[] encrypted = new byte[length];
        in.readFully(encrypted);
        byte[] decrypted = encrypt(encrypted, key);
        return new String(decrypted);
    }

    public static void sendPacket(PacketType type, int blockNum, byte[] data, DataOutputStream out, int key) throws IOException {
        // header (2 bytes type, 2 bytes block number)
        ByteBuffer header = ByteBuffer.allocate(4);
        header.putShort((short) type.getValue());
        header.putShort((short) blockNum);

        byte[] combined = new byte[4 + data.length];
        System.arraycopy(header.array(), 0, combined, 0, 4);
        System.arraycopy(data, 0, combined, 4, data.length);

        // encrypt and send
        byte[] encrypted = encrypt(combined, key);
        out.writeInt(encrypted.length);
        out.write(encrypted);
        out.flush();
    }

    // receive a packet
    public static Packet receivePacket(DataInputStream in, int key) throws IOException {
        int length = in.readInt();
        byte[] encrypted = new byte[length];
        in.readFully(encrypted);

        byte[] decrypted = encrypt(encrypted, key);

        // take out header
        ByteBuffer header = ByteBuffer.wrap(decrypted, 0, 4);
        short typeValue = header.getShort();
        short blockNum = header.getShort();

        PacketType type = PacketType.fromValue(typeValue);

        // take out data
        byte[] data = new byte[decrypted.length - 4];
        System.arraycopy(decrypted, 4, data, 0, data.length);

        return new Packet(type, blockNum, data);
    }

}