import java.io.BufferedInputStream;
import java.io.BufferedReader;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.Properties;
import java.util.zip.CRC32;

/**
 * Reads one journal {@code current} directory the way Hadoop 3.5.0 does:
 * {@code Properties} for VERSION, {@code PersistentLongFile} for the epoch
 * files, and the length-prefixed CRC32 frame from
 * {@code EditLogFileInputStream} / {@code FSEditLogOp.LengthPrefixedReader}.
 *
 * <p>Args: current-dir segment-file-name
 */
public final class ReadEdits {
    private ReadEdits() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            throw new IllegalArgumentException("usage: ReadEdits <current> <segment>");
        }
        File current = new File(args[0]);
        Properties props = new Properties();
        try (InputStream in = new FileInputStream(new File(current, "VERSION"))) {
            props.load(in);
        }
        if (!"JOURNAL_NODE".equals(props.getProperty("storageType"))) {
            throw new IOException("storageType=" + props.getProperty("storageType"));
        }
        int layout = Integer.parseInt(props.getProperty("layoutVersion"));
        long promised = readLong(new File(current, "last-promised-epoch"));
        long writer = readLong(new File(current, "last-writer-epoch"));
        long committed = readCommitted(new File(current, "committed-txid"));
        try (DataInputStream in = new DataInputStream(
                new BufferedInputStream(new FileInputStream(new File(current, args[1]))))) {
            int version = in.readInt();
            if (version != layout) {
                throw new IOException("header layout " + version + " != VERSION " + layout);
            }
            if (version <= -50) {
                int flags = in.readInt();
                if (flags != 0) {
                    throw new IOException("layout flags " + flags);
                }
            }
            while (true) {
                int code;
                try {
                    code = in.readUnsignedByte();
                } catch (EOFException eof) {
                    break;
                }
                if (code == 0xff) {
                    break;
                }
                int length = in.readInt();
                if (length < 12) {
                    throw new IOException("short op " + length);
                }
                long txid = in.readLong();
                byte[] body = new byte[length - 12];
                in.readFully(body);
                int stored = in.readInt();
                CRC32 crc = new CRC32();
                crc.update(code);
                crc.update(intBytes(length));
                crc.update(longBytes(txid));
                crc.update(body);
                int actual = (int) crc.getValue();
                if (actual != stored) {
                    throw new IOException(
                            "checksum txid " + txid + " stored " + stored + " computed " + actual);
                }
                if (code == 7) {
                    java.io.DataInputStream op = new java.io.DataInputStream(
                            new java.io.ByteArrayInputStream(body));
                    String src = op.readUTF();
                    int mode = op.readUnsignedShort();
                    if (op.available() != 0) {
                        throw new IOException("set-permissions body has trailing bytes");
                    }
                    System.out.println("src " + src);
                    System.out.println("mode " + mode);
                }
                System.out.println("op " + code + " " + txid);
            }
        }
        System.out.println("promised " + promised);
        System.out.println("writer " + writer);
        System.out.println("committed " + committed);
        System.out.println("layout " + layout);
    }

    private static long readCommitted(File file) throws IOException {
        if (!file.isFile()) {
            return -1L;
        }
        byte[] bytes = java.nio.file.Files.readAllBytes(file.toPath());
        if (bytes.length == 0) {
            return -1L;
        }
        if (bytes.length != 8) {
            throw new IOException("committed-txid is " + bytes.length + " bytes");
        }
        long value = 0L;
        for (byte piece : bytes) {
            value = (value << 8) | (piece & 0xffL);
        }
        return value;
    }

    private static long readLong(File file) throws IOException {
        if (!file.isFile()) {
            return 0L;
        }
        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(new FileInputStream(file), StandardCharsets.UTF_8))) {
            String line = reader.readLine();
            if (line == null) {
                throw new IOException(file.getName() + " is empty");
            }
            return Long.parseLong(line.trim());
        }
    }

    private static byte[] intBytes(int value) {
        return new byte[] {
            (byte) (value >>> 24),
            (byte) (value >>> 16),
            (byte) (value >>> 8),
            (byte) value
        };
    }

    private static byte[] longBytes(long value) {
        byte[] bytes = new byte[8];
        for (int i = 7; i >= 0; i--) {
            bytes[i] = (byte) value;
            value >>>= 8;
        }
        return bytes;
    }
}
