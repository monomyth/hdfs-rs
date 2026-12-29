package org.apache.hadoop.hdfs.server.namenode;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

/**
 * The check {@code HealthMonitor.doHealthChecks} makes
 * ({@code HealthMonitor.java} 195-216) against a Rust HA service.
 * {@code HealthCheckFailedException} is unhealthy. Any other failure is not
 * responding. The frames are the same hrpc v9 the Rust server reads. Does
 * not use the hdfs CLI.
 */
public final class HealthProbe {
    private HealthProbe() {}

    public static void main(String[] args) throws Exception {
        String host = args[0];
        int port = Integer.parseInt(args[1]);
        String method = args.length > 2 ? args[2] : "monitorHealth";
        try (Socket socket = new Socket(host, port)) {
            DataOutputStream out = new DataOutputStream(socket.getOutputStream());
            DataInputStream in = new DataInputStream(socket.getInputStream());
            out.write("hrpc".getBytes(StandardCharsets.US_ASCII));
            out.write(new byte[] {9, 0, 0});
            out.flush();
            sendContext(out);
            Header status = call(out, in, 1, "getServiceStatus");
            if (status.status != 0) {
                System.out.println("HEALTH NOT_RESPONDING");
                return;
            }
            Header health = call(out, in, 2, method);
            if (health.status == 0) {
                System.out.println("HEALTH HEALTHY");
                return;
            }
            if (health.exception.endsWith("HealthCheckFailedException")) {
                System.out.println("HEALTH UNHEALTHY");
            } else {
                System.out.println("HEALTH NOT_RESPONDING");
            }
        }
    }

    private static void sendContext(DataOutputStream out) throws Exception {
        String user = System.getenv("HADOOP_USER_NAME");
        if (user == null || user.isEmpty()) {
            user = System.getProperty("user.name", "hdfs");
        }
        ByteArrayOutputStream header = new ByteArrayOutputStream();
        writeKey(header, 3, 0);
        writeVarint(header, (-3 << 1) ^ (-3 >> 31));
        writeKey(header, 4, 2);
        writeVarint(header, 16);
        header.write(new byte[16], 0, 16);
        writeKey(header, 5, 0);
        writeVarint(header, (-1 << 1) ^ (-1 >> 31));
        ByteArrayOutputStream userInfo = new ByteArrayOutputStream();
        writeKey(userInfo, 1, 2);
        writeString(userInfo, user);
        ByteArrayOutputStream context = new ByteArrayOutputStream();
        writeKey(context, 1, 2);
        writeVarint(context, userInfo.size());
        context.write(userInfo.toByteArray(), 0, userInfo.size());
        writeKey(context, 2, 2);
        writeString(context, "org.apache.hadoop.ha.HAServiceProtocol");
        ByteArrayOutputStream payload = new ByteArrayOutputStream();
        writeDelimited(payload, header.toByteArray());
        writeDelimited(payload, context.toByteArray());
        out.writeInt(payload.size());
        out.write(payload.toByteArray());
        out.flush();
    }

    private static Header call(DataOutputStream out, DataInputStream in, int id, String method)
        throws Exception {
        ByteArrayOutputStream payload = new ByteArrayOutputStream();
        writeDelimited(payload, requestHeader(id));
        writeDelimited(payload, request(method));
        payload.write(0);
        out.writeInt(payload.size());
        out.write(payload.toByteArray());
        out.flush();
        int n = in.readInt();
        byte[] reply = new byte[n];
        in.readFully(reply);
        int headerLen = varint(reply, 0);
        int headerAt = varintSize(reply, 0);
        return decode(reply, headerAt, headerLen);
    }

    private static byte[] requestHeader(int id) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        // sint32 callId = 3, bytes clientId = 4, sint32 retryCount = 5.
        writeKey(out, 3, 0);
        writeVarint(out, (id << 1) ^ (id >> 31));
        writeKey(out, 4, 2);
        writeVarint(out, 16);
        out.write(new byte[16], 0, 16);
        writeKey(out, 5, 0);
        writeVarint(out, 0);
        return out.toByteArray();
    }

    private static byte[] request(String method) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        String protocol = "org.apache.hadoop.ha.HAServiceProtocol";
        writeKey(out, 1, 2);
        writeString(out, method);
        writeKey(out, 2, 2);
        writeString(out, protocol);
        writeKey(out, 3, 0);
        writeVarint(out, 1);
        return out.toByteArray();
    }

    private static Header decode(byte[] data, int at, int len) {
        int end = at + len;
        int status = -1;
        String exception = "";
        while (at < end) {
            int key = varint(data, at);
            at += varintSize(data, at);
            int field = key >>> 3;
            int wire = key & 7;
            if (wire == 0) {
                int value = varint(data, at);
                at += varintSize(data, at);
                if (field == 2) {
                    status = value;
                }
            } else if (wire == 2) {
                int size = varint(data, at);
                at += varintSize(data, at);
                if (field == 4) {
                    exception = new String(data, at, size, StandardCharsets.UTF_8);
                }
                at += size;
            } else {
                break;
            }
        }
        return new Header(status, exception);
    }

    private static void writeDelimited(ByteArrayOutputStream out, byte[] body) {
        writeVarint(out, body.length);
        out.write(body, 0, body.length);
    }

    private static void writeString(ByteArrayOutputStream out, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        writeVarint(out, bytes.length);
        out.write(bytes, 0, bytes.length);
    }

    private static void writeKey(ByteArrayOutputStream out, int field, int wire) {
        writeVarint(out, (field << 3) | wire);
    }

    private static void writeVarint(ByteArrayOutputStream out, int value) {
        int rest = value;
        while ((rest & ~0x7f) != 0) {
            out.write((rest & 0x7f) | 0x80);
            rest >>>= 7;
        }
        out.write(rest);
    }

    private static int varint(byte[] data, int at) {
        int value = 0;
        int shift = 0;
        while (at < data.length) {
            int bite = data[at++] & 0xff;
            value |= (bite & 0x7f) << shift;
            if ((bite & 0x80) == 0) {
                return value;
            }
            shift += 7;
        }
        return value;
    }

    private static int varintSize(byte[] data, int at) {
        int size = 1;
        while (at < data.length && (data[at] & 0x80) != 0) {
            size++;
            at++;
        }
        return size;
    }

    private record Header(int status, String exception) {}
}
