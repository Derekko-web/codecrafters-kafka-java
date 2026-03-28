import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

public class Main {
  private static final int PORT = 9092;
  private static final short SUPPORTED_API_VERSION_MIN = 0;
  private static final short SUPPORTED_API_VERSION_MAX = 4;
  private static final short ERROR_CODE_NONE = 0;
  private static final short ERROR_CODE_UNSUPPORTED_VERSION = 35;
  private static final short ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION = 3;
  private static final short API_KEY_API_VERSIONS = 18;
  private static final short API_KEY_DESCRIBE_TOPIC_PARTITIONS = 75;
  private static final short DESCRIBE_TOPIC_PARTITIONS_MIN_VERSION = 0;
  private static final short DESCRIBE_TOPIC_PARTITIONS_MAX_VERSION = 0;
  private static final int THROTTLE_TIME_MS = 0;
  private static final byte[] ZERO_UUID = new byte[16];

  public static void main(String[] args) {
    try (ServerSocket serverSocket = new ServerSocket()) {
      // Since the tester restarts your program quite often, setting SO_REUSEADDR
      // ensures that we don't run into 'Address already in use' errors
      serverSocket.setReuseAddress(true);
      serverSocket.bind(new InetSocketAddress(PORT));

      while (true) {
        Socket clientSocket = serverSocket.accept();
        Thread.startVirtualThread(() -> serveClient(clientSocket));
      }
    } catch (IOException e) {
      System.out.println("IOException: " + e.getMessage());
    }
  }

  private static void serveClient(Socket clientSocket) {
    try (clientSocket) {
      handleClient(clientSocket);
    } catch (IOException e) {
      System.out.println("IOException: " + e.getMessage());
    }
  }

  private static void handleClient(Socket clientSocket) throws IOException {
    DataInputStream inputStream = new DataInputStream(clientSocket.getInputStream());
    DataOutputStream outputStream = new DataOutputStream(clientSocket.getOutputStream());

    while (true) {
      Request request;
      try {
        request = readRequest(inputStream);
      } catch (EOFException ignored) {
        return;
      }

      writeResponse(outputStream, request);
    }
  }

  private static Request readRequest(DataInputStream inputStream) throws IOException {
    int messageSize = inputStream.readInt();
    if (messageSize < Short.BYTES + Short.BYTES + Integer.BYTES) {
      throw new IOException("Invalid message size: " + messageSize);
    }

    short apiKey = inputStream.readShort();
    short apiVersion = inputStream.readShort();
    int correlationId = inputStream.readInt();
    skipNullableString(inputStream);
    skipTaggedFields(inputStream);

    List<String> topicNames = List.of();
    if (apiKey == API_KEY_DESCRIBE_TOPIC_PARTITIONS) {
      topicNames = readDescribeTopicNames(inputStream);
      inputStream.readInt();
      skipNullableCursor(inputStream);
      skipTaggedFields(inputStream);
    } else if (apiKey == API_KEY_API_VERSIONS) {
      readCompactString(inputStream);
      readCompactString(inputStream);
      skipTaggedFields(inputStream);
    }

    return new Request(apiKey, apiVersion, correlationId, topicNames);
  }

  private static short getErrorCode(short apiVersion) {
    if (apiVersion >= SUPPORTED_API_VERSION_MIN && apiVersion <= SUPPORTED_API_VERSION_MAX) {
      return ERROR_CODE_NONE;
    }

    return ERROR_CODE_UNSUPPORTED_VERSION;
  }

  private static void writeResponse(DataOutputStream outputStream, Request request) throws IOException {
    if (request.apiKey == API_KEY_DESCRIBE_TOPIC_PARTITIONS) {
      writeDescribeTopicPartitionsResponse(outputStream, request.correlationId, request.topicNames);
      return;
    }

    short errorCode = getErrorCode(request.apiVersion);
    writeApiVersionsResponse(outputStream, request.correlationId, errorCode);
  }

  private static void writeApiVersionsResponse(DataOutputStream outputStream, int correlationId, short errorCode) throws IOException {
    byte[] responseBody = buildApiVersionsResponseBody(errorCode);
    outputStream.writeInt(Integer.BYTES + responseBody.length);
    outputStream.writeInt(correlationId);
    outputStream.write(responseBody);
    outputStream.flush();
  }

  private static void writeDescribeTopicPartitionsResponse(
      DataOutputStream outputStream,
      int correlationId,
      List<String> topicNames
  ) throws IOException {
    byte[] responseBody = buildDescribeTopicPartitionsResponseBody(topicNames);
    outputStream.writeInt(Integer.BYTES + 1 + responseBody.length);
    outputStream.writeInt(correlationId);
    outputStream.writeByte(0);
    outputStream.write(responseBody);
    outputStream.flush();
  }

  private static byte[] buildApiVersionsResponseBody(short errorCode) throws IOException {
    ByteArrayOutputStream buffer = new ByteArrayOutputStream();
    DataOutputStream outputStream = new DataOutputStream(buffer);

    outputStream.writeShort(errorCode);
    writeUnsignedVarInt(outputStream, 3);
    writeApiVersionEntry(outputStream, API_KEY_API_VERSIONS, SUPPORTED_API_VERSION_MIN, SUPPORTED_API_VERSION_MAX);
    writeApiVersionEntry(
        outputStream,
        API_KEY_DESCRIBE_TOPIC_PARTITIONS,
        DESCRIBE_TOPIC_PARTITIONS_MIN_VERSION,
        DESCRIBE_TOPIC_PARTITIONS_MAX_VERSION
    );
    outputStream.writeInt(THROTTLE_TIME_MS);
    outputStream.writeByte(0);

    outputStream.flush();
    return buffer.toByteArray();
  }

  private static byte[] buildDescribeTopicPartitionsResponseBody(List<String> topicNames) throws IOException {
    ByteArrayOutputStream buffer = new ByteArrayOutputStream();
    DataOutputStream outputStream = new DataOutputStream(buffer);

    outputStream.writeInt(THROTTLE_TIME_MS);
    writeUnsignedVarInt(outputStream, topicNames.size() + 1);
    for (String topicName : topicNames) {
      outputStream.writeShort(ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION);
      writeCompactString(outputStream, topicName);
      outputStream.write(ZERO_UUID);
      outputStream.writeBoolean(false);
      writeUnsignedVarInt(outputStream, 1);
      outputStream.writeInt(0);
      outputStream.writeByte(0);
    }
    outputStream.writeByte(0xff);
    outputStream.writeByte(0);

    outputStream.flush();
    return buffer.toByteArray();
  }

  private static void writeApiVersionEntry(
      DataOutputStream outputStream,
      short apiKey,
      short minVersion,
      short maxVersion
  ) throws IOException {
    outputStream.writeShort(apiKey);
    outputStream.writeShort(minVersion);
    outputStream.writeShort(maxVersion);
    outputStream.writeByte(0);
  }

  private static void writeCompactString(DataOutputStream outputStream, String value) throws IOException {
    byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
    writeUnsignedVarInt(outputStream, bytes.length + 1);
    outputStream.write(bytes);
  }

  private static void writeUnsignedVarInt(DataOutputStream outputStream, int value) throws IOException {
    while ((value & ~0x7f) != 0) {
      outputStream.writeByte((value & 0x7f) | 0x80);
      value >>>= 7;
    }

    outputStream.writeByte(value);
  }

  private static void skipNullableString(DataInputStream inputStream) throws IOException {
    short length = inputStream.readShort();
    if (length < 0) {
      return;
    }

    inputStream.skipNBytes(length);
  }

  private static List<String> readDescribeTopicNames(DataInputStream inputStream) throws IOException {
    int topicCount = readCompactArrayLength(inputStream);
    List<String> topicNames = new ArrayList<>(topicCount);
    for (int i = 0; i < topicCount; i++) {
      topicNames.add(readCompactString(inputStream));
      skipTaggedFields(inputStream);
    }

    return topicNames;
  }

  private static String readCompactString(DataInputStream inputStream) throws IOException {
    int encodedLength = readUnsignedVarInt(inputStream);
    if (encodedLength <= 0) {
      throw new IOException("Invalid compact string length: " + encodedLength);
    }

    byte[] bytes = new byte[encodedLength - 1];
    inputStream.readFully(bytes);
    return new String(bytes, StandardCharsets.UTF_8);
  }

  private static int readCompactArrayLength(DataInputStream inputStream) throws IOException {
    int encodedLength = readUnsignedVarInt(inputStream);
    if (encodedLength <= 0) {
      throw new IOException("Invalid compact array length: " + encodedLength);
    }

    return encodedLength - 1;
  }

  private static void skipNullableCursor(DataInputStream inputStream) throws IOException {
    int cursorMarker = inputStream.readUnsignedByte();
    if (cursorMarker == 0xff) {
      return;
    }

    throw new IOException("Unsupported non-null cursor");
  }

  private static void skipTaggedFields(DataInputStream inputStream) throws IOException {
    int taggedFieldCount = readUnsignedVarInt(inputStream);
    for (int i = 0; i < taggedFieldCount; i++) {
      readUnsignedVarInt(inputStream);
      int fieldSize = readUnsignedVarInt(inputStream);
      inputStream.skipNBytes(fieldSize);
    }
  }

  private static int readUnsignedVarInt(DataInputStream inputStream) throws IOException {
    int value = 0;
    int shift = 0;

    while (true) {
      int nextByte = inputStream.readUnsignedByte();
      value |= (nextByte & 0x7f) << shift;
      if ((nextByte & 0x80) == 0) {
        return value;
      }

      shift += 7;
      if (shift > 28) {
        throw new IOException("Invalid unsigned varint");
      }
    }
  }

  private record Request(short apiKey, short apiVersion, int correlationId, List<String> topicNames) {}
}
