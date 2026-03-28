import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;

public class Main {
  private static final int PORT = 9092;
  private static final short SUPPORTED_API_VERSION_MIN = 0;
  private static final short SUPPORTED_API_VERSION_MAX = 4;
  private static final short ERROR_CODE_NONE = 0;
  private static final short ERROR_CODE_UNSUPPORTED_VERSION = 35;
  private static final short API_KEY_API_VERSIONS = 18;
  private static final short API_KEY_DESCRIBE_TOPIC_PARTITIONS = 75;
  private static final short DESCRIBE_TOPIC_PARTITIONS_MIN_VERSION = 0;
  private static final short DESCRIBE_TOPIC_PARTITIONS_MAX_VERSION = 0;
  private static final int THROTTLE_TIME_MS = 0;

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
      RequestHeader requestHeader;
      try {
        requestHeader = readRequestHeader(inputStream);
      } catch (EOFException ignored) {
        return;
      }

      short errorCode = getErrorCode(requestHeader.apiVersion);
      writeResponse(outputStream, requestHeader.correlationId, errorCode);
    }
  }

  private static RequestHeader readRequestHeader(DataInputStream inputStream) throws IOException {
    int messageSize = inputStream.readInt();
    if (messageSize < Short.BYTES + Short.BYTES + Integer.BYTES) {
      throw new IOException("Invalid message size: " + messageSize);
    }

    inputStream.readShort();
    short apiVersion = inputStream.readShort();
    int correlationId = inputStream.readInt();
    skipNullableString(inputStream);
    skipTaggedFields(inputStream);
    skipCompactString(inputStream);
    skipCompactString(inputStream);
    skipTaggedFields(inputStream);
    return new RequestHeader(apiVersion, correlationId);
  }

  private static short getErrorCode(short apiVersion) {
    if (apiVersion >= SUPPORTED_API_VERSION_MIN && apiVersion <= SUPPORTED_API_VERSION_MAX) {
      return ERROR_CODE_NONE;
    }

    return ERROR_CODE_UNSUPPORTED_VERSION;
  }

  private static void writeResponse(DataOutputStream outputStream, int correlationId, short errorCode) throws IOException {
    byte[] responseBody = buildApiVersionsResponseBody(errorCode);
    outputStream.writeInt(Integer.BYTES + responseBody.length);
    outputStream.writeInt(correlationId);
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

  private static void skipCompactString(DataInputStream inputStream) throws IOException {
    int encodedLength = readUnsignedVarInt(inputStream);
    if (encodedLength <= 0) {
      throw new IOException("Invalid compact string length: " + encodedLength);
    }

    inputStream.skipNBytes(encodedLength - 1L);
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

  private record RequestHeader(short apiVersion, int correlationId) {}
}
