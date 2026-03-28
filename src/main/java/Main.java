import java.io.DataInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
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
  private static final int THROTTLE_TIME_MS = 0;

  public static void main(String[] args) {
    try (ServerSocket serverSocket = new ServerSocket()) {
      // Since the tester restarts your program quite often, setting SO_REUSEADDR
      // ensures that we don't run into 'Address already in use' errors
      serverSocket.setReuseAddress(true);
      serverSocket.bind(new InetSocketAddress(PORT));

      while (true) {
        try (Socket clientSocket = serverSocket.accept()) {
          RequestHeader requestHeader = readRequestHeader(clientSocket);
          short errorCode = getErrorCode(requestHeader.apiVersion);
          writeResponse(clientSocket, requestHeader.correlationId, errorCode);
        }
      }
    } catch (IOException e) {
      System.out.println("IOException: " + e.getMessage());
    }
  }

  private static RequestHeader readRequestHeader(Socket clientSocket) throws IOException {
    DataInputStream inputStream = new DataInputStream(clientSocket.getInputStream());
    inputStream.readInt();
    inputStream.readShort();
    short apiVersion = inputStream.readShort();
    int correlationId = inputStream.readInt();
    return new RequestHeader(apiVersion, correlationId);
  }

  private static short getErrorCode(short apiVersion) {
    if (apiVersion >= SUPPORTED_API_VERSION_MIN && apiVersion <= SUPPORTED_API_VERSION_MAX) {
      return ERROR_CODE_NONE;
    }

    return ERROR_CODE_UNSUPPORTED_VERSION;
  }

  private static void writeResponse(Socket clientSocket, int correlationId, short errorCode) throws IOException {
    byte[] responseBody = buildApiVersionsResponseBody(errorCode);
    DataOutputStream outputStream = new DataOutputStream(clientSocket.getOutputStream());
    outputStream.writeInt(Integer.BYTES + responseBody.length);
    outputStream.writeInt(correlationId);
    outputStream.write(responseBody);
    outputStream.flush();
  }

  private static byte[] buildApiVersionsResponseBody(short errorCode) throws IOException {
    ByteArrayOutputStream buffer = new ByteArrayOutputStream();
    DataOutputStream outputStream = new DataOutputStream(buffer);

    outputStream.writeShort(errorCode);
    writeUnsignedVarInt(outputStream, 2);
    outputStream.writeShort(API_KEY_API_VERSIONS);
    outputStream.writeShort(SUPPORTED_API_VERSION_MIN);
    outputStream.writeShort(SUPPORTED_API_VERSION_MAX);
    outputStream.writeByte(0);
    outputStream.writeInt(THROTTLE_TIME_MS);
    outputStream.writeByte(0);

    outputStream.flush();
    return buffer.toByteArray();
  }

  private static void writeUnsignedVarInt(DataOutputStream outputStream, int value) throws IOException {
    while ((value & ~0x7f) != 0) {
      outputStream.writeByte((value & 0x7f) | 0x80);
      value >>>= 7;
    }

    outputStream.writeByte(value);
  }

  private record RequestHeader(short apiVersion, int correlationId) {}
}
