import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;

public class Main {
  private static final int PORT = 9092;
  private static final int RESPONSE_SIZE = 0;

  public static void main(String[] args) {
    try (ServerSocket serverSocket = new ServerSocket()) {
      // Since the tester restarts your program quite often, setting SO_REUSEADDR
      // ensures that we don't run into 'Address already in use' errors
      serverSocket.setReuseAddress(true);
      serverSocket.bind(new InetSocketAddress(PORT));

      while (true) {
        try (Socket clientSocket = serverSocket.accept()) {
          int correlationId = readCorrelationId(clientSocket);
          writeResponse(clientSocket, correlationId);
        }
      }
    } catch (IOException e) {
      System.out.println("IOException: " + e.getMessage());
    }
  }

  private static int readCorrelationId(Socket clientSocket) throws IOException {
    DataInputStream inputStream = new DataInputStream(clientSocket.getInputStream());
    inputStream.readInt();
    inputStream.readShort();
    inputStream.readShort();
    return inputStream.readInt();
  }

  private static void writeResponse(Socket clientSocket, int correlationId) throws IOException {
    DataOutputStream outputStream = new DataOutputStream(clientSocket.getOutputStream());
    outputStream.writeInt(RESPONSE_SIZE);
    outputStream.writeInt(correlationId);
    outputStream.flush();
  }
}
