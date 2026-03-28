import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;

public class Main {
  private static final int PORT = 9092;
  private static final int RESPONSE_SIZE = 0;
  private static final int CORRELATION_ID = 7;

  public static void main(String[] args) {
    try (ServerSocket serverSocket = new ServerSocket()) {
      // Since the tester restarts your program quite often, setting SO_REUSEADDR
      // ensures that we don't run into 'Address already in use' errors
      serverSocket.setReuseAddress(true);
      serverSocket.bind(new InetSocketAddress(PORT));

      while (true) {
        try (Socket clientSocket = serverSocket.accept()) {
          writeResponse(clientSocket);
        }
      }
    } catch (IOException e) {
      System.out.println("IOException: " + e.getMessage());
    }
  }

  private static void writeResponse(Socket clientSocket) throws IOException {
    DataOutputStream outputStream = new DataOutputStream(clientSocket.getOutputStream());
    outputStream.writeInt(RESPONSE_SIZE);
    outputStream.writeInt(CORRELATION_ID);
    outputStream.flush();
  }
}
