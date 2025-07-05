import java.io.IOException;
import java.io.OutputStream;
import java.io.*;
import java.net.*;
import java.util.*;
import java.net.ServerSocket;
import java.lang.*;
import java.net.Socket;

public class Main {
  public static void main(String[] args){
    
    System.out.println("Logs from your program will appear here!");

    
        ServerSocket serverSocket = null;
        Socket clientSocket = null;
        int port = 6379;

        try {
          serverSocket = new ServerSocket(port);
    
          serverSocket.setReuseAddress(true);
          while((clientSocket = serverSocket.accept())!=null) {
              new ClientHandler(clientSocket).start();
          }
        } catch(SocketTimeoutException te)  {
          System.out.println(te.getMessage());
        }
         catch (Exception e) {
          System.out.println("IOException: " + e.getMessage());
        } finally {
          try {
            if (clientSocket != null) {
              clientSocket.close();
            }
          } catch (IOException e) {
            System.out.println("IOException: " + e.getMessage());
          }
        }
  }
}
class ClientHandler extends Thread {
  Socket clientSocket;
  ClientHandler(Socket currentSocket) {
    clientSocket = currentSocket;
  }
  public void run() {
    try {
    BufferedReader bf = new BufferedReader(new InputStreamReader(clientSocket.getInputStream()));
    String line;
    OutputStream outputStream = clientSocket.getOutputStream();
    while((line = bf.readLine())!=null) {
      if(line.equals("PING"))
        outputStream.write("+PONG\r\n".getBytes());
    }
    } catch(Exception e) {
      System.out.println(e.getMessage());
    }
  }
}
