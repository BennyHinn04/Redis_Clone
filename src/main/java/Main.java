import java.io.IOException;
import java.io.OutputStream;
import java.io.*;
import java.util.*;
import java.net.ServerSocket;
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
   
          clientSocket = serverSocket.accept();
          BufferedReader bf = new BufferedReader(new InputStreamReader(clientSocket.getInputStream()));
          String line;
          OutputStream outputStream = clientSocket.getOutputStream();
          while((line = bf.readLine())!=null) {
            if(line.equals("PING"))
              outputStream.write("+PONG\r\n".getBytes());
          }
          

        } catch (IOException e) {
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
