import java.io.IOException;
import java.io.OutputStream;
import java.io.*;
import java.net.*;
import java.util.*;
import java.net.ServerSocket;
import java.lang.*;
import java.net.Socket;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.net.ServerSocket;
import java.net.Socket;

public class Main {
  public static void main(String[] args) {
    // You can use print statements as follows for debugging, they'll be visible
    // when running tests.
    System.out.println("Logs from your program will appear here!");
    for(int i = 0;i<args.length;i++) [
      System.out.println(args[i]);
    ]
    //  Uncomment this block to pass the first stage
    ServerSocket serverSocket = null;
    int port = 6379;
    try {
      serverSocket = new ServerSocket(port);
      // Since the tester restarts your program quite often, setting
      // SO_REUSEADDR ensures that we don't run into 'Address already in use'
      // errors
      serverSocket.setReuseAddress(true);
      // Wait for connection from client.
      while (true) {
        Socket clientSocket = serverSocket.accept();
        Thread clientThread = new Thread(() -> {
          try {
            processBuffer(clientSocket);
          } catch (Exception e) {
            System.out.println("Exception: " + e.getMessage());
          }
        });
        clientThread.start();
      }

    } catch (IOException e) {
      System.out.println("IOException: " + e.getMessage());
    } 
  }

  private static void processBuffer(Socket clientSocket) {
    try (BufferedReader clientInput = new BufferedReader(
             new InputStreamReader(clientSocket.getInputStream()));
         BufferedWriter clientOutput = new BufferedWriter(
             new OutputStreamWriter(clientSocket.getOutputStream()));) {
      String content;

      HashMap<String,String[]> map = new HashMap<>();

      System.out.println("Hello");
      while((content = clientInput.readLine()) != null) {
        System.out.println(content);
      }
      while ((content = clientInput.readLine()) != null) {
        System.out.println(content);
        if (content.equalsIgnoreCase("ping")) {
          clientOutput.write("+PONG\r\n");
          clientOutput.flush();
        } else if (content.equalsIgnoreCase("echo")) {
          String numBytes = clientInput.readLine();
          System.out.println(numBytes);
          clientOutput.write(numBytes + "\r\n" + clientInput.readLine() +
                             "\r\n");
          clientOutput.flush();
        } else if(content.equalsIgnoreCase("set")) {
          long curTime = System.currentTimeMillis();
          System.out.println(clientInput.readLine());
          String key = clientInput.readLine();
          System.out.println(key);
          System.out.println(clientInput.readLine());
          String value = clientInput.readLine();
          System.out.println(value);
          clientOutput.write("+OK\r\n");
          clientOutput.flush();
          boolean expirySet = clientInput.readLine()!=null;
          System.out.println(expirySet);
          if(expirySet&&clientInput.readLine().equalsIgnoreCase("px")) {
            clientInput.readLine();
            map.put(key,new String[]{value,String.valueOf(curTime),clientInput.readLine()});
            //clientOutput.write("+OK\r\n");
            //clientOutput.flush();
          }
          else {
            map.put(key,new String[]{value,"",""});
            System.out.println("no expiry");
            
          }
        } else if(content.equalsIgnoreCase("get")) {
          long curTime = System.currentTimeMillis();
          System.out.println(clientInput.readLine());
          String key = clientInput.readLine();
          System.out.println(key);
          if(!map.containsKey(key)) {
            clientOutput.write("$-1\r\n");
          }
          else {
            String[] valueRecord = map.get(key);
            if(valueRecord[1].equals(""))
              clientOutput.write("$"+valueRecord[0].length()+"\r\n"+valueRecord[0]+"\r\n");
            else {
              long expiryTime = curTime-Long.valueOf(valueRecord[1]);
              if(expiryTime>Long.valueOf(valueRecord[2])) {
                clientOutput.write("$-1\r\n");
              } 
              else {
                clientOutput.write("$"+valueRecord[0].length()+"\r\n"+valueRecord[0]+"\r\n");
              }
            }
          }
          clientOutput.flush();
        }
      }
      clientOutput.close();
    } catch (IOException e) {

      throw new RuntimeException(e);
    }
  }
}
