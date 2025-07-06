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
    Util utilclass = new Util();
    System.out.println("Logs from your program will appear here!");

    
        ServerSocket serverSocket = null;
        Socket clientSocket = null;
        int port = 6379;

        try {
          serverSocket = new ServerSocket(port);
    
          serverSocket.setReuseAddress(true);
          clientSocket = serverSocket.accept();
          /*
          while((clientSocket = serverSocket.accept())!=null) {
              new ClientHandler(clientSocket).start();
          }
          */

          //Echo
          
          BufferedReader clientInput = new BufferedReader(
             new InputStreamReader(clientSocket.getInputStream()));
          BufferedWriter clientOutput = new BufferedWriter(
            new OutputStreamWriter(clientSocket.getOutputStream())); 
          String content;

          while ((content = clientInput.readLine()) != null) {
            if (content.equalsIgnoreCase("ping")) {
              clientOutput.write("+PONG\r\n");
              clientOutput.flush();
            } else if (content.equalsIgnoreCase("echo")) {
              String numBytes = clientInput.readLine();
              clientOutput.write(numBytes + "\r\n" + clientInput.readLine() +
                                "\r\n");
              clientOutput.flush();
            }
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
class Util {
  public int parseInt(int index,String line) {
    String strNum = "";
    while(index<line.length()&&Character.isDigit(line.charAt(index))) {
      strNum+=line.charAt(index);
      index++;
    }
    return Integer.valueOf(strNum);
  }
  public String parseString(int index,String line,boolean toLower) {
    String curStr = "";
    while(index<line.length()&&Character.isLetter(line.charAt(index))) {
      if(!toLower) {
        curStr+=line.charAt(index);
      }
      else if(Character.isUpperCase(line.charAt(index))) {
        curStr+=Character.toLowerCase(line.charAt(index));
      }
      else 
        curStr+=line.charAt(index);
      index++;
    }
    return curStr;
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
