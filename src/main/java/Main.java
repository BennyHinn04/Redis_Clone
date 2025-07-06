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
          BufferedReader bf = new BufferedReader(new InputStreamReader(clientSocket.getInputStream()));
          OutputStream outputStream = clientSocket.getOutputStream();
          String line = bf.readLine();
          while((line = bf.readLine())!=null) {
            System.out.println(line);
          }
          System.out.println(line);
          line = line.substring(1,line.length()-1);
          System.out.println("|"+line+"|");
          int index = 1;
          int totalValues = utilclass.parseInt(1,line);
          //System.out.println(totalValues);
          index+=String.valueOf(totalValues).length();
          index+=5;
          int commandLength = utilclass.parseInt(index,line);
          //System.out.println(commandLength);
          index+=String.valueOf(commandLength).length();
          index+=4;
          String command = utilclass.parseString(index,line,true);
          //System.out.println(command);
          index+=commandLength;
          
          for(int i = 2;i<=totalValues;i++) {
            index+=5;
            int number = utilclass.parseInt(index,line);
            index+=String.valueOf(number).length();
            //System.out.println(number);
            index+=4;
            String curStr = utilclass.parseString(index,line,false);
            //System.out.println(curStr);
            outputStream.write(curStr.getBytes());
            index+=number;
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
