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
        System.out.println("Logs from your program will appear here!");

        ServerSocket serverSocket = null;
        int port = 6379;
        try {
            serverSocket = new ServerSocket(port);

            serverSocket.setReuseAddress(true);
            HashMap<String,String[]> map = new HashMap<>();
            while(true) {
                Socket clientSocket = serverSocket.accept();

                BufferedReader clientInput = new BufferedReader(new InputStreamReader(clientSocket.getInputStream()));

                BufferedWriter clientOutput = new BufferedWriter(new OutputStreamWriter(clientSocket.getOutputStream()));

                String content;

                
                while((content = clientInput.readLine()) != null) {
                    
                    if(content.equalsIgnoreCase("ping")) {
                        clientOutput.write("+PONG\r\n");
                        clientOutput.flush();
                    }
                    else if(content.equalsIgnoreCase("echo")) {

                        String numBytes = clientInput.readLine();
                        
                        clientOutput.write(numBytes + "\r\n" + clientInput.readLine() + "\r\n");

                        clientOutput.flush();
                    }
                    else if(content.equalsIgnoreCase("set")) {
                        long curTime = System.currentTimeMillis();
                        clientInput.readLine();
                        String key = clientInput.readLine();
                        clientInput.readLine();
                        String value = clientInput.readLine();
                        clientOutput.write("+OK\r\n");
                        clientOutput.flush();
                        
                        boolean expirySet = clientInput.readLine()!=null;

                        if(expirySet&&clientInput.readLine().equalsIgnoreCase("px")) {
                            clientInput.readLine();
                            map.put(key,new String[]{value,String.valueOf(curTime),clientInput.readLine()});
                            System.out.println(map.get(key));
                        }
                        else {
                            map.put(key,new String[]{value,"",""});

                        }
                    }
                    else if(content.equalsIgnoreCase("get")) {
                        long curTime = System.currentTimeMillis();
                        clientInput.readLine();
                        String key = clientInput.readLine();
                        System.out.println(key);
                        if(!map.containsKey(key)) {
                            clientOutput.write("$-1\r\n");
                            clientOutput.flush();
                        }
                        else {
                            String[] valueRecord = map.get(key);
                            System.out.print(valueRecord[0]);
                            if(valueRecord[1].equals(""))
                                clientOutput.write("$"+valueRecord[0].length()+"\r\n"+valueRecord[0]+"\r\n");
                            else {
                                long expiryTime = curTime - Long.valueOf(valueRecord[1]);
                                if(expiryTime > Long.valueOf(valueRecord[2])) {
                                    clientOutput.write("$-1\r\n");
                                }
                                else {
                                    clientOutput.write("$"+valueRecord[0].length()+"\r\n"+valueRecord[0]+"\r\n");
                                }
                            }
                            clientOutput.flush();    
                        }
                    }
                    else if(content.equalsIgnoreCase("config")) {
                        String dirName = args[1];
                        String dbFileName = args[3];
                        clientInput.readLine();
                        clientInput.readLine();
                        clientInput.readLine();
                        String command = clientInput.readLine();
                        if(command.equals("dir")) {
                            clientOutput.write("*2\r\n$3\r\ndir\r\n"+
                            "$"+String.valueOf(dirName.length())+"\r\n"+dirName+"\r\n");
                            clientOutput.flush();
                        }
                        else if(command.equals("dbfilename")) {
                            clientOutput.write("*2\r\n$10\r\ndbfilename\r\n"+
                            "$"+String.valueOf(dbFileName.length())+"\r\n"+dbFileName+"\r\n");
                            clientOutput.flush();
                        }
                    }
                }
            }
        } catch(IOException e) {
            System.out.println(e.getMessage());
        }
    }
}