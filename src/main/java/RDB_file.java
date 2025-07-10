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

public class RDB_file {
    public static void main(String args[]) {
        System.out.println("Logs from your program will appear here");

        ServerSocket serverSocket = null;

        int port = 6379;

        try {
            serverSocket = new ServerSocket(port);

            serverSocket.setReuseAddress(true);
            
            Socket clientSocket = serverSocket.accept();

            BufferedReader clientInput = new BufferedReader(new InputStreamReader(clientSocket.getInputStream()));
            
            BufferedWriter clientOutput = new BufferedWriter(new OutputStreamWriter(clientSocket.getOutputStream()));
            
            String dirName = "";
            String dbFileName = "";

            dirName = args[1];
            dbFileName = args[3];

            String content = "";
            while((content = clientInput.readLine()) != null) {
                if(content.equalsIgnoreCase("config")) {
                    clientInput.readLine();
                    clientInput.readLine();
                    clientInput.readLine();
                    String command = clientInput.readLine();
                    if(command.equals("dir")) {
                        clientOutput.write("*"+String.valueOf(dirName)+"\r\n$3\r\ndir\r\n"+
                        "$"+String.valueOf(dirName.length())+"\r\n"+dirName+"\r\n");
                        clientOutput.flush();
                    }
                    else if(command.equals("dbfilename")) {
                        clientOutput.write("*"+String.valueOf(dbFileName)+"\r\n$10\r\ndbfilename\r\n"+
                        "$"+String.valueOf(dbFileName.length())+"\r\n"+dbFileName+"\r\n");
                        clientOutput.flush();
                    }
                }
            }
            
        } catch(IOException e) {
            System.out.print(e.getMessage());
        }
    }
}