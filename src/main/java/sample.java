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

class sample {
    public static void main(String args[]) {
        System.out.println("Logs from your program will appear here");

        ServerSocket serverSocket = null;

        int port = 6379;

        try {
            serverSocket = new ServerSocket(port);

            serverSocket.setReuseAddress(true);

            while(true) {
                Socket clientSocket = serverSocket.accept();

            }
        } catch(IOException e) {
            System.out.print(e.getMessage());
        }
    }
}