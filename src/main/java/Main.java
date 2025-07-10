import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.lang.*;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.HashMap;

import javax.sound.midi.SysexMessage;


public class Main {
    public static void main(String[] args) {
        System.out.println("Logs from your program will appear here!");

        ServerSocket serverSocket = null;
        int port = 6379;
        try {
            serverSocket = new ServerSocket(port);

            serverSocket.setReuseAddress(true);
            
            while(true) {
                Socket clientSocket = serverSocket.accept();
                Thread threads = new Thread(()->processClient(clientSocket, args));
                threads.start();
            }
        } catch(IOException e) {
            System.out.println(e.getMessage());
        }
    }
    public static void processClient(Socket clientSocket,String args[]) {
        HashMap<String,String[]> map = new HashMap<>();
        String fileName = "";
        try {
            BufferedReader clientInput = new BufferedReader(new InputStreamReader(clientSocket.getInputStream()));

            BufferedWriter clientOutput = new BufferedWriter(new OutputStreamWriter(clientSocket.getOutputStream()));

            String content;

            while ((content = clientInput.readLine()) != null) {

                if (content.equalsIgnoreCase("ping")) {
                    clientOutput.write("+PONG\r\n");
                    clientOutput.flush();
                } else if (content.equalsIgnoreCase("echo")) {

                    String numBytes = clientInput.readLine();

                    clientOutput.write(numBytes + "\r\n" + clientInput.readLine() + "\r\n");

                    clientOutput.flush();
                } else if (content.equalsIgnoreCase("set")) {
                    long curTime = System.currentTimeMillis();
                    clientInput.readLine();
                    String key = clientInput.readLine();
                    clientInput.readLine();
                    String value = clientInput.readLine();
                    clientOutput.write("+OK\r\n");
                    clientOutput.flush();

                    boolean expirySet = clientInput.readLine() != null;

                    if (expirySet && clientInput.readLine().equalsIgnoreCase("px")) {
                        clientInput.readLine();
                        map.put(key, new String[] { value, String.valueOf(curTime), clientInput.readLine() });
                        System.out.println(map.get(key));
                    } else {
                        map.put(key, new String[] { value, "", "" });

                    }
                } else if (content.equalsIgnoreCase("get")) {
                    long curTime = System.currentTimeMillis();
                    clientInput.readLine();
                    String key = clientInput.readLine();
                    System.out.println(key);
                    if (!map.containsKey(key)) {
                        clientOutput.write("$-1\r\n");
                        clientOutput.flush();
                    } else {
                        String[] valueRecord = map.get(key);
                        System.out.print(valueRecord[0]);
                        if (valueRecord[1].equals(""))
                            clientOutput.write("$" + valueRecord[0].length() + "\r\n" + valueRecord[0] + "\r\n");
                        else {
                            long expiryTime = curTime - Long.valueOf(valueRecord[1]);
                            if (expiryTime > Long.valueOf(valueRecord[2])) {
                                clientOutput.write("$-1\r\n");
                            } else {
                                clientOutput.write("$" + valueRecord[0].length() + "\r\n" + valueRecord[0] + "\r\n");
                            }
                        }
                        clientOutput.flush();
                    }
                } else if (content.equalsIgnoreCase("config")) {
                    String dirName = args[1];
                    String dbFileName = args[3];
                    fileName = dirName + "/" + dbFileName;
                    clientInput.readLine();
                    clientInput.readLine();
                    clientInput.readLine();
                    String command = clientInput.readLine();
                    if (command.equals("dir")) {
                        clientOutput.write("*2\r\n$3\r\ndir\r\n" +
                                "$" + String.valueOf(dirName.length()) + "\r\n" + dirName + "\r\n");
                        clientOutput.flush();
                    } else if (command.equals("dbfilename")) {
                        clientOutput.write("*2\r\n$10\r\ndbfilename\r\n" +
                                "$" + String.valueOf(dbFileName.length()) + "\r\n" + dbFileName + "\r\n");
                        clientOutput.flush();
                    }
                } else if (content.equalsIgnoreCase("keys")) {
                    if(fileName.isEmpty()) {
                        fileName = args[1] + "/" + args[3];
                    }
                    File file = new File(fileName);
                    System.out.println(fileName);
                    clientInput.readLine();
                    
                    if(file.exists()) {
                    
                        FileInputStream fis = new FileInputStream(fileName);
                    
                        String result = "";
                        int count = 0;
                        String curWord = "";
                        int b;
                        while((b = fis.read()) != -1) {
                            if(b >= 32 && b <= 126) {
                                curWord += (char)b;
                            }
                            else {
                                if(curWord.length()>0) {
                                    System.out.println(curWord);
                                    count++;
                                
                                }
                            }
                        }

                        while((words = fileReader.readLine()) != null) {
                            result += "$" + String.valueOf(words.length()) + "\r\n" + words + "\r\n";
                            count++;
                        }
                        result = "*" + String.valueOf(count) + "\r\n"+result;
                        clientOutput.write(result);
                        clientOutput.flush();
                    }
                    else {
                        System.out.println("No such file exists");
                    }
                }
            }
        } catch(IOException e) {
            System.out.println(e.getMessage());
        }
    }
}