
import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;

public class Main {
    static int offset = 0;
    static boolean handshakeComplete = false;
    static boolean previousWrite = false;
    static boolean encounteredMulti = false;
    static List<Integer> list = Collections.synchronizedList(new ArrayList<>());
    public static void main(String[] args) {
        System.out.println("Logs from your program will appear here!");
        
        ServerSocket serverSocket = null;
        int port = 6379;
        try {
        
            if (args.length > 3 && args[2].equals("--replicaof")) {
                HashMap<String,String[]> map = new HashMap<>();
                serverSocket = new ServerSocket(Integer.valueOf(args[1]));
                serverSocket.setReuseAddress(true);
                if(args.length==4) {
                    String[] address = args[3].split(" ");
                    String hostAddr = address[0];
                    int portAddr = Integer.valueOf(address[1]);
                  
                    Socket masterSocket = new Socket(hostAddr, portAddr);
                    BufferedReader masterInput = new BufferedReader(new InputStreamReader(masterSocket.getInputStream()));

                    BufferedWriter masterOutput = new BufferedWriter(new OutputStreamWriter(masterSocket.getOutputStream()));

                    masterOutput.write("*1\r\n$4\r\nPING\r\n");
                    masterOutput.flush();

                    String reply = masterInput.readLine();
                    if(reply.equals("+PONG")) {
                        masterOutput.write("*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n$4\r\n"+args[1]+"\r\n");
                        masterOutput.flush();
                        reply = masterInput.readLine();
                    }
                    if(reply.equals("+OK")) {
                        masterOutput.write("*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$6\r\npsync2\r\n");
                        masterOutput.flush();
                        reply = masterInput.readLine();
                    }
                    if(reply.equals("+OK")) {
                        masterOutput.write("*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n");
                        masterOutput.flush();
                        masterInput.readLine();
                    }
                    String curLine = masterInput.readLine();
                    if(curLine.startsWith("$")) {
                        int rdbLength = Integer.valueOf(curLine.substring(1));
                        System.out.println(rdbLength);
                        for(int i = 0;i<rdbLength-1;i++) {
                            masterInput.read();
                        }
                    }
                    Thread handleMaster = new Thread(() -> processClient(masterSocket,masterInput,map, new ArrayList<>(),new ArrayList<>(), args, "slave"));
                    handleMaster.start();

                }
                while (true) {
                    Socket clientSocket = serverSocket.accept();
                    BufferedReader br = new BufferedReader(new InputStreamReader(clientSocket.getInputStream()));
                    Thread threads = new Thread(() -> processClient(clientSocket,br,map,new ArrayList<>(),new ArrayList<>(), args,"slave"));
                    threads.start();
                }
            } else {
               
                
                HashMap<String,String[]> map = new HashMap<>();
                if(args.length > 0 && args[0].equals("--port")) {
                    port = Integer.valueOf(args[1]);
                }
                serverSocket = new ServerSocket(port);
                serverSocket.setReuseAddress(true);
                ArrayList<OutputStream> replicaOutputStreams = new ArrayList<>();
                ArrayList<BufferedReader> replicaInputReaders = new ArrayList<>();
                while (true) {
                    Socket clientSocket = serverSocket.accept();
                    BufferedReader clientInput = new BufferedReader(new InputStreamReader(clientSocket.getInputStream()));
                    replicaInputReaders.add(clientInput);
                    Thread threads = new Thread(() -> processClient(clientSocket,clientInput,map,replicaOutputStreams,replicaInputReaders, args, "master"));
                    threads.start();
                }
                
            }
        } catch(IOException e) {
            System.out.println(e.getMessage());
        }
    }
    public static void processClient(Socket clientSocket, BufferedReader clientInput, HashMap<String,String[]> map, ArrayList<OutputStream> replicaOutputStreams, ArrayList<BufferedReader> replicaInputReaders, String[] args, String serverRole) {
        String fileName = "";

        HashMap<String,String[]> rdbMap = new HashMap<>();

        try {

            BufferedWriter clientOutput = new BufferedWriter(new OutputStreamWriter(clientSocket.getOutputStream()));

            String content;

            while ((content = clientInput.readLine()) != null) {
                System.out.println(content);
                int commandParams = -1;

                String[] params = new String[1];
                if (content.charAt(0) == '*') {
                    
                    System.out.println("hello");
                    commandParams = Integer.valueOf(content.substring(1));

                    params = new String[commandParams];
                    if(serverRole.equals("slave") && handshakeComplete) {
                        offset += content.length()+2;
                    }
                    for (int i = 0; i < commandParams; i++) {
                        String commandLength = clientInput.readLine();
                        System.out.println(commandLength+" line 129");
                        //int stringLength = Integer.valueOf(commandLength.substring(1));

                        String curStr = clientInput.readLine();
                        System.out.println(curStr);
                        if(serverRole.equals("slave") && handshakeComplete) {
                            offset += commandLength.length()+curStr.length()+4;
                        }
                        params[i] = curStr;
                    }
                    System.out.println(offset);
                    System.out.println(params[0]);
                    if (params[0].equalsIgnoreCase("ping")) {
                        if (serverRole.equals("master")) {
                            clientOutput.write("+PONG\r\n");
                            clientOutput.flush();
                        }

                    } else if (params[0].equalsIgnoreCase("echo")) {

                        System.out.println(params[1]);
                        clientOutput.write("$" + String.valueOf(params[1].length()) + "\r\n" + params[1] + "\r\n");
                        clientOutput.flush();

                    } else if (params[0].equalsIgnoreCase("set")) {
                        if(encounteredMulti) {
                            clientOutput.write("+QUEUED\r\n");
                            clientOutput.flush();
                            continue;
                        }
                        long curTime = System.currentTimeMillis();

                        String key = params[1];
                        String value = params[2];
                        System.out.println(key + " " + value);
                        if (serverRole.equals("master")) {

                            for (OutputStream replicaStreams : replicaOutputStreams) {
                                BufferedWriter br = new BufferedWriter(new OutputStreamWriter(replicaStreams));
                                br.write(("*3\r\n$3\r\nSET\r\n$" + String.valueOf(key.length())
                                        + "\r\n" + key + "\r\n$" + String.valueOf(value.length()) + "\r\n" + value + "\r\n"));
                                br.flush();

                            }
                        }

                        if (params.length > 3) {
                            map.put(key, new String[]{value, String.valueOf(curTime), params[params.length - 1]});
                        } else {
                            System.out.println("Inserting");
                            map.put(key, new String[]{value, "", ""});
                        }
                        if (serverRole.equals("master")) {
                            list = new ArrayList<>();
                            previousWrite = true;
                            clientOutput.write("+OK\r\n");
                            clientOutput.flush();
                        }

                    } else if (params[0].equalsIgnoreCase("get")) {
                        long curTime = System.currentTimeMillis();
                        String key = params[1];
                        String rdbFile = "";
                        if (args.length == 4 && !args[0].equals("--port")) {
                            rdbFile = args[1] + "/" + args[3];
                        }
                        if (!rdbFile.isEmpty()) {
                            File file = new File(rdbFile);
                            long totalBits = file.length();
                            FileInputStream fis = new FileInputStream(file);
                            int bit;
                            String result = "";
                            int count = 0;
                            String curWord = "";
                            int wordCount = 0;
                            String keyString = "";
                            boolean valid = false;
                            long expiryTime = -1;
                            while ((bit = fis.read()) != -1) {
                                if (count >= 45 && count <= totalBits - 9) {
                                    char c = (char) bit;
                                    if ((bit < 65 || bit > 90) && (bit < 97 || bit > 122)) {
                                        if (valid) {
                                            wordCount++;
                                            if (wordCount % 2 == 1) {
                                                keyString = curWord;
                                            } else {
                                                String[] record = new String[2];
                                                record[0] = curWord;
                                                if (expiryTime != -1) {
                                                    record[1] = String.valueOf(expiryTime);
                                                } else {
                                                    record[1] = "";
                                                }
                                                expiryTime = -1;
                                                System.out.println("record " + record[1]);
                                                rdbMap.put(keyString, record);
                                                System.out.println("Inserting " + " " + keyString + " " + record[1]);
                                            }
                                            curWord = "";
                                        }
                                        valid = false;
                                        if (bit == 252) {
                                            int[] buffer = new int[8];
                                            for (int i = 0; i < 8; i++) {
                                                buffer[i] = fis.read();
                                                count++;
                                            }
                                            long value = 0;
                                            for (int i = buffer.length - 1; i >= 0; i--) {
                                                value = (value << 8) | (buffer[i] & 0xFF);
                                            }
                                            expiryTime = value;
                                            System.out.println(value + " " + count);
                                        }
                                    } else {
                                        valid = true;
                                        curWord += (char) bit;
                                    }
                                }
                                count++;
                            }
                            System.out.println(key);
                            String[] retrievedRecord = rdbMap.get(key);

                            if (retrievedRecord[1].isEmpty()) {
                                clientOutput.write(
                                        "$" + retrievedRecord[0].length() + "\r\n" + retrievedRecord[0] + "\r\n");
                            } else {
                                long curGetTime = System.currentTimeMillis();
                                long curExpiryTime = Long.valueOf(retrievedRecord[1]);
                                System.out.println(curGetTime + " " + curExpiryTime + " " + key);
                                if (curGetTime <= curExpiryTime) {
                                    clientOutput.write(
                                            "$" + retrievedRecord[0].length() + "\r\n" + retrievedRecord[0] + "\r\n");
                                } else {
                                    clientOutput.write("$-1\r\n");
                                }
                            }
                            clientOutput.flush();
                        } else if (!map.containsKey(key)) {
                            System.out.println(key);
                            clientOutput.write("$-1\r\n");
                            System.out.println("sorry");
                            clientOutput.flush();
                        } else {
                            String[] valueRecord = map.get(key);
                            System.out.print(valueRecord[0]);
                            if (valueRecord[1].equals("")) {
                                clientOutput.write("$" + valueRecord[0].length() + "\r\n" + valueRecord[0] + "\r\n");
                            } else {
                                long expiryTime = curTime - Long.valueOf(valueRecord[1]);
                                if (expiryTime > Long.valueOf(valueRecord[2])) {
                                    clientOutput.write("$-1\r\n");
                                } else {
                                    clientOutput.write("$" + valueRecord[0].length() + "\r\n" + valueRecord[0] + "\r\n");
                                }
                            }
                            clientOutput.flush();
                        }
                    } else if (params[0].equalsIgnoreCase("config")) {

                        String dirName = args[1];
                        String dbFileName = args[3];

                        String command = params[2];
                        if (command.equals("dir")) {
                            clientOutput.write("*2\r\n$3\r\ndir\r\n"
                                    + "$" + String.valueOf(dirName.length()) + "\r\n" + dirName + "\r\n");
                            clientOutput.flush();
                        } else if (command.equals("dbfilename")) {
                            clientOutput.write("*2\r\n$10\r\ndbfilename\r\n"
                                    + "$" + String.valueOf(dbFileName.length()) + "\r\n" + dbFileName + "\r\n");
                            clientOutput.flush();
                        }
                    } else if (params[0].equalsIgnoreCase("keys")) {
                        if (fileName.isEmpty()) {
                            fileName = args[1] + "/" + args[3];
                        }
                        File file = new File(fileName);
                        System.out.println(fileName);

                        String result = "";
                        if (file.exists()) {
                            System.out.println("hello");
                            long totalBits = file.length();
                            System.out.println(totalBits);
                            FileInputStream fis = new FileInputStream(file);
                            int bit;
                            int count = 0;
                            String key = "";
                            int wordCount = 0;
                            boolean valid = false;
                            while ((bit = fis.read()) != -1) {
                                if (count >= 47 && (count <= totalBits - 9)) {
                                    char c = (char) bit;
                                    if ((bit < 65 || bit > 90) && (bit < 97 || bit > 122)) {
                                        if (valid) {
                                            wordCount++;
                                            if (wordCount % 2 == 1) {
                                                result += "$" + key.length() + "\r\n" + key + "\r\n";
                                                System.out.println(key);
                                            }
                                            key = "";
                                        }
                                        valid = false;
                                    } else {
                                        valid = true;
                                        key += (char) bit;
                                    }
                                }
                                count++;
                            }
                            System.out.println(result);
                            clientOutput.write(
                                    "*" + String.valueOf(wordCount / 2) + "\r\n" + result);
                            clientOutput.flush();
                        } else {
                            System.out.println("No such file exists");
                        }
                    } else if (params[0].equalsIgnoreCase("info")) {
                        if (params[1].equals("replication")) {
                            clientOutput.write("$" + String.valueOf(83 + serverRole.length()) + "\r\n" + "master_replid:8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb" + "\r\n" + "master_repl_offset:0" + "\r\n" + "role:" + serverRole + "\r\n");
                            clientOutput.flush();
                        }
                    } else if (params[0].equalsIgnoreCase("replconf")) {
                        if(params[1].equalsIgnoreCase("listening-port") && serverRole.equals("master")) {
                            clientOutput.write("+OK\r\n");
                        }
                        else if (params[1].equalsIgnoreCase("capa") && serverRole.equals("master")) {
                            clientOutput.write("+OK\r\n");
                        }
                        else if (params[1].equalsIgnoreCase("getack") && serverRole.equals("slave")) {
                            clientOutput.write("*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n$"+String.valueOf(offset).length()+"\r\n"+offset+"\r\n");
                        }
                        else if (params[1].equalsIgnoreCase("ack") && serverRole.equals("master") && Integer.valueOf(params[2])>0) {
                            list.add(1);
                        }
                        clientOutput.flush();
                    } else if (params[0].equalsIgnoreCase("psync")) {
                        clientOutput.write("+FULLRESYNC 8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb 0\r\n");
                        clientOutput.flush();
                        byte[] contents = HexFormat.of().parseHex(
                                "524544495330303131fa0972656469732d76657205372e322e30fa0a72656469732d62697473c040fa056374696d65c26d08bc65fa08757365642d6d656dc2b0c41000fa08616f662d62617365c000fff06e3bfec0ff5aa2");
                        clientSocket.getOutputStream().write(("$" + contents.length + "\r\n").getBytes(StandardCharsets.US_ASCII));
                        for(int i = 0;i<contents.length;i++) {
            System.out.print("["+contents[i]+" "+i+"] ");
        }
                        clientSocket.getOutputStream().write(contents);
                        clientSocket.getOutputStream().flush();
                        list.add(1);
                        replicaOutputStreams.add(clientSocket.getOutputStream());
                        
                    } else if (params[0].equalsIgnoreCase("wait")) {
                        if (Integer.valueOf(params[1]) == 0) {
                            clientOutput.write(":0\r\n");
                            clientOutput.flush();
                        } else {
                            long startTime = System.currentTimeMillis();
                            long timeout = Integer.valueOf(params[2]);
                            System.out.println(timeout);
                            //System.out.println(curTime+" Time");
                            if (previousWrite) {
                                for (OutputStream replicaStream : replicaOutputStreams) {
                                    replicaStream.write("*3\r\n$8\r\nREPLCONF\r\n$6\r\nGETACK\r\n$1\r\n*\r\n".getBytes());
                                    replicaStream.flush();
                                    System.out.println(System.currentTimeMillis());
                                }
                            }
                            int acknowledged = 0;
                            while (System.currentTimeMillis() - startTime < timeout) {
                                acknowledged = list.size();
                            }
                            previousWrite = false;
                            System.out.println(acknowledged + " acknow");
                            clientOutput.write(":" + acknowledged + "\r\n");
                            clientOutput.flush();

                        }
                        
                    } else if (params[0].equalsIgnoreCase("incr")) {
                        if(encounteredMulti) {
                            clientOutput.write("+QUEUED\r\n");
                            clientOutput.flush();
                            continue;
                        }
                        String key = params[1];
                        try {
                            String[] valueRecord = map.getOrDefault(key, new String[]{"0", "", ""});
                            int value = Integer.valueOf(valueRecord[0]);
                            valueRecord[0] = String.valueOf(value + 1);
                            map.put(key, valueRecord);
                            clientOutput.write(":" + (value + 1) + "\r\n");
                            clientOutput.flush();
                        } catch (Exception e) {
                            clientOutput.write("-ERR value is not an integer or out of range\r\n");
                            clientOutput.flush();
                        }
                    } else if(params[0].equalsIgnoreCase("multi")) {
                        encounteredMulti = true;
                        clientOutput.write("+OK\r\n");
                        clientOutput.flush();
                    } else if(params[0].equalsIgnoreCase("exec")) {
                        if(encounteredMulti) {
                            clientOutput.write("*0\r\n");
                        }  else {
                            clientOutput.write("-ERR EXEC without MULTI\r\n");
                        }
                        clientOutput.flush();
                        encounteredMulti = false;
                    }
                }
                handshakeComplete = true;
            }
            
            
        } catch(Exception e) {
            System.out.println(e.getMessage());
            e.printStackTrace();
        }
    }
}