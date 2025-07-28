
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
import java.util.SortedMap;
import java.util.TreeMap;

public class Main {
    static int offset = 0;
    static boolean handshakeComplete = false;
    static boolean previousWrite = false;
    //static boolean encounteredMulti = false;
    static HashMap<String,ArrayList<String>> listMap = new HashMap<>();
    static Object lock1 = new Object();
    static Object lock2 = new Object();
    static Object streamLock = new Object();
    static Object lockNew = new Object();
    static List<Integer> list = Collections.synchronizedList(new ArrayList<>());
    static List<Socket> clientPriority = new ArrayList<>();
    static long streamTime = 0;
    static int seqNum = 0;
    static HashMap<String,TreeMap<String,ArrayList<String[]>>> streams = new HashMap<>();
    static HashMap<Long,Integer> idWithSeq = new HashMap<>();
    static List<String> newlyAdded =  Collections.synchronizedList(new ArrayList<>());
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
                    Thread handleMaster = new Thread(() -> processClient(masterSocket,masterInput,map, new ArrayList<>(), args, "slave"));
                    handleMaster.start();

                }
                while (true) {
                    Socket clientSocket = serverSocket.accept();
                    BufferedReader br = new BufferedReader(new InputStreamReader(clientSocket.getInputStream()));
                    Thread threads = new Thread(() -> processClient(clientSocket,br,map,new ArrayList<>(), args,"slave"));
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
                while (true) {
                    Socket clientSocket = serverSocket.accept();
                    BufferedReader clientInput = new BufferedReader(new InputStreamReader(clientSocket.getInputStream()));
                    
                    Thread threads = new Thread(() -> processClient(clientSocket,clientInput,map,replicaOutputStreams, args, "master"));
                    threads.start();
                }
                
            }
        } catch(IOException e) {
            System.out.println(e.getMessage());
        }
    }
    public static void processClient(Socket clientSocket, BufferedReader clientInput, HashMap<String,String[]> map, ArrayList<OutputStream> replicaOutputStreams, String[] args, String serverRole) {

        HashMap<String,String[]> rdbMap = new HashMap<>();
        boolean encounteredMulti = false;
        
        try {

            BufferedWriter clientOutput = new BufferedWriter(new OutputStreamWriter(clientSocket.getOutputStream()));

            String content;
            ArrayList<String[]> bufferedCommands = new ArrayList<>();
        
            while ((content = clientInput.readLine()) != null) {
                System.out.println(content);
                int commandParams = -1;

                String[] params = new String[1];
                if (content.charAt(0) == '*') {
                    
                    System.out.println("This is a RESP ARRAY ....");
                    
                    commandParams = Integer.valueOf(content.substring(1));

                    params = new String[commandParams];
                    if(serverRole.equals("slave") && handshakeComplete) {
                        offset += content.length()+2;
                    }
                    for (int i = 0; i < commandParams; i++) {
                        String commandLength = clientInput.readLine();

                        String curStr = clientInput.readLine();
                        if(serverRole.equals("slave") && handshakeComplete) {
                            offset += commandLength.length()+curStr.length()+4;
                        }
                        params[i] = curStr;
                    }
                    
                    if(params[0].equalsIgnoreCase("multi")) {
                        encounteredMulti = true;
                        clientOutput.write("+OK\r\n");
                        clientOutput.flush();
                    } else if(params[0].equalsIgnoreCase("exec")) {
                        String result = "";
                        if(encounteredMulti) {
                            int respArraySize = bufferedCommands.size();
                            result += "*"+String.valueOf(bufferedCommands.size())+"\r\n";
                            System.out.println(respArraySize+" first");
                            while(bufferedCommands.size() > 0) {
                                //System.out.println(result);
                                String[] curCommand = bufferedCommands.remove(0);
                                System.out.println(curCommand[0]);
                                String returnStr = executeCommand(clientSocket, clientOutput, map, curCommand, rdbMap, replicaOutputStreams, args, serverRole,false);
                                System.out.println(returnStr);
                                result += returnStr;
                            }
                            System.out.println(respArraySize+" second");
                            System.out.println(result);
                            clientOutput.write(result);
                        }  else {
                            clientOutput.write("-ERR EXEC without MULTI\r\n");
                        }
                        clientOutput.flush();
                        encounteredMulti = false;
                    } else if (params[0].equalsIgnoreCase("discard")) {
                        if(encounteredMulti) {
                            clientOutput.write("+OK\r\n");
                            encounteredMulti = false;
                        }
                        else {
                            clientOutput.write("-ERR DISCARD without MULTI\r\n");
                        }
                        clientOutput.flush();
                    } else if (encounteredMulti) {
                        bufferedCommands.add(params);
                        System.out.println(params[0]);
                        clientOutput.write("+QUEUED\r\n");
                        clientOutput.flush();
                    } else if (params[0].equalsIgnoreCase("rpush")) {
                        ArrayList<String> appendList;
                        synchronized (lock2) {
                            appendList = listMap.getOrDefault(params[1], new ArrayList<>());
                            for (int i = 2; i < params.length; i++) {
                                appendList.add(params[i]);
                            }
                            listMap.put(params[1], appendList);
                        }
                        clientOutput.write(":"+appendList.size()+"\r\n");
                        clientOutput.flush();
                    } else if (params[0].equalsIgnoreCase("lrange")) {
                        int startRange = Integer.valueOf(params[2]);
                        int endRange = Integer.valueOf(params[3]);
                        
                        if(!listMap.containsKey(params[1])) {
                            clientOutput.write("*0\r\n");
                            clientOutput.flush();
                        }
                        else if (listMap.get(params[1]).size()<=startRange) {
                            clientOutput.write("*0\r\n");
                            clientOutput.flush();
                        }
                        else {
                            ArrayList<String> appendList = listMap.get(params[1]);
                            if(startRange < 0) {
                                startRange = appendList.size() + startRange;
                            }
                            if (endRange < 0) {
                                endRange = appendList.size() + endRange;
                            }
                            if (appendList.size() <= startRange || startRange > endRange) {
                                clientOutput.write("*0\r\n");
                            } else {
                                endRange = Math.min(endRange, appendList.size() - 1);
                                startRange = Math.max(startRange,0);
                                endRange = Math.max(endRange,0);
                                String result = "*" + (endRange - startRange + 1) + "\r\n";

                                for (int i = startRange; i <= endRange; i++) {
                                    result += "$" + appendList.get(i).length() + "\r\n" + appendList.get(i) + "\r\n";
                                }
                                clientOutput.write(result);
                            }
                            clientOutput.flush();
                        }
                    } else if (params[0].equalsIgnoreCase("lpush")) {
                        ArrayList<String> appendList;
                        synchronized (lock2) {

                            appendList = listMap.getOrDefault(params[1], new ArrayList<>());
                            for (int i = 2; i < params.length; i++) {
                                appendList.add(0, params[i]);
                            }
                            listMap.put(params[1], appendList);
                        }
                        clientOutput.write(":"+appendList.size()+"\r\n");
                        clientOutput.flush();
                    } else if (params[0].equalsIgnoreCase("llen")) {
                        if(listMap.containsKey(params[1]))
                            clientOutput.write(":"+listMap.get(params[1]).size()+"\r\n");
                        else
                            clientOutput.write(":0\r\n");
                        clientOutput.flush();
                    } else if (params[0].equalsIgnoreCase("lpop")) {
                        if(!listMap.containsKey(params[1]))
                            clientOutput.write("$-1\r\n");
                        else {
                            ArrayList<String> appendList = listMap.get(params[1]);
                            
                            if(params.length == 3) {
                                String result = "*"+Integer.valueOf(params[2])+"\r\n";
                                for(int i = 0;i<Integer.valueOf(params[2]);i++) {
                                    String removedString = appendList.remove(0);
                                    result += "$" + removedString.length() + "\r\n" + removedString + "\r\n";
                                }
                                clientOutput.write(result);
                            }
                            else {
                                String removedString = appendList.remove(0);
                                clientOutput.write("$" + removedString.length() + "\r\n" + removedString + "\r\n");
                            }
                            clientOutput.flush();
                        }
                        clientOutput.flush();
                    }  else if (params[0].equalsIgnoreCase("blpop")) {
                        synchronized (lock1) {
                            clientPriority.add(clientSocket);
                        
                        }
                        long timeout = (long)(Double.valueOf(params[2])*1000);
                        long curTime = System.currentTimeMillis();
                        
                        if(timeout==0) {
                            String result;
                            synchronized (lock2) {
                                while (!listMap.containsKey(params[1])) {

                                }
                                System.out.println("outside");
                                ArrayList<String> list = listMap.get(params[1]);
                                if (clientSocket == clientPriority.get(0)) {
                                    result = "*2\r\n" + "$" + params[1].length() + "\r\n" + params[1] + "\r\n" + "$" + list.get(0).length()
                                            + "\r\n" + list.get(0) + "\r\n";
                                    clientOutput.write(result);
                                    clientOutput.flush();
                                }
                            }
                        }
                        else {
                            while (System.currentTimeMillis() - curTime <= timeout) {

                            }

                            ArrayList<String> list = listMap.getOrDefault(params[1], new ArrayList<>());
                            if (list.isEmpty()) {
                                clientOutput.write("$-1\r\n");
                            } else {
                                String result = "*2\r\n" + "$" + params[1].length() + "\r\n" + params[1] + "\r\n" + "$" + list.get(0).length()
                                        + "\r\n" + list.get(0) + "\r\n";
                                clientOutput.write(result);
                            }
                            clientOutput.flush();
                        }
                        
                    } else if (params[0].equalsIgnoreCase("type")) {
                        if(map.containsKey(params[1])) {
                            clientOutput.write("+string\r\n");
                        } else if(streams.containsKey(params[1])) {
                            clientOutput.write("+stream\r\n");
                        }
                        else {
                            clientOutput.write("+none\r\n");
                        }
                        clientOutput.flush();
                    } else if (params[0].equalsIgnoreCase("xadd")) {
                        String strId = params[2].substring(0,params[2].length()-1);
                        long curTime = System.currentTimeMillis();
                        System.out.println(curTime+" start in xadd");
                        synchronized (streamLock) {
                            if (params[2].equals("*")) {
                                String strCurTime = String.valueOf(curTime);
                                clientOutput.write("$" + (strCurTime.length() + 2) + "\r\n" + strCurTime + "-0\r\n");
                                clientOutput.flush();
                            } else if (params[2].split("-")[1].equals("*")) {
                                int seqNum = -1;

                                long idMillis = Long.valueOf(params[2].split("-")[0]);
                                if (!idWithSeq.containsKey(idMillis)) {
                                    seqNum = 0;
                                    if (idMillis == 0) {
                                        seqNum++;
                                    }
                                    idWithSeq.put(idMillis, seqNum);
                                } else {
                                    seqNum = idWithSeq.get(idMillis);
                                    seqNum++;
                                    idWithSeq.put(idMillis, seqNum);

                                }
                                clientOutput.write("$" + (strId.length() + String.valueOf(seqNum).length()) + "\r\n"
                                        + strId + seqNum + "\r\n");
                                clientOutput.flush();
                            } else {
                                long idMillis = Long.valueOf(params[2].split("-")[0]);
                                int idSeqNum = Integer.valueOf(params[2].split("-")[1]);
                                if (idMillis == 0 && idSeqNum == 0) {
                                    clientOutput.write("-ERR The ID specified in XADD must be greater than 0-0\r\n");
                                } else if (idMillis < streamTime || (idMillis == streamTime && seqNum >= idSeqNum)) {
                                    clientOutput.write("-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n");
                                } else {
                                    streamTime = idMillis;
                                    seqNum = idSeqNum;
                                    TreeMap<String, ArrayList<String[]>> entries = streams.getOrDefault(params[1], new TreeMap<>());
                                    ArrayList<String[]> fields = entries.getOrDefault(params[2], new ArrayList<>());
                                    fields.add(new String[]{params[3], params[4]});
                                    entries.put(params[2], fields);
                                    streams.put(params[1], entries);
                                    System.out.println();
                                    clientOutput.write("$" + params[2].length() + "\r\n" + params[2] + "\r\n");
                                }
                                clientOutput.flush();
                            }
                        }
                        synchronized (lockNew) {
                            newlyAdded.add(params[2]);
                            System.out.println(newlyAdded.size()+" inside"+" "+System.currentTimeMillis());
                        }
                    } else if (params[0].equalsIgnoreCase("xrange")) {
                        String result = "";
                       
                        synchronized (streamLock) {
                            
                           
                                TreeMap<String, ArrayList<String[]>> treeMap = streams.get(params[1]);
                                String start = params[2];
                                String end = params[3];
                                System.out.println(treeMap.size());
                                if (start.equals("-")) {
                                    start = treeMap.firstKey();
                                }
                                if (end.equals("+")) {
                                    end = treeMap.lastKey();
                                }
                                SortedMap<String, ArrayList<String[]>> sortedMap = treeMap.subMap(start, true, end, true);
                                result = "*" + sortedMap.size() + "\r\n";
                                for (String key : sortedMap.keySet()) {
                                    result += "*2\r\n" + "$" + key.length() + "\r\n" + key + "\r\n";
                                    ArrayList<String[]> keyPairs = sortedMap.get(key);
                                    System.out.println("keyPairs " + keyPairs.size());
                                    result += "*" + keyPairs.size() * 2 + "\r\n";
                                    for (String[] pairs : keyPairs) {
                                        result += "$" + pairs[0].length() + "\r\n" + pairs[0] + "\r\n$" + pairs[1].length() + "\r\n" + pairs[1] + "\r\n";
                                    }
                                }
                            
                            
                        }
                        
                        clientOutput.write(result);
                        clientOutput.flush();
                    } else if (params[0].equalsIgnoreCase("xread")) {
                        int streamCount = (params.length - 2) / 2;
                        String result = "*" + streamCount + "\r\n";
                        long curTime = System.currentTimeMillis();
                        int currentSize = 0;
                        synchronized (lockNew) {
                            currentSize = newlyAdded.size();
                        }
                        boolean foundKey = false;
                        
                        System.out.println(System.currentTimeMillis() + " start in xread");
                        if (params[1].equalsIgnoreCase("block")) {

                            
                            System.out.println(currentSize);
                            long timeOut = Long.valueOf(params[2]);
                            if(timeOut>0) {
                                while (System.currentTimeMillis() - curTime <= timeOut) {

                                }
                            }
                            else {
                                while(true) {
                                    int newSize = 0;
                                    synchronized (lockNew) {
                                        newSize = newlyAdded.size();
                                    }
                                    if(newSize>currentSize) {
                                        break;
                                    }
                                }
                            }
                            synchronized (streamLock) {

                                System.out.println(System.currentTimeMillis() + " outside d");
                                synchronized (lockNew) {
                                    int newSize = newlyAdded.size();
                                    System.out.println(newSize + " " + currentSize);
                                    if (newSize > currentSize) {
                                        System.out.println("inside the test");
                                        foundKey = true;
                                        result = "*1\r\n*2\r\n$" + params[4].length() + "\r\n" + params[4] + "\r\n*1\r\n*2\r\n"
                                                + "$" + newlyAdded.get(newlyAdded.size() - 1).length() + "\r\n" + newlyAdded.get(newlyAdded.size() - 1) + "\r\n";
                                        TreeMap<String, ArrayList<String[]>> treeMap = streams.get(params[4]);
                                        ArrayList<String[]> keyPairs = treeMap.get(newlyAdded.get(newlyAdded.size() - 1));
                                        result += "*" + (keyPairs.size() * 2) + "\r\n";
                                        for (String[] pairs : keyPairs) {
                                            result += "$" + pairs[0].length() + "\r\n" + pairs[0] + "\r\n$" + pairs[1].length() + "\r\n" + pairs[1] + "\r\n";
                                        }
                                        clientOutput.write(result);
                                    }

                                }
                                if (!foundKey) {
                                    clientOutput.write("$-1\r\n");
                                }

                                clientOutput.flush();

                            }
                        } else {
                            for (int i = 0; i < streamCount; i++) {
                                TreeMap<String, ArrayList<String[]>> treeMap = streams.get(params[2 + i]);
                                String end = treeMap.lastKey();
                                SortedMap<String, ArrayList<String[]>> sortedMap = treeMap.subMap(params[2 + i + streamCount], false, end, true);
                                result += "*2\r\n$" + params[2 + i].length() + "\r\n" + params[2 + i] + "\r\n" + "*1\r\n";
                                int arrSize = sortedMap.size() * 2;
                                result += "*" + arrSize + "\r\n";
                                for (String key : sortedMap.keySet()) {
                                    result += "$" + key.length() + "\r\n" + key + "\r\n";
                                    ArrayList<String[]> keyPairs = sortedMap.get(key);
                                    result += "*" + (keyPairs.size() * 2) + "\r\n";
                                    for (String[] pairs : keyPairs) {
                                        result += "$" + pairs[0].length() + "\r\n" + pairs[0] + "\r\n$" + pairs[1].length() + "\r\n" + pairs[1] + "\r\n";
                                    }
                                }
                            }
                            clientOutput.write(result);
                            clientOutput.flush();
                        }

                    }
                    else {
                        executeCommand(clientSocket, clientOutput, map, params, rdbMap, replicaOutputStreams, args, serverRole, true);
                    }
                }
                handshakeComplete = true;
            }
            
            
        } catch(Exception e) {
            System.out.println(e.getMessage());
            e.printStackTrace();
        }
    }

    public static String executeCommand(Socket clientSocket,BufferedWriter clientOutput, HashMap<String,String[]> map,String[] params,HashMap<String, String[]> rdbMap, ArrayList<OutputStream> replicaOutputStreams, String[] args, String serverRole, boolean write) {
        String fileName = "";
        if(args.length>3 && args[0].equals("--dir") && args[2].equals("--dbfilename")) {
            fileName = args[1]+"/"+args[3];
            System.out.println(fileName);
        }
        try {
            if (params[0].equalsIgnoreCase("ping")) {
                String response = "+PONG\r\n";
                if (serverRole.equals("master") && write) {
                    clientOutput.write(response);
                    clientOutput.flush();
                    return response;
                }

            } else if (params[0].equalsIgnoreCase("echo") ) {

                String response = "$" + String.valueOf(params[1].length()) + "\r\n" + params[1] + "\r\n";
                if (write) {
                    clientOutput.write("$" + String.valueOf(params[1].length()) + "\r\n" + params[1] + "\r\n");
                    clientOutput.flush();
                }
                return response;

            } else if (params[0].equalsIgnoreCase("set") ) {
                long curTime = System.currentTimeMillis();

                String key = params[1];
                String value = params[2];

                System.out.println(key+" "+value);
                if (params.length > 3) {
                    map.put(key, new String[]{value, String.valueOf(curTime), params[params.length - 1]});
                } else {
                    System.out.println("Inserting");
                    map.put(key, new String[]{value, "", ""});
                }
                if (serverRole.equals("master")) {
                    list = new ArrayList<>();
                    previousWrite = true;
                    for (OutputStream replicaStreams : replicaOutputStreams) {
                        BufferedWriter br = new BufferedWriter(new OutputStreamWriter(replicaStreams));
                        br.write(("*3\r\n$3\r\nSET\r\n$" + String.valueOf(key.length())
                                + "\r\n" + key + "\r\n$" + String.valueOf(value.length()) + "\r\n" + value + "\r\n"));
                        br.flush();

                    }
                    if (write) {
                        clientOutput.write("+OK\r\n");
                        clientOutput.flush();
                    }
                    return "+OK\r\n";
                }

            } else if (params[0].equalsIgnoreCase("get")) {
                long curTime = System.currentTimeMillis();
                String key = params[1];
                String response = "";
                System.out.println(fileName+" inside");
                if (!fileName.isEmpty()) {
                    File file = new File(fileName);
                    long totalBits = file.length();
                    FileInputStream fis = new FileInputStream(file);
                    int bit;
                    int count = 0;
                    String curWord = "";
                    int wordCount = 0;
                    String keyString = "";
                    boolean valid = false;
                    long expiryTime = -1;
                    while ((bit = fis.read()) != -1) {
                        if (count >= 45 && count <= totalBits - 9) {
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
                                        rdbMap.put(keyString, record);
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
                                }
                            } else {
                                valid = true;
                                curWord += (char) bit;
                            }
                        }
                        count++;
                    }
                    String[] retrievedRecord = rdbMap.get(key);

                    if (retrievedRecord[1].isEmpty()) {
                        if(write)
                            clientOutput.write(
                                "$" + retrievedRecord[0].length() + "\r\n" + retrievedRecord[0] + "\r\n");
                        response = "$" + retrievedRecord[0].length() + "\r\n" + retrievedRecord[0] + "\r\n";
                    } else {
                        long curGetTime = System.currentTimeMillis();
                        long curExpiryTime = Long.valueOf(retrievedRecord[1]);
                        if (curGetTime <= curExpiryTime) {
                            if(write)
                                clientOutput.write(
                                    "$" + retrievedRecord[0].length() + "\r\n" + retrievedRecord[0] + "\r\n");
                            response = "$" + retrievedRecord[0].length() + "\r\n" + retrievedRecord[0] + "\r\n";
                        } else {
                            if(write)
                                clientOutput.write("$-1\r\n");
                            response = "$-1\r\n";
                        }
                    }
                    clientOutput.flush();
                } else if (!map.containsKey(key)) {
                    if(write) {
                        clientOutput.write("$-1\r\n");
                        clientOutput.flush();
                    }
                    response = "$-1\r\n";
                } else {
                    String[] valueRecord = map.get(key);
                    if (valueRecord[1].equals("") ) {
                        if(write)
                            clientOutput.write("$" + valueRecord[0].length() + "\r\n" + valueRecord[0] + "\r\n");
                        response = "$" + valueRecord[0].length() + "\r\n" + valueRecord[0] + "\r\n";
                    } else {
                        long expiryTime = curTime - Long.valueOf(valueRecord[1]);
                        if (expiryTime > Long.valueOf(valueRecord[2])) {
                            if(write)
                                clientOutput.write("$-1\r\n");
                            response = "$-1\r\n";
                        } else {
                            if(write)
                                clientOutput.write("$" + valueRecord[0].length() + "\r\n" + valueRecord[0] + "\r\n");
                            response = "$" + valueRecord[0].length() + "\r\n" + valueRecord[0] + "\r\n";
                        }
                    }
                    System.out.println(response);
                    clientOutput.flush();
                }
                return response;
            } else if (params[0].equalsIgnoreCase("config")) {

                String dirName = args[1];
                String dbFileName = args[3];
                String response = "";
                String command = params[2];
                if (command.equals("dir")) {
                    if (write) {

                        clientOutput.write("*2\r\n$3\r\ndir\r\n"
                                + "$" + String.valueOf(dirName.length()) + "\r\n" + dirName + "\r\n");
                        clientOutput.flush();
                    }
                    response = "*2\r\n$3\r\ndir\r\n"+"$" + String.valueOf(dirName.length()) + "\r\n" + dirName + "\r\n";
                } else if (command.equals("dbfilename")) {
                    if (write) {
                        clientOutput.write("*2\r\n$10\r\ndbfilename\r\n"
                                + "$" + String.valueOf(dbFileName.length()) + "\r\n" + dbFileName + "\r\n");
                        clientOutput.flush();
                    }
                    response = "*2\r\n$10\r\ndbfilename\r\n"+"$"+String.valueOf(dbFileName.length())+"\r\n"+dbFileName+"\r\n";
                }
                return response;
            } else if (params[0].equalsIgnoreCase("keys")) {
                File file = new File(fileName);
                String result = "";
                if (file.exists()) {
                    long totalBits = file.length();
                    FileInputStream fis = new FileInputStream(file);
                    int bit;
                    int count = 0;
                    String key = "";
                    int wordCount = 0;
                    boolean valid = false;
                    while ((bit = fis.read()) != -1) {
                        if (count >= 47 && (count <= totalBits - 9)) {
                            if ((bit < 65 || bit > 90) && (bit < 97 || bit > 122)) {
                                if (valid) {
                                    wordCount++;
                                    if (wordCount % 2 == 1) {
                                        result += "$" + key.length() + "\r\n" + key + "\r\n";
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
                if (params[1].equalsIgnoreCase("listening-port") && serverRole.equals("master")) {
                    clientOutput.write("+OK\r\n");
                } else if (params[1].equalsIgnoreCase("capa") && serverRole.equals("master")) {
                    clientOutput.write("+OK\r\n");
                } else if (params[1].equalsIgnoreCase("getack") && serverRole.equals("slave")) {
                    clientOutput.write("*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n$" + String.valueOf(offset).length() + "\r\n" + offset + "\r\n");
                } else if (params[1].equalsIgnoreCase("ack") && serverRole.equals("master") && Integer.valueOf(params[2]) > 0) {
                    System.out.println(params[2]+" ack");
                    list.add(1);
                    System.out.println(list.size()+" "+System.currentTimeMillis());
                }
                clientOutput.flush();
            } else if (params[0].equalsIgnoreCase("psync")) {
                clientOutput.write("+FULLRESYNC 8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb 0\r\n");
                clientOutput.flush();
                byte[] contents = HexFormat.of().parseHex(
                        "524544495330303131fa0972656469732d76657205372e322e30fa0a72656469732d62697473c040fa056374696d65c26d08bc65fa08757365642d6d656dc2b0c41000fa08616f662d62617365c000fff06e3bfec0ff5aa2");
                clientSocket.getOutputStream().write(("$" + contents.length + "\r\n").getBytes(StandardCharsets.US_ASCII));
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
                    long timeout = Long.valueOf(params[2]);
                    if (previousWrite) {
                        for (OutputStream replicaStream : replicaOutputStreams) {
                            replicaStream.write("*3\r\n$8\r\nREPLCONF\r\n$6\r\nGETACK\r\n$1\r\n*\r\n".getBytes());
                            replicaStream.flush();
                        }
                    }
                    int acknowledged = 0;
                    System.out.println(list.size()+" list size "+System.currentTimeMillis());
                    int count = 0;
                    while (System.currentTimeMillis() - startTime < timeout) {
                        acknowledged = list.size();
                        if(count<2)
                            System.out.println(acknowledged);
                        count++;
                    }
                    System.out.println(list.size()+" final "+System.currentTimeMillis());
                    previousWrite = false;
                    System.out.println(acknowledged + " acknow");
                    clientOutput.write(":" + acknowledged + "\r\n");
                    clientOutput.flush();

                }

            } else if (params[0].equalsIgnoreCase("incr")) {
                String response = "";
                String key = params[1];
                try {
                    String[] valueRecord = map.getOrDefault(key, new String[]{"0", "", ""});
                    int value = Integer.valueOf(valueRecord[0]);
                    valueRecord[0] = String.valueOf(value + 1);
                    map.put(key, valueRecord);
                    if (write) {
                        clientOutput.write(":" + (value + 1) + "\r\n");
                        clientOutput.flush();
                    }
                    response = ":" + (value + 1) + "\r\n";
                } catch (Exception e) {
                    if (write) {
                        clientOutput.write("-ERR value is not an integer or out of range\r\n");
                        clientOutput.flush();
                    }
                    response = "-ERR value is not an integer or out of range\r\n";
                }
                return response;
            } 
        } catch (Exception e) {
            System.out.println(e.getMessage());
        }
        return "";
    }
}