package src;

// DO NOT EDIT starts
// This gives the interface that your code must implement.
// These descriptions are intended to help you understand how the interface
// will be used. See the RFC for how the protocol works.

import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

interface NodeInterface {

    /* These methods configure your node.
     * They must both be called once after the node has been created but
     * before it is used. */

    // Set the name of the node.
    public void setNodeName(String nodeName) throws Exception;

    // Open a UDP port for sending and receiving messages.
    public void openPort(int portNumber) throws Exception;


    /*
     * These methods query and change how the network is used.
     */

    // Handle all incoming messages.
    // If you wait for more than delay miliseconds and
    // there are no new incoming messages return.
    // If delay is zero then wait for an unlimited amount of time.
    public void handleIncomingMessages(int delay) throws Exception;

    // Determines if a node can be contacted and is responding correctly.
    // Handles any messages that have arrived.
    public boolean isActive(String nodeName) throws Exception;

    // You need to keep a stack of nodes that are used to relay messages.
    // The base of the stack is the first node to be used as a relay.
    // The first node must relay to the second node and so on.

    // Adds a node name to a stack of nodes used to relay all future messages.
    public void pushRelay(String nodeName) throws Exception;

    // Pops the top entry from the stack of nodes used for relaying.
    // No effect if the stack is empty
    public void popRelay() throws Exception;


    /*
     * These methods provide access to the basic functionality of
     * CRN-25 network.
     */

    // Checks if there is an entry in the network with the given key.
    // Handles any messages that have arrived.
    public boolean exists(String key) throws Exception;

    // Reads the entry stored in the network for key.
    // If there is a value, return it.
    // If there isn't a value, return null.
    // Handles any messages that have arrived.
    public String read(String key) throws Exception;

    // Sets key to be value.
    // Returns true if it worked, false if it didn't.
    // Handles any messages that have arrived.
    public boolean write(String key, String value) throws Exception;

    // If key is set to currentValue change it to newValue.
    // Returns true if it worked, false if it didn't.
    // Handles any messages that have arrived.
    public boolean CAS(String key, String currentValue, String newValue) throws Exception;

}
// DO NOT EDIT ends

class AddressEntry {
    String nodeName;
    String address;
    byte[] hashId;
    long lastSeen;

    AddressEntry(String nodeName, String address, byte[] hashId) {
        this.nodeName = nodeName;
        this.address = address;
        this.hashId = hashId;
        this.lastSeen = System.currentTimeMillis();
    }
}

public class Node implements NodeInterface {
    private String nodeName;
    private byte[] nodeHashID;
    private int port;
    private DatagramSocket socket;
    private final Map<String, String> dataStore = new ConcurrentHashMap<>();
    private final Map<String, String> addressStore = new ConcurrentHashMap<>();
    final Map<String, AddressEntry> addressStoreByName = new ConcurrentHashMap<>();
    private final Deque<String> relayStack = new ArrayDeque<>();
    private final Random random = new Random();
    private final Set<String> processedTransactions = ConcurrentHashMap.newKeySet();
    private final String ip;
    private final RelayManager relayManager = new RelayManager();

    private final Map<InetAddress, RateLimitInfo> rateLimiterMap = new ConcurrentHashMap<>();
    private static final int MAX_REQUESTS_PER_SECOND = 10; //from what I've heard, it's 10 requests per second, could change this tho idk
    private static final long RATE_LIMIT_WINDOW_MS = 1000;

    public Node() throws UnknownHostException {
        this.ip = InetAddress.getLocalHost().getHostAddress();
        System.out.println("DEBUG: Node created with IP: " + ip);
    }

    @Override
    public void setNodeName(String nodeName) throws Exception {
        System.out.println("DEBUG: Setting node name to: " + nodeName);
        this.nodeName = nodeName;
        this.nodeHashID = HashID.computeHashID(nodeName);
        System.out.println("DEBUG: Node hashID: " + HashID.bytesToHex(nodeHashID));
    }

    @Override
    public void openPort(int portNumber) throws Exception {
        if (portNumber < 20110 || portNumber > 20130) {
            throw new IllegalArgumentException("Port number must be between 20110 and 20130");
        }
        System.out.println("DEBUG: Opening port: " + portNumber);
        this.port = portNumber;
        this.socket = new DatagramSocket(portNumber);
        this.socket.setSoTimeout(1000);
        storeAddress(nodeName, ip + ":" + port);
        System.out.println("DEBUG: Address store after openPort: " + addressStore);
    }

    private void storeAddress(String nodeName, String address) throws Exception {
        if (nodeName != null && address != null) {
            byte[] hashId = HashID.computeHashID(nodeName);
            AddressEntry entry = new AddressEntry(nodeName, address, hashId);
            int distance = HashID.calculateDistance(nodeHashID, hashId);
            List<AddressEntry> sameDistance = addressStoreByName.values().stream()
                .filter(e -> HashID.calculateDistance(nodeHashID, e.hashId) == distance)
                .collect(Collectors.toList());
            if (sameDistance.size() < 3 || nodeName.equals(this.nodeName)) {
                addressStore.put(nodeName, address);
                addressStoreByName.put(nodeName, entry);
            } else {
                sameDistance.sort(Comparator.comparingLong(e -> -e.lastSeen));
                if (entry.lastSeen > sameDistance.get(2).lastSeen) {
                    addressStore.remove(sameDistance.get(2).nodeName);
                    addressStoreByName.remove(sameDistance.get(2).nodeName);
                    addressStore.put(nodeName, address);
                    addressStoreByName.put(nodeName, entry);
                }
            }
        }
    }

    @Override
    public void handleIncomingMessages(int delay) throws Exception {
        long endTime = (delay == 0) ? Long.MAX_VALUE : System.currentTimeMillis() + delay;
        byte[] buffer = new byte[2048];
        while (delay == 0 || System.currentTimeMillis() < endTime) {
            try {
                DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
                socket.setSoTimeout(50);
                socket.receive(packet);
                InetAddress senderAddress = packet.getAddress();
                if (isRateLimited(senderAddress)) {
                    continue;
                }

                String msg = new String(packet.getData(), 0, packet.getLength()).trim();
                if (msg.length() >= 3 && msg.charAt(2) == ' ') {
                    handleMessage(msg, packet.getAddress(), packet.getPort());
                }
            } catch (SocketTimeoutException e) {
            } catch (Exception e) {
                System.err.println("Malformed message received: " + e.getMessage());
            }
        }
        removeFaultyNodes();
        cleanupRateLimiterMap();
    }

    /**
     * Removes nodes deemed faulty or inactive from the address store.
     * Currently uses inactivity (timeout) as the primary criterion,
     * fulfilling the RFC requirement to remove non-working nodes.
     */
    private void removeFaultyNodes() {
        long now = System.currentTimeMillis();
        long timeoutThreshold = 30000;

        Iterator<Map.Entry<String, AddressEntry>> iterator = addressStoreByName.entrySet().iterator();
        while (iterator.hasNext()) {
            Map.Entry<String, AddressEntry> mapEntry = iterator.next();
            AddressEntry addressEntry = mapEntry.getValue();

            if (addressEntry.nodeName.equals(this.nodeName)) {
                continue;
            }

            if (now - addressEntry.lastSeen > timeoutThreshold) {
                System.out.println("DEBUG: Removing inactive/faulty node: " + addressEntry.nodeName + " (Last seen over " + (timeoutThreshold/1000) + "s ago)");
                addressStore.remove(addressEntry.nodeName);
                iterator.remove();
            }
        }
    }

    private void handleMessage(String msg, InetAddress senderAddress, int senderPort) throws Exception {
        String[] parts = msg.split(" ", 4);
        if (parts.length < 2 || parts[0].length() != 2) {
             System.err.println("DEBUG: Malformed message ignored (short/no space): " + msg);
             return;
        }
        String transactionID = parts[0];
        char type = parts[1].charAt(0);
    
        RelayManager.RelayInfo relayInfo = relayManager.retrieveRelayInfo(transactionID);
        if (relayInfo != null) {
            System.out.println("DEBUG: Received response for relayed message (Inner TxID: " + transactionID + "). Relaying back.");
            String finalRelayedResponse = relayInfo.originalTxID + msg.substring(2);
            sendMessage(finalRelayedResponse, relayInfo.originalSenderAddr, relayInfo.originalSenderPort);
            return;
        }
    
        if (!processedTransactions.add(transactionID)) {
            System.out.println("DEBUG: Duplicate transaction ID ignored: " + transactionID);
            return;
        }
    
        String senderNodeName = null;
        String senderFullAddress = senderAddress.getHostAddress() + ":" + senderPort;
        for (Map.Entry<String, AddressEntry> entry : addressStoreByName.entrySet()) {
            if (entry.getValue().address.equals(senderFullAddress)) {
                senderNodeName = entry.getKey();
                break;
            }
        }
    
        if (senderNodeName != null) {
            AddressEntry senderEntry = addressStoreByName.get(senderNodeName);
            if (senderEntry != null) {
                senderEntry.lastSeen = System.currentTimeMillis();
            }
        } else {
            String senderKey = "N:" + senderFullAddress;
            storeAddress(senderKey, senderFullAddress);
        }
    
        switch (type) {
            case 'G':
                sendResponse(transactionID, "H", HashID.encodeString(nodeName), senderAddress, senderPort);
                break;
            case 'N':
                if (parts.length >= 3) handleNearestRequest(transactionID, parts[2], senderAddress, senderPort);
                break;
            case 'W':
                String[] writeParts = parseKeyValueMessage(msg);
                if (writeParts != null) handleWriteRequest(transactionID, writeParts[0], writeParts[1], senderAddress, senderPort);
                break;
            case 'R':
                String[] readParts = parseKeyMessage(msg);
                if (readParts != null) handleReadRequest(transactionID, readParts[0], senderAddress, senderPort);
                break;
            case 'E':
                String[] existsParts = parseKeyMessage(msg);
                if (existsParts != null) handleExistsRequest(transactionID, existsParts[0], senderAddress, senderPort);
                break;
            case 'C':
                String[] casParts = parseCASMessage(msg);
                if (casParts != null) handleCASRequest(transactionID, casParts[0], casParts[1], casParts[2], senderAddress, senderPort);
                break;
            case 'I':
                if (parts.length >= 3) System.out.println("Info: " + parts[2]);
                break;
            case 'V':
                parseAndHandleRelayMessage(msg, transactionID, senderAddress, senderPort);
                break;
        }
    }

    private void handleRelayMessage(String relayTxID, String targetNodeName, String innerMsg, InetAddress originalSenderAddr, int originalSenderPort) throws Exception {
        if (innerMsg.length() < 3 || innerMsg.charAt(2) != ' ') {
            System.err.println("DEBUG: Invalid inner message format in relay: " + innerMsg);
            return;
        }
        String innerTxID = innerMsg.substring(0, 2);
        char innerType = innerMsg.charAt(3);
    
        String targetAddress = addressStore.get(targetNodeName);
        if (targetAddress == null) {
            System.err.println("DEBUG: Relay target node not found: " + targetNodeName);
            return;
        }
    
        String[] addrParts = targetAddress.split(":");
        InetAddress targetAddr = InetAddress.getByName(addrParts[0]);
        int targetPort = Integer.parseInt(addrParts[1]);
    
        if ("GHNREWC".indexOf(innerType) != -1) {
            relayManager.storePendingRelay(innerTxID, relayTxID, originalSenderAddr, originalSenderPort);
        } else {
            System.out.println("DEBUG: Inner message is not a request type (" + innerType + "), not storing relay info.");
        }
    
        System.out.println("DEBUG: Relaying inner message (" + innerTxID + ") to " + targetNodeName + " at " + targetAddr + ":" + targetPort);
        sendMessage(innerMsg, targetAddr, targetPort);
    }

    // Checks if the current node is one of the three closest known nodes (Condition B).
    private boolean isNodeOneOfClosest(byte[] targetKeyHash) throws Exception {
        if (nodeHashID == null) {
            return false;
        }

        List<AddressEntry> allNodes = new ArrayList<>(addressStoreByName.values());

        if (!addressStoreByName.containsKey(this.nodeName)) {
            allNodes.add(new AddressEntry(this.nodeName, this.ip + ":" + this.port, this.nodeHashID));
        }

        allNodes.sort(Comparator.comparingInt(entry -> {
            try {
                return HashID.calculateDistance(targetKeyHash, entry.hashId);
            } catch (Exception e) {
                return Integer.MAX_VALUE;
            }
        }));

        int count = 0;
        for (AddressEntry entry : allNodes) {
            if (count < 3) {
                if (entry.nodeName.equals(this.nodeName)) {
                    return true;
                }
                count++;
            } else {
                break;
            }
        }
        return false;
    }

    private void handleNearestRequest(String txID, String hashID, InetAddress addr, int port) throws Exception {
        System.out.println("DEBUG: Finding closest nodes to hashID: " + hashID);
        List<Map.Entry<String, String>> closest = findClosestNodes(hashID, 3);
        System.out.println("DEBUG: Closest nodes: " + closest);
        StringBuilder response = new StringBuilder(txID + " O ");
        for (Map.Entry<String, String> entry : closest) {
            response.append(HashID.encodeString(entry.getKey())).append(HashID.encodeString(entry.getValue()));
        }
        System.out.println("DEBUG: Sending nearest response: " + response.toString());
        sendMessage(response.toString(), addr, port);
    }

    private void handleWriteRequest(String txID, String key, String value, InetAddress addr, int port) throws Exception {
        System.out.println("DEBUG: Handling Write request for key: " + key);

        if (key.startsWith("N:")) {
            System.out.println("DEBUG: Received Write request for ADDRESS key: " + key);
            storeAddress(key, value);
            sendResponse(txID, "X", "A", addr, port);
            return;
        }

        if (key.startsWith("D:")) {
            System.out.println("DEBUG: Received Write request for DATA key: " + key);
            byte[] keyHash = HashID.computeHashID(key);
            int myDistance = HashID.calculateDistance(nodeHashID, keyHash);

            List<AddressEntry> closerNodes = addressStoreByName.values().stream()
                .filter(e -> !e.nodeName.equals(this.nodeName))
                .filter(e -> HashID.calculateDistance(e.hashId, keyHash) < myDistance)
                .collect(Collectors.toList());

            if (closerNodes.size() >= 3) {
                System.out.println("DEBUG: Rejecting Write (X): 3+ closer nodes exist for data key " + key);
                sendResponse(txID, "X", "X", addr, port);

                if (dataStore.containsKey(key)) {
                    System.out.println("DEBUG: Had data locally for " + key + ", attempting to push to closer nodes and delete.");
                    String oldValue = dataStore.remove(key);
                    boolean pushed = false;
                    closerNodes.sort(Comparator.comparingInt(e -> HashID.calculateDistance(e.hashId, keyHash)));
                    for (AddressEntry node : closerNodes.subList(0, Math.min(3, closerNodes.size()))) {
                        if (propagateSingleWrite(node.nodeName, key, oldValue)) {
                            pushed = true;
                            System.out.println("DEBUG: Successfully pushed rejected data for " + key + " to closer node: " + node.nodeName);
                        }
                    }
                    if (pushed) {
                        dataStore.remove(key);
                    } else {
                        System.err.println("WARN: Failed to push rejected data for key " + key + " to closer nodes.");
                    }
                }
                return;
            }

            boolean conditionA = dataStore.containsKey(key);
            String responseChar;

            if (conditionA) {
                System.out.println("DEBUG: Key " + key + " already exists in dataStore.");
                dataStore.put(key, value);
                System.out.println("DEBUG: Attempting to propagate write to closest nodes.");
                responseChar = "R";
            } else {
                System.out.println("DEBUG: Key " + key + " does not exist in dataStore, adding it.");
                dataStore.put(key, value);
                responseChar = "A";
            }
            System.out.println("DEBUG: Propagating write to closest nodes.");
            sendResponse(txID, "X", responseChar, addr, port);
    
        } else {
            sendResponse(txID, "X", "X", addr, port);
            System.out.println("DEBUG: Invalid key prefix for write request: " + key);
        }
    }

    /**
     * Helper method to propagate a single write attempt to a specific node.
     * Returns true if the write was acknowledged as successful (A or R).
     */
    private boolean propagateSingleWrite(String targetNodeName, String key, String value) {
        try {
            String address = addressStore.get(targetNodeName);
            if (address == null) {
                System.out.println("DEBUG: propagateSingleWrite: Address not found for " + targetNodeName);
                return false;
            }
            String[] addrParts = address.split(":");
            InetAddress addr = InetAddress.getByName(addrParts[0]);
            int port = Integer.parseInt(addrParts[1]);
            String txID = generateTransactionID();
            String message = txID + " W " + HashID.encodeString(key) + HashID.encodeString(value);

            sendMessage(message, addr, port);
            byte[] buffer = new byte[1024];
            DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
            socket.setSoTimeout(2000);
            socket.receive(packet);
            String response = new String(packet.getData(), 0, packet.getLength(), StandardCharsets.UTF_8);
            if (response.startsWith(txID + " X") && (response.trim().endsWith("A") || response.trim().endsWith("R"))) {
                System.out.println("DEBUG: propagateSingleWrite to " + targetNodeName + " successful.");
                return true;
            } else {
                System.out.println("DEBUG: propagateSingleWrite to " + targetNodeName + " failed or rejected. Response: " + response);
                return false;
            }
        } catch (SocketTimeoutException e) {
            System.out.println("DEBUG: propagateSingleWrite to " + targetNodeName + " timed out.");
            return false;
        } catch (Exception e) {
            System.err.println("Error in propagateSingleWrite to " + targetNodeName + ": " + e.getMessage());
            return false;
        }
    }

    private void handleReadRequest(String txID, String key, InetAddress addr, int port) throws Exception {
        byte[] keyHash = HashID.computeHashID(key);
        String value = null;
        boolean isAddressKey = key.startsWith("N:");
    
        if (isAddressKey) {
            System.out.println("DEBUG: Reading ADDRESS key: " + key);
            value = addressStore.get(key);
        } else {
            System.out.println("DEBUG: Reading DATA key: " + key);
            value = dataStore.get(key);
        }
    
        boolean conditionA = (value != null);
        boolean conditionB = isNodeOneOfClosest(keyHash);
        String responseChar;
        String responseContent;
    
        if (conditionA) {
            System.out.println("DEBUG: Key " + key + " exists in dataStore or addressStore.");
            responseChar = "Y";
            System.out.println("DEBUG: Sending response: " + responseChar);
            responseContent = responseChar + " " + HashID.encodeString(value);
        } else {
            if (conditionB) {
                System.out.println("DEBUG: Key " + key + " does not exist, but node is one of the closest.");
                responseChar = "N";
            } else {
                System.out.println("DEBUG: Key " + key + " does not exist and node is not one of the closest.");
                responseChar = "?";
            }
            responseContent = responseChar;
        }
        System.out.println("DEBUG: Sending READ response: " + responseContent);
        sendResponse(txID, "S", responseContent, addr, port);
    }

    private void handleExistsRequest(String txID, String key, InetAddress addr, int port) throws Exception {
        byte[] keyHash = HashID.computeHashID(key);
        boolean conditionA = dataStore.containsKey(key) || (key.startsWith("N:") && addressStore.containsKey(key));
        boolean conditionB = isNodeOneOfClosest(keyHash);
        String responseChar;
    
        if (conditionA) {
            System.out.println("DEBUG: Key " + key + " exists in dataStore or addressStore.");
            responseChar = "Y";
            System.out.println("DEBUG: Sending response: " + responseChar);
        } else {
            if (conditionB) {
                responseChar = "N";
            } else {
                responseChar = "?";
            }
        }
        System.out.println("DEBUG: Sending EXISTS response: " + responseChar);
        sendResponse(txID, "F", responseChar, addr, port);
        System.out.println("DEBUG: handleExistsRequest completed for key: " + key);
    }

    private void handleCASRequest(String txID, String key, String currentValue, String newValue, InetAddress addr, int port) throws Exception {
        if (!key.startsWith("D:")) {
            sendResponse(txID, "D", "X", addr, port);
            return;
        }
        System.out.println("DEBUG: Handling CAS request for key: " + key);
        System.out.println("DEBUG: Current value: " + currentValue + ", New value: " + newValue);
        byte[] keyHash = HashID.computeHashID(key);
        int myDistance = HashID.calculateDistance(nodeHashID, keyHash);
        List<AddressEntry> closerNodes = addressStoreByName.values().stream()
            .filter(e -> HashID.calculateDistance(e.hashId, keyHash) < myDistance)
            .collect(Collectors.toList());
        if (closerNodes.size() >= 3) {
            sendResponse(txID, "D", "X", addr, port);
            return;
        } 

        String responseChar;
        synchronized (dataStore) {
            System.out.println("DEBUG: Checking conditions for CAS operation.");
            boolean conditionA = dataStore.containsKey(key);
            if (conditionA) {
                if (dataStore.get(key).equals(currentValue)) {
                    dataStore.put(key, newValue);
                    responseChar = "R";
                } else {
                    responseChar = "N";
                }
            } else {
                dataStore.put(key, newValue);
                responseChar = "A";
            }
        }
        sendResponse(txID, "D", responseChar, addr, port);
    }

    /**
     * Checks if the sender address has exceeded the request rate limit.
     */
    private boolean isRateLimited(InetAddress senderAddress) {
        long now = System.currentTimeMillis();
        RateLimitInfo info = rateLimiterMap.computeIfAbsent(senderAddress, k -> new RateLimitInfo());
    
        synchronized (info.requestTimestamps) {
            info.requestTimestamps.removeIf(timestamp -> timestamp <= now - RATE_LIMIT_WINDOW_MS);

            if (info.requestTimestamps.size() >= MAX_REQUESTS_PER_SECOND) {
                System.out.println("DEBUG: Rate limit exceeded for " + senderAddress + ". Dropping message.");
                return true;
            }
    
            info.requestTimestamps.add(now);
            return false;
        }
    }

    /**
     * Periodically cleans up old entries from the rate limiter map.
     */
    private void cleanupRateLimiterMap() {
        long now = System.currentTimeMillis();
        long cleanupThreshold = RATE_LIMIT_WINDOW_MS * 10;

        rateLimiterMap.entrySet().removeIf(entry -> {
            RateLimitInfo info = entry.getValue();
            boolean removeEntry = false;
            synchronized (info.requestTimestamps) {
                info.requestTimestamps.removeIf(timestamp -> timestamp < now - cleanupThreshold);
                if (info.requestTimestamps.isEmpty()) {
                    removeEntry = true;
                }
            }
            if (removeEntry) {
                 System.out.println("DEBUG: Cleaning up rate limit entry for inactive IP: " + entry.getKey());
            }
            return removeEntry;
        });
    }

    /**
     * Inner class to hold rate limiting timestamps for a specific IP address.
     * Made static as it doesn't need access to Node instance variables.
     */
    private static class RateLimitInfo {
        final List<Long> requestTimestamps = new LinkedList<>();
    }

    private void sendResponse(String txID, String type, String content, InetAddress addr, int port) throws Exception {
        String message = txID + " " + type + " " + content;
        System.out.println("DEBUG: Sending response: " + message + " to " + addr + ":" + port);
        sendMessage(message, addr, port);
    }

    @Override
    public boolean write(String key, String value) throws Exception {
        if (key.startsWith("N:")) {
            System.out.println("DEBUG: Writing ADDRESS key: " + key);
            storeAddress(key, value);
            handleIncomingMessages(100);
            return propagateAddressWrite(key, value);
        } else if (key.startsWith("D:")) {
            System.out.println("DEBUG: Writing DATA key: " + key);
            dataStore.put(key, value);
            System.out.println("DEBUG: Stored data key locally: " + key);
            handleIncomingMessages(100);
            return propagateWrite(key, value);
        } else {
             System.out.println("WARN: Attempting to write key with invalid prefix: " + key);
             return false;
        }
    }

    /**
     * Propagates an address write (N: key) to other known nodes.
     * Strategy: Send to all known nodes except self.
     */
    private boolean propagateAddressWrite(String key, String value) throws Exception {
        System.out.println("DEBUG: Propagating ADDRESS write for " + key);
        boolean anySuccess = false;
        int sentCount = 0;

        Set<String> targetNodeNames = new HashSet<>(addressStore.keySet());

        for (String targetNodeName : targetNodeNames) {
            if (targetNodeName.equals(this.nodeName)) {
                continue;
            }

            if (propagateSingleWrite(targetNodeName, key, value)) {
                anySuccess = true;
            }
            sentCount++;
        }
        System.out.println("DEBUG: Finished propagating address write. Sent to " + sentCount + " nodes. Any success: " + anySuccess);
        return true;
    }

    private boolean propagateWrite(String key, String value) throws Exception {
        List<Map.Entry<String, String>> closest = findClosestNodes(HashID.bytesToHex(HashID.computeHashID(key)), 3);
        boolean success = false;
        for (Map.Entry<String, String> entry : closest) {
            if (entry.getKey().equals(nodeName)) continue;
            String[] addrParts = entry.getValue().split(":");
            InetAddress addr = InetAddress.getByName(addrParts[0]);
            int port = Integer.parseInt(addrParts[1]);
            String txID = generateTransactionID();
            String message = txID + " W " + HashID.encodeString(key) + HashID.encodeString(value);
            for (int i = 0; i < 3; i++) {
                try {
                    sendMessage(message, addr, port);
                    byte[] buffer = new byte[1024];
                    DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
                    socket.setSoTimeout(2000);
                    socket.receive(packet);
                    String response = new String(packet.getData(), 0, packet.getLength());
                    if (response.startsWith(txID + " X") && (response.endsWith("A") || response.endsWith("R"))) {
                        success = true;
                        break;
                    }
                } catch (SocketTimeoutException e) {
                }
            }
        }
        return success;
    }

    private boolean relayWrite(String key, String value) throws Exception {
        if (relayStack.isEmpty()){
            return false;
        }
        String targetNode = relayStack.getLast();
        if (!addressStore.containsKey(targetNode)){
            return false;
        }
        System.out.println("DEBUG: Relaying write to " + targetNode);
    
        String[] addrParts = addressStore.get(targetNode).split(":");
        System.out.println("DEBUG: Address parts: " + Arrays.toString(addrParts));
        InetAddress addr = InetAddress.getByName(addrParts[0]);
        int targetPort = Integer.parseInt(addrParts[1]);
    
        String txID = generateTransactionID();
        String innerMessage = txID + " W " + HashID.encodeString(key) + HashID.encodeString(value);
        String relayMessage = buildRelayChain(innerMessage);
        System.out.println("DEBUG: Relay message: " + relayMessage);
        System.out.println("DEBUG: Sending relay message to " + targetNode + " at " + addr + ":" + targetPort);
    
        boolean success = false;
        for (int i = 0; i < 3; i++) {
            sendMessage(relayMessage, addr, targetPort);
            try {
                System.out.println("DEBUG: Waiting for relay response...");
                System.out.println("DEBUG: Socket timeout set to 5000ms");
                byte[] buffer = new byte[1024];
                DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
                socket.setSoTimeout(5000);
                socket.receive(packet);
                String response = new String(packet.getData(), 0, packet.getLength());
                if (response.startsWith(txID) && response.contains(" X A")) {
                    success = true;
                    break;
                }
            } catch (SocketTimeoutException e) {
            }
        }
        return success;
    }
    
    private String buildRelayChain(String message) {
        String[] relayNodes = relayStack.toArray(new String[0]);
        if (relayNodes.length == 0) {
            return message;
        }
        System.out.println("DEBUG: Building relay chain for message: " + message);
        String currentMessage = message;
        for (int i = relayNodes.length - 1; i >= 0; i--) {
            if (addressStore.containsKey(relayNodes[i])) {
                String txID = generateTransactionID();
                System.out.println("DEBUG: Adding relay node " + relayNodes[i] + " to message: " + currentMessage);
                currentMessage = txID + " V " + HashID.encodeString(relayNodes[i]) + currentMessage;
                System.out.println("DEBUG: Current message after adding relay node: " + currentMessage);
            }
        }
        return currentMessage;
    }

    private void parseAndHandleRelayMessage(String msg, String relayTxID, InetAddress senderAddress, int senderPort) throws Exception {
        String[] relayParseParts = msg.split(" ", 3);
        if (relayParseParts.length < 3) {
            System.err.println("DEBUG: Malformed V message ignored (too short): " + msg);
            return;
        }
        String relayContent = relayParseParts[2];

        int firstSpaceIdx = relayContent.indexOf(' ');
        if (firstSpaceIdx <= 0) {
             System.err.println("DEBUG: Malformed V message ignored (no space after V): " + msg);
             return;
        }
        try {
            int nameSpaces = Integer.parseInt(relayContent.substring(0, firstSpaceIdx));
            String[] nameAndRest = relayContent.substring(firstSpaceIdx + 1).split(" ", nameSpaces + 3);

            if (nameAndRest.length < nameSpaces + 2) {
                 System.err.println("DEBUG: Malformed V message ignored (not enough parts for node name/inner msg): " + msg);
                 return;
            }

            StringBuilder targetNodeNameBuilder = new StringBuilder();
            for (int i = 0; i <= nameSpaces; i++) {
                if (i > 0) targetNodeNameBuilder.append(" ");
                targetNodeNameBuilder.append(nameAndRest[i]);
            }
            String targetNodeNameStr = targetNodeNameBuilder.toString();

            int innerMessageStartIdx = firstSpaceIdx + 1;
            for(int i=0; i <= nameSpaces; i++) {
                innerMessageStartIdx += nameAndRest[i].length() + 1;
            }
            if (innerMessageStartIdx > relayContent.length()) {
                 System.err.println("DEBUG: Malformed V message ignored (calculated inner message start index out of bounds): " + msg);
                 return;
            }

            String innerMsgStr = relayContent.substring(innerMessageStartIdx);

            handleRelayMessage(relayTxID, targetNodeNameStr, innerMsgStr, senderAddress, senderPort);

        } catch (NumberFormatException e) {
             System.err.println("DEBUG: Malformed V message ignored (invalid space count): " + msg);
        } catch (Exception e) {
             System.err.println("DEBUG: Error parsing V message: " + e.getMessage() + " in message: " + msg);
        }
    }


    @Override
    public boolean isActive(String nodeName) throws Exception {
        System.out.println("DEBUG: Checking if node " + nodeName + " is active");
        handleIncomingMessages(0);

        String address = addressStore.get(nodeName);
        if (address == null) {
            System.out.println("DEBUG: Address not found for " + nodeName);
            return false;
        }

        String[] parts = address.split(":");
        InetAddress addr = InetAddress.getByName(parts[0]);
        int port = Integer.parseInt(parts[1]);
        System.out.println("DEBUG: Node address: " + addr + ":" + port);

        String txID = generateTransactionID();
        String message = txID + " G";
        System.out.println("DEBUG: Sending name request: " + message);

        if (relayStack.isEmpty()) {
            sendMessage(message, addr, port);
        } else {
            message = buildRelayChain(message);
            String[] firstRelayParts = addressStore.get(relayStack.getLast()).split(":");
            addr = InetAddress.getByName(firstRelayParts[0]);
            port = Integer.parseInt(firstRelayParts[1]);
            System.out.println("DEBUG: Sending via relay to " + addr + ":" + port);
            sendMessage(message, addr, port);
        }

        byte[] buffer = new byte[1024];
        DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
        socket.setSoTimeout(2000);
        try {
            System.out.println("DEBUG: Waiting for name response...");
            socket.receive(packet);
            String response = new String(packet.getData(), 0, packet.getLength());
            System.out.println("DEBUG: Name response: " + response);
            return response.contains(" H");
        } catch (SocketTimeoutException e) {
            System.out.println("DEBUG: Name request timeout");
            return false;
        }
    }

    @Override
    public void pushRelay(String nodeName) throws Exception {
        System.out.println("DEBUG: Pushing relay: " + nodeName);
        relayStack.push(nodeName);
        System.out.println("DEBUG: Relay stack: " + relayStack);
    }

    @Override
    public void popRelay() throws Exception {
        if (!relayStack.isEmpty()) {
            System.out.println("DEBUG: Popping relay");
            relayStack.pop();
            System.out.println("DEBUG: Relay stack: " + relayStack);
        }
    }

    @Override
    public boolean exists(String key) throws Exception {
        System.out.println("DEBUG: Checking existence of key: " + key);
        handleIncomingMessages(0);

        if (dataStore.containsKey(key)) {
            System.out.println("DEBUG: Key found locally");
            return true;
        }

        for (Map.Entry<String, String> entry : addressStore.entrySet()) {
            if (entry.getKey().equals(nodeName)) {
                System.out.println("DEBUG: Skipping self in exists check");
                continue;
            }

            String[] addrParts = entry.getValue().split(":");
            InetAddress addr = InetAddress.getByName(addrParts[0]);
            int port = Integer.parseInt(addrParts[1]);
            System.out.println("DEBUG: Querying " + addr + ":" + port + " for key existence");

            String txID = generateTransactionID();
            String message = txID + " E " + HashID.encodeString(key);
            System.out.println("DEBUG: Exists message: " + message);

            if (relayStack.isEmpty()) {
                sendMessage(message, addr, port);
            } else {
                message = buildRelayChain(message);
                String[] firstRelayParts = addressStore.get(relayStack.getLast()).split(":");
                addr = InetAddress.getByName(firstRelayParts[0]);
                port = Integer.parseInt(firstRelayParts[1]);
                System.out.println("DEBUG: Sending exists via relay to " + addr + ":" + port);
                sendMessage(message, addr, port);
            }

            byte[] buffer = new byte[1024];
            DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
            socket.setSoTimeout(1500);
            try {
                System.out.println("DEBUG: Waiting for exists response...");
                socket.receive(packet);
                String response = new String(packet.getData(), 0, packet.getLength());
                System.out.println("DEBUG: Exists response: " + response);
                if (response.contains(" F Y")) {
                    return true;
                }
            } catch (SocketTimeoutException e) {
                System.out.println("DEBUG: Exists request timeout");
                continue;
            }
        }
        System.out.println("DEBUG: Key not found in network");
        return false;
    }

    @Override
    public String read(String key) throws Exception {
        System.out.println("DEBUG: Reading key: " + key);
        if (dataStore.containsKey(key)) {
            System.out.println("DEBUG: Key found locally in dataStore.");
            return dataStore.get(key);
        }
        if (key.startsWith("N:") && addressStore.containsKey(key)) {
            System.out.println("DEBUG: Key found locally in addressStore.");
            return addressStore.get(key);
        }
        handleIncomingMessages(100);
        

        String keyHash = HashID.bytesToHex(HashID.computeHashID(key));
        System.out.println("DEBUG: Key hashID: " + keyHash);

        Set<String> visited = new HashSet<>();
        visited.add(nodeName);
        System.out.println("DEBUG: Visited nodes: " + visited);

        List<Map.Entry<String, String>> initialNodes = new ArrayList<>(addressStore.entrySet());
        if (initialNodes.isEmpty()) {
            System.out.println("DEBUG: No known nodes to query");
            return null;
        }

        initialNodes.sort(Comparator.comparing(entry -> {
            try {
                return HashID.calculateDistance(HashID.hexStringToByteArray(keyHash), HashID.computeHashID((entry.getKey())));
            } catch (Exception e) {
                return Integer.MAX_VALUE;
            }
        }));
        System.out.println("DEBUG: Sorted initial nodes: " + initialNodes);

        Deque<String> nodesToQuery = new ArrayDeque<>();
        if (!initialNodes.isEmpty()) {
             nodesToQuery.add(initialNodes.get(0).getKey());
             System.out.println("DEBUG: Starting query with node: " + initialNodes.get(0).getKey());
        }


        while (!nodesToQuery.isEmpty()) {
            String currentNode = nodesToQuery.poll();
            if (visited.contains(currentNode)) {
                System.out.println("DEBUG: Already visited " + currentNode + ", skipping");
                continue;
            }
            visited.add(currentNode);
            System.out.println("DEBUG: Querying node: " + currentNode);

            String address = addressStore.get(currentNode);
            if (address == null) {
                System.out.println("DEBUG: Address not found for " + currentNode);
                continue;
            }

            String[] addrParts = address.split(":");
            InetAddress addr = InetAddress.getByName(addrParts[0]);
            int port = Integer.parseInt(addrParts[1]);
            System.out.println("DEBUG: Node address: " + addr + ":" + port);

            String txID = generateTransactionID();
            String message = txID + " R " + HashID.encodeString(key);
            System.out.println("DEBUG: Read message: " + message);

            if (relayStack.isEmpty()) {
                sendMessage(message, addr, port);
            } else {
                message = buildRelayChain(message);
                String[] firstRelayParts = addressStore.get(relayStack.getLast()).split(":");
                addr = InetAddress.getByName(firstRelayParts[0]);
                port = Integer.parseInt(firstRelayParts[1]);
                System.out.println("DEBUG: Sending read via relay to " + addr + ":" + port);
                sendMessage(message, addr, port);
            }

            int[] timeouts = {2000, 3000, 5000};
            boolean responseReceived = false;
            String receivedValue = null;

            for (int timeout : timeouts) {
                try {
                    byte[] buffer = new byte[4096];
                    DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
                    socket.setSoTimeout(timeout);
                    System.out.println("DEBUG: Waiting for read response (TxID: " + txID + ") with timeout " + timeout + "ms...");
                    socket.receive(packet);

                    String response = new String(packet.getData(), 0, packet.getLength(), StandardCharsets.UTF_8);
                    System.out.println("DEBUG: Read response: " + response);

                    if (response.startsWith(txID + " S")) {
                        responseReceived = true;
                        String[] parts = response.split(" ", 4);

                        if (parts.length >= 3 && parts[2].equals("Y")) {
                             if (parts.length >= 4) {
                                 String encodedPart = parts[3];
                                 receivedValue = HashID.decodeString(encodedPart);
                                 if (receivedValue != null) {
                                     dataStore.put(key, receivedValue);
                                     System.out.println("DEBUG: Read successful, decoded value: [" + receivedValue + "]");
                                     return receivedValue;
                                 } else {
                                     System.out.println("DEBUG: Failed to decode S Y response string part: " + encodedPart);
                                 }
                             } else {
                                 System.out.println("DEBUG: Malformed S Y response (no encoded string part): " + response);
                             }
                        } else {
                             System.out.println("DEBUG: Read response was not 'Y': " + (parts.length >= 3 ? parts[2] : "Malformed"));
                        }
                        break;
                    } else {
                         System.out.println("DEBUG: Received non-matching response: " + response);
                    }
                } catch (SocketTimeoutException e) {
                    System.out.println("DEBUG: Read timeout with " + timeout + "ms");
                } catch (Exception e) {
                     System.err.println("Error receiving read response: " + e.getMessage());
                     break;
                }
            }

            if (!responseReceived || receivedValue == null) {
                System.out.println("DEBUG: Read failed or timed out for " + currentNode + ", sending nearest request");
                String nearestTxID = generateTransactionID();
                String nearestMessage = nearestTxID + " N " + keyHash;
                System.out.println("DEBUG: Nearest message: " + nearestMessage);

                InetAddress nearestTargetAddr = addr;
                int nearestTargetPort = port;

                if (!relayStack.isEmpty()) {
                    nearestMessage = buildRelayChain(nearestMessage);
                    String[] firstRelayParts = addressStore.get(relayStack.getLast()).split(":");
                    nearestTargetAddr = InetAddress.getByName(firstRelayParts[0]);
                    nearestTargetPort = Integer.parseInt(firstRelayParts[1]);
                    System.out.println("DEBUG: Sending nearest via relay to " + nearestTargetAddr + ":" + nearestTargetPort);
                }

                sendMessage(nearestMessage, nearestTargetAddr, nearestTargetPort);

                for (int timeout : timeouts) {
                    try {
                        byte[] buffer = new byte[4096];
                        DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
                        socket.setSoTimeout(timeout);
                        System.out.println("DEBUG: Waiting for nearest response with timeout " + timeout + "ms...");
                        socket.receive(packet);

                        String response = new String(packet.getData(), 0, packet.getLength(), StandardCharsets.UTF_8);
                        System.out.println("DEBUG: Nearest response: " + response);
                        if (response.startsWith(nearestTxID + " O")) {
                            String[] nearestParts = response.split(" ");
                            int pos = 2;

                            while (pos < nearestParts.length) {
                                try {
                                    int nameSpaces = Integer.parseInt(nearestParts[pos++]);
                                    StringBuilder nodeNameBuilder = new StringBuilder();
                                    for (int j = 0; j <= nameSpaces && pos < nearestParts.length; j++) {
                                        if (j > 0) nodeNameBuilder.append(" ");
                                        nodeNameBuilder.append(nearestParts[pos++]);
                                    }
                                    String newNodeName = nodeNameBuilder.toString();

                                    if (pos >= nearestParts.length) break;

                                    int addrSpaces = Integer.parseInt(nearestParts[pos++]);
                                    StringBuilder nodeAddressBuilder = new StringBuilder();
                                    for (int j = 0; j <= addrSpaces && pos < nearestParts.length; j++) {
                                        if (j > 0) nodeAddressBuilder.append(" ");
                                        nodeAddressBuilder.append(nearestParts[pos++]);
                                    }
                                    String newNodeAddress = nodeAddressBuilder.toString();

                                    System.out.println("DEBUG: Learned new node from Nearest: " + newNodeName + " at " + newNodeAddress);
                                    storeAddress(newNodeName, newNodeAddress);

                                    if (!visited.contains(newNodeName) && !nodesToQuery.contains(newNodeName)) {
                                        nodesToQuery.add(newNodeName);
                                        System.out.println("DEBUG: Added to query list: " + newNodeName);
                                    }
                                } catch (NumberFormatException | ArrayIndexOutOfBoundsException e) {
                                     System.err.println("Error parsing Nearest response part: " + e.getMessage() + " in response: " + response);
                                     break;
                                }
                            }
                            break;
                        }
                    } catch (SocketTimeoutException e) {
                        System.out.println("DEBUG: Nearest timeout with " + timeout + "ms");
                    } catch (Exception e) {
                         System.err.println("Error receiving nearest response: " + e.getMessage());
                         break;
                    }
                }
            }
        }
        System.out.println("DEBUG: Read failed after querying all reachable nodes, returning null");
        return null;
    }


    @Override
    public boolean CAS(String key, String currentValue, String newValue) throws Exception {
        System.out.println("DEBUG: CAS for key: " + key + ", current: " + currentValue + ", new: " + newValue);
        handleIncomingMessages(0);

        if (dataStore.containsKey(key) && dataStore.get(key).equals(currentValue)) {
            dataStore.put(key, newValue);
            System.out.println("DEBUG: Local CAS successful");

            if (relayStack.isEmpty()) {
                return propagateCAS(key, currentValue, newValue);
            } else {
                return relayCAS(key, currentValue, newValue);
            }
        }
        System.out.println("DEBUG: Local CAS failed");
        return false;
    }

    private boolean propagateCAS(String key, String currentValue, String newValue) throws Exception {
        System.out.println("DEBUG: Propagating CAS for key: " + key);
        boolean success = true;

        for (Map.Entry<String, String> entry : addressStore.entrySet()) {
            if (entry.getKey().equals(nodeName)) {
                System.out.println("DEBUG: Skipping self in CAS propagation");
                continue;
            }

            String[] addrParts = entry.getValue().split(":");
            InetAddress addr = InetAddress.getByName(addrParts[0]);
            int port = Integer.parseInt(addrParts[1]);
            System.out.println("DEBUG: Sending CAS to " + addr + ":" + port);

            String txID = generateTransactionID();
            String message = txID + " C " + HashID.encodeString(key) + HashID.encodeString(currentValue) + HashID.encodeString(newValue);
            System.out.println("DEBUG: CAS message: " + message);

            sendMessage(message, addr, port);

            byte[] buffer = new byte[1024];
            DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
            socket.setSoTimeout(2000);
            try {
                System.out.println("DEBUG: Waiting for CAS response...");
                socket.receive(packet);
                String response = new String(packet.getData(), 0, packet.getLength());
                System.out.println("DEBUG: CAS response: " + response);
                if (!(response.contains(" D A") || response.contains(" D R"))) { 
                    success = false;
                }
            } catch (SocketTimeoutException e) {
                System.out.println("DEBUG: CAS timeout");
                success = false;
            }
        }
        System.out.println("DEBUG: Propagate CAS result: " + success);
        return success;
    }

    private boolean relayCAS(String key, String currentValue, String newValue) throws Exception {
        System.out.println("DEBUG: Relay CAS for key: " + key);
        Iterator<String> it = relayStack.descendingIterator();
        String targetNode = it.next();
        System.out.println("DEBUG: Relay CAS target: " + targetNode);

        String[] addrParts = addressStore.get(targetNode).split(":");
        InetAddress addr = InetAddress.getByName(addrParts[0]);
        int port = Integer.parseInt(addrParts[1]);
        System.out.println("DEBUG: Relay CAS address: " + addr + ":" + port);

        String txID = generateTransactionID();
        String innerMessage = txID + " C " + HashID.encodeString(key) +
                             HashID.encodeString(currentValue) + HashID.encodeString(newValue);
        String relayMessage = buildRelayChain(innerMessage);
        System.out.println("DEBUG: Relay CAS message: " + relayMessage);

        sendMessage(relayMessage, addr, port);

        byte[] buffer = new byte[1024];
        DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
        socket.setSoTimeout(3000);

        try {
            System.out.println("DEBUG: Waiting for relay CAS response...");
            socket.receive(packet);
            String response = new String(packet.getData(), 0, packet.getLength());
            System.out.println("DEBUG: Relay CAS response: " + response);
            return response.contains(" D A");
        } catch (SocketTimeoutException e) {
            System.out.println("DEBUG: Relay CAS timeout");
            return false;
        }
    }

    private List<Map.Entry<String, String>> findClosestNodes(String targetHashID, int count) {
        System.out.println("DEBUG: Finding closest nodes to hashID: " + targetHashID);
        List<Map.Entry<String, String>> nodes = new ArrayList<>(addressStore.entrySet());
        if (nodes.isEmpty()) {
            System.out.println("DEBUG: No nodes available");
            return nodes;
        }

        try {
            nodes.sort(Comparator.comparing(entry -> {
                try {
                    int distance = HashID.calculateDistance(
                        HashID.hexStringToByteArray(targetHashID),
                        HashID.computeHashID(entry.getKey())
                    );
                    System.out.println("DEBUG: Distance to " + entry.getKey() + ": " + distance);
                    return distance;
                } catch (Exception e) {
                    return Integer.MAX_VALUE;
                }
            }));
        } catch (Exception e) {
            System.out.println("DEBUG: Error sorting nodes: " + e.getMessage());
            return nodes;
        }

        System.out.println("DEBUG: Closest nodes: " + nodes);
        return nodes.subList(0, Math.min(count, nodes.size()));
    }

    /**
     * Parses a key-value message string (e.g., from W request).
     * Returns String[]{key, value} or null if parsing fails.
     */
    private String[] parseKeyValueMessage(String msg) {
        System.out.println("DEBUG: Parsing key-value message: " + msg);
        try {
            String[] initialParts = msg.split(" ", 3);
            if (initialParts.length < 3) {
                 System.out.println("DEBUG: Failed to parse key-value message: Not enough initial parts.");
                 return null;
            }
            String content = initialParts[2];
            String[] parts = content.split(" ");
            if (parts.length < 2) {
                 System.out.println("DEBUG: Failed to parse key-value message: Not enough content parts.");
                 return null;
            }

            int keySpaces = Integer.parseInt(parts[0]);
            int pos = 1;

            StringBuilder key = new StringBuilder();
            for (int i = 0; i <= keySpaces; i++) {
                if (pos >= parts.length) {
                     System.out.println("DEBUG: Failed to parse key-value message: Index out of bounds while parsing key.");
                     return null;
                }
                if (i > 0) key.append(" ");
                key.append(parts[pos++]);
            }

            if (pos >= parts.length) {
                 System.out.println("DEBUG: Failed to parse key-value message: Missing value space count.");
                 return null;
            }
            int valSpaces = Integer.parseInt(parts[pos++]);
            StringBuilder value = new StringBuilder();
            for (int i = 0; i <= valSpaces; i++) {
                 if (pos >= parts.length) {
                     System.out.println("DEBUG: Failed to parse key-value message: Index out of bounds while parsing value.");
                     return null;
                 }
                if (i > 0) value.append(" ");
                value.append(parts[pos++]);
            }

            System.out.println("DEBUG: Parsed key-value - key: [" + key + "], value: [" + value + "]");
            return new String[]{key.toString(), value.toString()};

        } catch (NumberFormatException e) {
            System.err.println("DEBUG: Failed to parse key-value message (NumberFormat): " + e.getMessage() + " in message: " + msg);
            return null;
        } catch (ArrayIndexOutOfBoundsException e) {
             System.err.println("DEBUG: Failed to parse key-value message (IndexOutOfBounds): " + e.getMessage() + " in message: " + msg);
             return null;
        } catch (Exception e) {
            System.err.println("DEBUG: Unexpected error parsing key-value message: " + e.getMessage() + " in message: " + msg);
            return null;
        }
    }

    /**
     * Parses a key-only message string (e.g., from R or E request).
     * Returns String[]{key} or null if parsing fails.
     */
    private String[] parseKeyMessage(String msg) {
        System.out.println("DEBUG: Parsing key message: " + msg);
        try {
            String[] initialParts = msg.split(" ", 3);
             if (initialParts.length < 3) {
                 System.out.println("DEBUG: Failed to parse key message: Not enough initial parts.");
                 return null;
            }
            String content = initialParts[2];
            String[] parts = content.split(" ");
            if (parts.length < 1) {
                 System.out.println("DEBUG: Failed to parse key message: Not enough content parts.");
                 return null;
            }

            int keySpaces = Integer.parseInt(parts[0]);
            int pos = 1;

            StringBuilder key = new StringBuilder();
            for (int i = 0; i <= keySpaces; i++) {
                 if (pos >= parts.length) {
                     System.out.println("DEBUG: Failed to parse key message: Index out of bounds while parsing key.");
                     return null;
                 }
                if (i > 0) key.append(" ");
                key.append(parts[pos++]);
            }

            System.out.println("DEBUG: Parsed key: [" + key + "]");
            return new String[]{key.toString()};

        } catch (NumberFormatException e) {
            System.err.println("DEBUG: Failed to parse key message (NumberFormat): " + e.getMessage() + " in message: " + msg);
            return null;
        } catch (ArrayIndexOutOfBoundsException e) {
             System.err.println("DEBUG: Failed to parse key message (IndexOutOfBounds): " + e.getMessage() + " in message: " + msg);
             return null;
        } catch (Exception e) {
            System.err.println("DEBUG: Unexpected error parsing key message: " + e.getMessage() + " in message: " + msg);
            return null;
        }
    }

    /**
     * Parses a Compare-and-Swap message string (C request).
     * Returns String[]{key, currentValue, newValue} or null if parsing fails.
     */
    private String[] parseCASMessage(String msg) {
        System.out.println("DEBUG: Parsing CAS message: " + msg);
         try {
            String[] initialParts = msg.split(" ", 3);
             if (initialParts.length < 3) {
                 System.out.println("DEBUG: Failed to parse CAS message: Not enough initial parts.");
                 return null;
            }
            String content = initialParts[2];
            String[] parts = content.split(" ");
             if (parts.length < 3) {
                 System.out.println("DEBUG: Failed to parse CAS message: Not enough content parts.");
                 return null;
            }

            int keySpaces = Integer.parseInt(parts[0]);
            int pos = 1;

            StringBuilder key = new StringBuilder();
            for (int i = 0; i <= keySpaces; i++) {
                 if (pos >= parts.length) {
                     System.out.println("DEBUG: Failed to parse CAS message: Index out of bounds while parsing key.");
                     return null;
                 }
                if (i > 0) key.append(" ");
                key.append(parts[pos++]);
            }

            if (pos >= parts.length) {
                 System.out.println("DEBUG: Failed to parse CAS message: Missing currentValue space count.");
                 return null;
            }
            int curValSpaces = Integer.parseInt(parts[pos++]);
            StringBuilder curValue = new StringBuilder();
            for (int i = 0; i <= curValSpaces; i++) {
                 if (pos >= parts.length) {
                     System.out.println("DEBUG: Failed to parse CAS message: Index out of bounds while parsing currentValue.");
                     return null;
                 }
                if (i > 0) curValue.append(" ");
                curValue.append(parts[pos++]);
            }

            if (pos >= parts.length) {
                 System.out.println("DEBUG: Failed to parse CAS message: Missing newValue space count.");
                 return null;
            }
            int newValSpaces = Integer.parseInt(parts[pos++]);
            StringBuilder newValue = new StringBuilder();
            for (int i = 0; i <= newValSpaces; i++) {
                 if (pos >= parts.length) {
                     System.out.println("DEBUG: Failed to parse CAS message: Index out of bounds while parsing newValue.");
                     return null;
                 }
                if (i > 0) newValue.append(" ");
                newValue.append(parts[pos++]);
            }

            System.out.println("DEBUG: Parsed CAS - key: [" + key + "], current: [" + curValue + "], new: [" + newValue + "]");
            return new String[]{key.toString(), curValue.toString(), newValue.toString()};

        } catch (NumberFormatException e) {
            System.err.println("DEBUG: Failed to parse CAS message (NumberFormat): " + e.getMessage() + " in message: " + msg);
            return null;
        } catch (ArrayIndexOutOfBoundsException e) {
             System.err.println("DEBUG: Failed to parse CAS message (IndexOutOfBounds): " + e.getMessage() + " in message: " + msg);
             return null;
        } catch (Exception e) {
            System.err.println("DEBUG: Unexpected error parsing CAS message: " + e.getMessage() + " in message: " + msg);
            return null;
        }
    }

    private void sendMessage(String msg, InetAddress addr, int port) throws Exception {
        System.out.println("DEBUG: Sending message: " + msg + " to " + addr + ":" + port);
        byte[] bytes = msg.getBytes(StandardCharsets.UTF_8);
        DatagramPacket packet = new DatagramPacket(bytes, bytes.length, addr, port);
        socket.send(packet);
    }

    private String generateTransactionID() {
        String txID = "" + (char)('A' + random.nextInt(26)) + (char)('A' + random.nextInt(26));
        System.out.println("DEBUG: Generated transaction ID: " + txID);
        return txID;
    }

    public void close() {
        if (socket != null && !socket.isClosed()) {
            socket.close();
        }
        relayManager.shutdown();
    }    
}