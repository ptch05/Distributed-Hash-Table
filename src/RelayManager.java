package src;
import java.net.InetAddress;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class RelayManager {
    static class RelayInfo {
        final String originalTxID;
        final InetAddress originalSenderAddr;
        final int originalSenderPort;
        final long timestamp;

        RelayInfo(String originalTxID, InetAddress originalSenderAddr, int originalSenderPort) {
            this.originalTxID = originalTxID;
            this.originalSenderAddr = originalSenderAddr;
            this.originalSenderPort = originalSenderPort;
            this.timestamp = System.currentTimeMillis();
        }
    }

    private final Map<String, RelayInfo> pendingRelays = new ConcurrentHashMap<>();
    private final ScheduledExecutorService cleanupScheduler = Executors.newSingleThreadScheduledExecutor();
    private static final long RELAY_INFO_TIMEOUT_MS = 30000;

    public RelayManager() {
        cleanupScheduler.scheduleAtFixedRate(this::cleanupOldRelays, RELAY_INFO_TIMEOUT_MS, RELAY_INFO_TIMEOUT_MS / 2, TimeUnit.MILLISECONDS);
    }

    /** Stores pending relay information. */
    public void storePendingRelay(String innerTxID, String originalRelayTxID, InetAddress originalSenderAddr, int originalSenderPort) {
        if (innerTxID == null || originalRelayTxID == null || originalSenderAddr == null) return;
        pendingRelays.put(innerTxID, new RelayInfo(originalRelayTxID, originalSenderAddr, originalSenderPort));
    }

    /** Retrieves relay information. */
    public RelayInfo retrieveRelayInfo(String innerTxID) {
        if (innerTxID == null) return null;
        return pendingRelays.remove(innerTxID);
    }

    /** Removes expired relay entries. */
    private void cleanupOldRelays() {
        long now = System.currentTimeMillis();
        pendingRelays.entrySet().removeIf(entry -> {
            boolean expired = (now - entry.getValue().timestamp) > RELAY_INFO_TIMEOUT_MS;
            return expired;
        });
    }

    /** Shuts down the cleanup scheduler. */
    public void shutdown() {
        cleanupScheduler.shutdown();
    }
}
