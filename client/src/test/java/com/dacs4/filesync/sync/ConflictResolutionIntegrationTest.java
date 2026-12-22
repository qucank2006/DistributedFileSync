package com.dacs4.filesync.sync;

import com.dacs4.filesync.network.FileTransferClient;
import com.dacs4.filesync.network.TcpClient;
import com.dacs4.filesync.server.config.ServerConfig;
import com.dacs4.filesync.server.network.TcpServer;
import com.dacs4.filesync.shared.dto.FileChangeNotification;
import com.dacs4.filesync.shared.dto.FileVersion;
import com.dacs4.filesync.shared.exception.ProtocolException;
import com.dacs4.filesync.shared.protocol.FileTransferCodec;
import com.dacs4.filesync.shared.protocol.MessageType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;

import static com.dacs4.filesync.sync.ConflictRegistry.Status.*;
import static com.dacs4.filesync.sync.ConflictRegistry.Type.*;
import static org.junit.jupiter.api.Assertions.*;

final class ConflictResolutionIntegrationTest {
    private static final FileTransferClient.Progress NO_PROGRESS = (bytes, total) -> {};
    private static final String PATH = "docs/shared.txt";

    @TempDir
    Path temp;

    private static int freePort() throws IOException {
        try (var socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static String sha256(byte[] bytes) {
        return HexFormat.of().formatHex(FileTransferCodec.sha256().digest(bytes));
    }

    private static String sha256(String text) {
        return sha256(text.getBytes(StandardCharsets.UTF_8));
    }

    private static Path write(Path root, String relative, String content) throws IOException {
        Path file = root.resolve(relative);
        Files.createDirectories(file.getParent());
        Files.writeString(file, content, StandardCharsets.UTF_8);
        return file;
    }

    private static void await(String message, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + 10_000_000_000L;
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(25);
        }
        fail("Timed out waiting for: " + message);
    }

    private record Harness(TcpServer server, Thread thread, int port, Path serverRoot) implements AutoCloseable {
        @Override
        public void close() throws InterruptedException {
            server.close();
            thread.join(5_000);
        }
    }

    private Harness startServer() throws IOException {
        Path serverRoot = Files.createDirectories(temp.resolve("server-" + UUID.randomUUID()));
        int port = freePort();
        var config = new ServerConfig("127.0.0.1", port, serverRoot, 1024 * 1024);
        var server = new TcpServer(config);
        Thread thread = Thread.ofVirtual().name("test-server").start(() -> {
            try {
                server.serve();
            } catch (IOException ignored) {
                // Expected during shutdown.
            }
        });
        return new Harness(server, thread, port, serverRoot);
    }

    private static TcpClient connectClient(int port, String name, SyncTransferManager manager,
                                           List<FileChangeNotification> received) throws IOException {
        var client = new TcpClient();
        client.connect("127.0.0.1", port, name, notification -> {
            if (received != null) {
                received.add(notification);
            }
            if (manager != null) {
                manager.onRemoteChange(client, notification);
            }
        });
        return client;
    }

    @Test
    void keepLocalReplacesServerArchivesHistoryConvergesAllClientsAndSupportsRestore() throws Exception {
        try (var harness = startServer()) {
            Path rootA = Files.createDirectories(temp.resolve("client-a"));
            Path rootB = Files.createDirectories(temp.resolve("client-b"));
            Path rootOffline = Files.createDirectories(temp.resolve("client-offline"));

            List<FileChangeNotification> eventsA = new CopyOnWriteArrayList<>();
            List<FileChangeNotification> eventsB = new CopyOnWriteArrayList<>();

            try (var managerA = new SyncTransferManager(rootA);
                 var managerB = new SyncTransferManager(rootB);
                 var managerOffline = new SyncTransferManager(rootOffline);
                 var clientA = connectClient(harness.port(), "ClientA", managerA, eventsA);
                 var clientB = connectClient(harness.port(), "ClientB", managerB, eventsB);
                 var watcherA = SyncCoordinator.forCreateSync(rootA, managerA)) {

                assertTrue(clientA.supportsConflictResolution());
                assertTrue(clientB.supportsConflictResolution());

                managerA.setSession(clientA);
                managerB.setSession(clientB);

                // Seed initial version V0 via Client A -> synced to Server and Client B.
                String v0 = "version 0\n";
                Path fileA = write(rootA, PATH, v0);
                var transferA = new FileTransferClient(clientA);
                clientA.lockFileOperation();
                try {
                    transferA.upload(fileA, PATH, () -> false, NO_PROGRESS);
                } finally {
                    clientA.unlockFileOperation();
                }
                managerA.requestReconciliation(clientA);

                await("Client A tracks baseline V0", () -> managerA.isLocallyTracked(Path.of(PATH)));
                await("Client B receives V0", () -> Files.exists(rootB.resolve(PATH)));
                assertEquals(v0, Files.readString(rootB.resolve(PATH), StandardCharsets.UTF_8));

                // Offline client gets V0 then disconnects before the conflict.
                try (var offlineSeed = connectClient(harness.port(), "ClientOffline", managerOffline, null)) {
                    managerOffline.setSession(offlineSeed);
                    await("Offline client receives V0", () -> Files.exists(rootOffline.resolve(PATH)));
                    assertEquals(v0, Files.readString(rootOffline.resolve(PATH), StandardCharsets.UTF_8));
                    managerOffline.setSession(null);
                }

                // Client A edits local file to A1 before server receives S1 (real divergent conflict).
                String a1 = "local winning version\n";
                write(rootA, PATH, a1);
                var localFp = SyncFileRegistry.read(fileA, () -> false);

                // Server moves to S1 (simulated via a separate client upload modifying V0 -> S1).
                String s1 = "server version 1\n";
                Path tempS1 = write(temp.resolve("seed-s1"), PATH, s1);
                try (var updater = connectClient(harness.port(), "Updater", null, null)) {
                    new FileTransferClient(updater).uploadModified(tempS1, PATH, sha256(v0), () -> false, NO_PROGRESS);
                }
                await("Client B syncs S1", () -> {
                    try {
                        return s1.equals(Files.readString(rootB.resolve(PATH), StandardCharsets.UTF_8));
                    } catch (IOException e) {
                        return false;
                    }
                });
                await("Client A detects real OPEN conflict", () ->
                    managerA.conflicts().unresolvedSnapshot().stream()
                        .anyMatch(entry -> PATH.equals(entry.path()) && entry.status() == OPEN));
                watcherA.start();

                var conflictEntry = managerA.conflicts().unresolvedSnapshot().getFirst();
                UUID conflictId = conflictEntry.id();
                assertEquals(OPEN, conflictEntry.status());

                // Count server versions before resolution (should contain V0).
                int versionsBefore;
                clientA.lockFileOperation();
                try {
                    versionsBefore = transferA.listVersions(PATH).size();
                } finally {
                    clientA.unlockFileOperation();
                }

                // Execute KEEP_LOCAL resolution as Client A.
                eventsA.clear();
                eventsB.clear();
                String finalHash;
                clientA.lockFileOperation();
                try {
                    finalHash = transferA.resolveConflictKeepLocal(conflictId, PATH, fileA,
                        localFp.sha256(), sha256(s1), () -> false, NO_PROGRESS);
                    managerA.applyResolvedConflict(clientA, conflictId, PATH, localFp, finalHash,
                        transferA, () -> false, "Resolved KEEP_LOCAL");
                } finally {
                    clientA.unlockFileOperation();
                }

                assertEquals(sha256(a1), finalHash);
                assertEquals(a1, Files.readString(harness.serverRoot().resolve(PATH), StandardCharsets.UTF_8));

                // Conflict status changes OPEN -> RESOLVED and disappears from unresolvedSnapshot while retained in snapshot.
                assertTrue(managerA.conflicts().unresolvedSnapshot().isEmpty());
                var retained = managerA.conflicts().snapshot().stream()
                    .filter(entry -> entry.id().equals(conflictId)).findFirst().orElseThrow();
                assertEquals(RESOLVED, retained.status());
                assertEquals(finalHash, retained.serverSha256());

                // Initiating client AND other connected client receive notification and converge.
                await("Client A receives resolution notification", () -> eventsA.stream()
                    .anyMatch(e -> PATH.equals(e.relativePath()) && e.sha256().filter(finalHash::equals).isPresent()));
                await("Client B converges to A1", () -> {
                    try {
                        return a1.equals(Files.readString(rootB.resolve(PATH), StandardCharsets.UTF_8));
                    } catch (IOException e) {
                        return false;
                    }
                });

                // Wait past WatchService quiet window to verify no duplicate upload / new conflict / extra version.
                Thread.sleep(900);
                assertTrue(managerA.conflicts().unresolvedSnapshot().isEmpty());
                assertTrue(managerB.conflicts().unresolvedSnapshot().isEmpty());

                // Previous server version S1 is preserved in Version History.
                List<FileVersion> historyAfter;
                clientA.lockFileOperation();
                try {
                    historyAfter = transferA.listVersions(PATH);
                } finally {
                    clientA.unlockFileOperation();
                }
                assertEquals(versionsBefore + 1, historyAfter.size());
                FileVersion archivedS1 = historyAfter.stream()
                    .filter(v -> v.sha256().equals(sha256(s1)))
                    .findFirst().orElseThrow(() -> new AssertionError("Previous server version S1 missing from history"));

                // Repeated KEEP_LOCAL request with identical parameters is idempotent.
                String retryHash;
                clientA.lockFileOperation();
                try {
                    retryHash = transferA.resolveConflictKeepLocal(conflictId, PATH, fileA,
                        localFp.sha256(), sha256(s1), () -> false, NO_PROGRESS);
                } finally {
                    clientA.unlockFileOperation();
                }
                assertEquals(finalHash, retryHash);

                // Offline client reconnects and reconciles to A1.
                try (var offlineReconnected = connectClient(harness.port(), "ClientOffline", managerOffline, null)) {
                    managerOffline.setSession(offlineReconnected);
                    await("Offline client reconciles to A1", () -> {
                        try {
                            return a1.equals(Files.readString(rootOffline.resolve(PATH), StandardCharsets.UTF_8));
                        } catch (IOException e) {
                            return false;
                        }
                    });
                }

                // Restore still works after conflict resolution!
                clientA.lockFileOperation();
                try {
                    transferA.restoreVersion(PATH, archivedS1.id(), finalHash);
                } finally {
                    clientA.unlockFileOperation();
                }
                assertEquals(s1, Files.readString(harness.serverRoot().resolve(PATH), StandardCharsets.UTF_8));
                await("Client B converges after restore", () -> {
                    try {
                        return s1.equals(Files.readString(rootB.resolve(PATH), StandardCharsets.UTF_8));
                    } catch (IOException e) {
                        return false;
                    }
                });
            }
        }
    }

    @Test
    void keepServerKeepsServerUnchangedConvergesClientsAndAvoidsDuplicateHistoryAndUpload() throws Exception {
        try (var harness = startServer()) {
            Path rootA = Files.createDirectories(temp.resolve("ks-client-a"));
            Path rootB = Files.createDirectories(temp.resolve("ks-client-b"));

            List<FileChangeNotification> eventsA = new CopyOnWriteArrayList<>();

            try (var managerA = new SyncTransferManager(rootA);
                 var managerB = new SyncTransferManager(rootB);
                 var clientA = connectClient(harness.port(), "ClientA", managerA, eventsA);
                 var clientB = connectClient(harness.port(), "ClientB", managerB, null);
                 var watcherA = SyncCoordinator.forCreateSync(rootA, managerA)) {

                managerA.setSession(clientA);
                managerB.setSession(clientB);
                watcherA.start();

                String serverContent = "authoritative server text\n";
                Path seed = write(temp.resolve("ks-seed"), PATH, serverContent);
                var transferA = new FileTransferClient(clientA);
                clientA.lockFileOperation();
                try {
                    transferA.upload(seed, PATH, () -> false, NO_PROGRESS);
                } finally {
                    clientA.unlockFileOperation();
                }

                await("Client B receives server content", () -> Files.exists(rootB.resolve(PATH)));

                // Client A has stale/different local text and an OPEN conflict.
                String localContent = "discarded local text\n";
                Path fileA = write(rootA, PATH, localContent);
                var localFp = SyncFileRegistry.read(fileA, () -> false);
                managerA.conflicts().report(PATH, RECONCILIATION, REQUIRES_RECONCILIATION,
                    localFp.sha256(), null, sha256(serverContent),
                    "Chưa đủ thông tin để đồng bộ an toàn. Các tệp hiện có được giữ nguyên.");
                UUID conflictId = managerA.conflicts().unresolvedSnapshot().getFirst().id();

                int versionsBefore;
                clientA.lockFileOperation();
                try {
                    versionsBefore = transferA.listVersions(PATH).size();
                } finally {
                    clientA.unlockFileOperation();
                }

                eventsA.clear();
                String finalHash;
                clientA.lockFileOperation();
                try {
                    finalHash = transferA.resolveConflictKeepServer(conflictId, PATH,
                        localFp.sha256(), sha256(serverContent));
                    managerA.applyResolvedConflict(clientA, conflictId, PATH, localFp, finalHash,
                        transferA, () -> false, "Resolved KEEP_SERVER");
                } finally {
                    clientA.unlockFileOperation();
                }

                // Server content unchanged, initiating client converges to server content.
                assertEquals(sha256(serverContent), finalHash);
                assertEquals(serverContent, Files.readString(harness.serverRoot().resolve(PATH), StandardCharsets.UTF_8));
                assertEquals(serverContent, Files.readString(fileA, StandardCharsets.UTF_8));
                assertEquals(serverContent, Files.readString(rootB.resolve(PATH), StandardCharsets.UTF_8));

                // Conflict marked RESOLVED and excluded from unresolved list.
                assertTrue(managerA.conflicts().unresolvedSnapshot().isEmpty());
                assertEquals(RESOLVED, managerA.conflicts().snapshot().getFirst().status());

                // Server notified initiating client too.
                await("Client A received KEEP_SERVER notification", () -> eventsA.stream()
                    .anyMatch(e -> PATH.equals(e.relativePath()) && e.sha256().filter(finalHash::equals).isPresent()));

                // No duplicate version created on server.
                int versionsAfter;
                clientA.lockFileOperation();
                try {
                    versionsAfter = transferA.listVersions(PATH).size();
                } finally {
                    clientA.unlockFileOperation();
                }
                assertEquals(versionsBefore, versionsAfter);

                // Wait past WatchService quiet window to ensure downloaded file is NOT re-uploaded.
                Thread.sleep(900);
                assertTrue(managerA.conflicts().unresolvedSnapshot().isEmpty());
                clientA.lockFileOperation();
                try {
                    assertEquals(versionsBefore, transferA.listVersions(PATH).size());

                    // Repeated KEEP_SERVER with same conflictId & hashes is idempotent; with different choice is rejected.
                    String retry = transferA.resolveConflictKeepServer(conflictId, PATH,
                        localFp.sha256(), sha256(serverContent));
                    assertEquals(finalHash, retry);

                    var mismatch = assertThrows(FileTransferClient.Failure.class, () ->
                        transferA.resolveConflictKeepLocal(conflictId, PATH, fileA,
                            sha256(serverContent), sha256(serverContent), () -> false, NO_PROGRESS));
                    assertEquals(FileTransferCodec.RESULT_CONFLICT, mismatch.resultCode());
                } finally {
                    clientA.unlockFileOperation();
                }
            }
        }
    }

    @Test
    void staleHashesAndPathTraversalAreRejectedSafely() throws Exception {
        try (var harness = startServer()) {
            Path rootA = Files.createDirectories(temp.resolve("sec-client-a"));
            String initial = "initial server\n";
            Path fileA = write(rootA, PATH, "local edit\n");
            var localFp = SyncFileRegistry.read(fileA, () -> false);

            try (var clientA = connectClient(harness.port(), "ClientA", null, null)) {
                var transferA = new FileTransferClient(clientA);
                Path seed = write(temp.resolve("sec-seed"), PATH, initial);
                transferA.upload(seed, PATH, () -> false, NO_PROGRESS);

                String staleServerHash = sha256("outdated server\n");
                UUID conflictId = UUID.randomUUID();

                // Stale server hash on KEEP_SERVER must fail with RESULT_CONFLICT.
                var staleKeepServer = assertThrows(FileTransferClient.Failure.class, () ->
                    transferA.resolveConflictKeepServer(conflictId, PATH, localFp.sha256(), staleServerHash));
                assertEquals(FileTransferCodec.RESULT_CONFLICT, staleKeepServer.resultCode());

                // Stale server hash on KEEP_LOCAL must fail with RESULT_CONFLICT.
                var staleKeepLocal = assertThrows(FileTransferClient.Failure.class, () ->
                    transferA.resolveConflictKeepLocal(conflictId, PATH, fileA,
                        localFp.sha256(), staleServerHash, () -> false, NO_PROGRESS));
                assertEquals(FileTransferCodec.RESULT_CONFLICT, staleKeepLocal.resultCode());

                // Stale local hash on KEEP_LOCAL must fail with RESULT_CONFLICT.
                var staleLocal = assertThrows(FileTransferClient.Failure.class, () ->
                    transferA.resolveConflictKeepLocal(UUID.randomUUID(), PATH, fileA,
                        sha256("different local\n"), sha256(initial), () -> false, NO_PROGRESS));
                assertEquals(FileTransferCodec.RESULT_CONFLICT, staleLocal.resultCode());

                // Server file must remain intact.
                assertEquals(initial, Files.readString(harness.serverRoot().resolve(PATH), StandardCharsets.UTF_8));

                // Path traversal must be rejected on codec and protocol layers.
                assertThrows(ProtocolException.class, () ->
                    FileTransferCodec.conflictResolveRequest(UUID.randomUUID(), "../escape.txt",
                        FileTransferCodec.RESOLVE_KEEP_SERVER, 0, localFp.sha256(), sha256(initial)));
                assertThrows(ProtocolException.class, () ->
                    FileTransferCodec.conflictResolveRequest(UUID.randomUUID(), "docs/../../escape.txt",
                        FileTransferCodec.RESOLVE_KEEP_LOCAL, 5, localFp.sha256(), sha256(initial)));
                assertThrows(ProtocolException.class, () ->
                    FileTransferCodec.conflictResolveRequest(UUID.randomUUID(), "/absolute.txt",
                        FileTransferCodec.RESOLVE_KEEP_SERVER, 0, localFp.sha256(), sha256(initial)));

                // Raw wire frame with invalid path triggers protocol error / rejection without modifying storage.
                byte[] badPayload = FileTransferCodec.body(out -> {
                    out.writeLong(1L);
                    out.writeLong(2L);
                    FileTransferCodec.writeText(out, "../evil.txt");
                    out.writeByte(FileTransferCodec.RESOLVE_KEEP_SERVER);
                    out.writeLong(0);
                    out.write(HexFormat.of().parseHex(localFp.sha256()));
                    out.write(HexFormat.of().parseHex(sha256(initial)));
                });
                assertThrows(IOException.class, () ->
                    clientA.exchange(MessageType.CONFLICT_RESOLVE_REQUEST, FileTransferCodec.NONE, badPayload));
                assertFalse(Files.exists(harness.serverRoot().resolve("../evil.txt").normalize()));
            }
        }
    }
}
