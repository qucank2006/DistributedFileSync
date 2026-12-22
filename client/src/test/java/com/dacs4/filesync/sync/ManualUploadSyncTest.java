package com.dacs4.filesync.sync;

import com.dacs4.filesync.Main;
import com.dacs4.filesync.controller.FilesController;
import com.dacs4.filesync.controller.ShellController;
import com.dacs4.filesync.network.FileTransferClient;
import com.dacs4.filesync.network.TcpClient;
import com.dacs4.filesync.server.config.ServerConfig;
import com.dacs4.filesync.server.network.TcpServer;
import com.dacs4.filesync.service.ConnectionService;
import com.dacs4.filesync.service.FileService;
import com.dacs4.filesync.shared.protocol.FileTransferCodec;
import javafx.application.Platform;
import javafx.fxml.FXMLLoader;
import javafx.scene.Parent;
import javafx.scene.Scene;
import javafx.scene.control.Button;
import javafx.scene.control.TextField;
import javafx.stage.Stage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.reflect.Field;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(45)
class ManualUploadSyncTest {
    @TempDir Path temporary;
    private Path storage;
    private Path client1Sync;
    private Path client2Sync;
    private Path externalDir;
    private TcpServer server;
    private int port;

    private ConnectionService connection1;
    private SyncTransferManager manager1;
    private SyncCoordinator watcher1;
    private FileService fileService1;

    private TcpClient client2;
    private SyncTransferManager manager2;

    private final AtomicInteger peerCreateCount = new AtomicInteger();
    private final AtomicInteger peerModifyCount = new AtomicInteger();

    @BeforeEach
    void setUp() throws Exception {
        ReconciliationTest.startJavaFx();
        storage = Files.createDirectory(temporary.resolve("server-storage"));
        client1Sync = Files.createDirectory(temporary.resolve("client1-sync"));
        client2Sync = Files.createDirectory(temporary.resolve("client2-sync"));
        externalDir = Files.createDirectory(temporary.resolve("external"));

        try (var socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        server = new TcpServer(new ServerConfig("127.0.0.1", port, storage, 128L * 1024 * 1024));
        Thread.ofVirtual().start(() -> {
            try {
                server.serve();
            } catch (IOException exception) {
                throw new AssertionError(exception);
            }
        });

        manager1 = new SyncTransferManager(client1Sync);
        connection1 = fx(() -> {
            var service = new ConnectionService();
            service.setSyncTransfers(manager1);
            service.connect("127.0.0.1", port);
            return service;
        });
        await(() -> fx(() -> connection1.connectedClient() != null));
        fileService1 = fx(() -> new FileService(connection1, client1Sync, manager1));
        watcher1 = SyncCoordinator.forCreateSync(client1Sync, manager1);
        watcher1.start();

        manager2 = new SyncTransferManager(client2Sync);
        manager2.setRemoteModifyAppliedListener(ignored -> peerModifyCount.incrementAndGet());
        client2 = new TcpClient();
        client2.connect("127.0.0.1", port, "client-2", event -> {
            if (event.type() == com.dacs4.filesync.shared.dto.FileChangeNotification.Type.CREATE) {
                peerCreateCount.incrementAndGet();
            }
            manager2.onRemoteChange(client2, event);
        });
        manager2.setSession(client2);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (watcher1 != null) {
            watcher1.close();
        }
        if (manager1 != null) {
            manager1.close();
        }
        if (connection1 != null) {
            fx(() -> {
                connection1.close();
                return null;
            });
        }
        if (manager2 != null) {
            manager2.close();
        }
        if (client2 != null) {
            client2.close();
        }
        if (server != null) {
            server.close();
        }
    }

    @Test
    void uploadOutsideSyncCopiesToSenderSyncsToPeerWithoutDuplicateAndSupportsModifyHistoryRestore() throws Exception {
        AtomicInteger watcherUploads = new AtomicInteger();
        manager1.setUploadCommittedListener(ignored -> watcherUploads.incrementAndGet());

        Path source = Files.writeString(externalDir.resolve("Testtt.txt"), "version-1", StandardCharsets.UTF_8);
        uploadThroughUi(fileService1, source);

        // 1. Source preserved, file exists on server and in sender's sync root with exact bytes.
        assertEquals("version-1", Files.readString(source));
        assertEquals("version-1", Files.readString(storage.resolve("Testtt.txt")));
        assertEquals("version-1", Files.readString(client1Sync.resolve("Testtt.txt")));
        assertEquals(sha256("version-1"), sha256(Files.readString(client1Sync.resolve("Testtt.txt"))));

        // 2. Second client receives file into its own sync root.
        await(() -> hasContent(client2Sync, "Testtt.txt", "version-1"));

        // 6. Watcher CREATE event does NOT trigger a duplicate upload or conflict.
        Thread.sleep(1_200);
        assertEquals(0, watcherUploads.get(), "Manual upload publication must not trigger a second upload");
        assertEquals(1, peerCreateCount.get(), "Peer must receive exactly one CREATE notification");
        assertTrue(manager1.conflicts().snapshot().isEmpty());
        assertTrue(listVersions("Testtt.txt").isEmpty());

        // 7. Editing the file in sync root triggers MODIFY sync to server and Client 2.
        int beforeModify2 = peerModifyCount.get();
        Files.writeString(client1Sync.resolve("Testtt.txt"), "version-2", StandardCharsets.UTF_8);
        await(() -> peerModifyCount.get() > beforeModify2);
        assertEquals("version-2", Files.readString(client2Sync.resolve("Testtt.txt")));
        assertEquals("version-2", Files.readString(storage.resolve("Testtt.txt")));
        assertTrue(manager1.conflicts().snapshot().isEmpty());

        // 8. Editing again creates Version History entries.
        int beforeModify3 = peerModifyCount.get();
        Files.writeString(client1Sync.resolve("Testtt.txt"), "version-3", StandardCharsets.UTF_8);
        await(() -> peerModifyCount.get() > beforeModify3);
        assertEquals("version-3", Files.readString(client2Sync.resolve("Testtt.txt")));
        assertEquals("version-3", Files.readString(storage.resolve("Testtt.txt")));
        var versions = listVersions("Testtt.txt");
        assertEquals(2, versions.size());
        assertEquals(sha256("version-2"), versions.getFirst().sha256());
        assertEquals(sha256("version-1"), versions.getLast().sha256());

        // 9. Restoring an older version restores exact content on server and both clients.
        int beforeRestore = peerModifyCount.get();
        AtomicInteger client1RestoreApplied = new AtomicInteger();
        manager1.setRemoteModifyAppliedListener(ignored -> client1RestoreApplied.incrementAndGet());
        client2.lockFileOperation();
        try {
            new FileTransferClient(client2).restoreVersion("Testtt.txt", versions.getLast().id(), sha256("version-3"));
        } finally {
            client2.unlockFileOperation();
        }
        await(() -> peerModifyCount.get() > beforeRestore && client1RestoreApplied.get() > 0);
        assertEquals("version-1", Files.readString(storage.resolve("Testtt.txt")));
        assertEquals("version-1", Files.readString(client1Sync.resolve("Testtt.txt")));
        assertEquals("version-1", Files.readString(client2Sync.resolve("Testtt.txt")));
    }

    @Test
    void uploadFileAlreadyInsideSyncRootDoesNotCreateCopyAtRoot() throws Exception {
        Path nestedDir = Files.createDirectory(client1Sync.resolve("docs"));
        Path nestedFile = Files.writeString(nestedDir.resolve("inside.txt"), "inside-content", StandardCharsets.UTF_8);

        uploadThroughUi(fileService1, nestedFile);

        assertEquals("inside-content", Files.readString(storage.resolve("inside.txt")));
        assertEquals("inside-content", Files.readString(nestedFile));
        assertFalse(Files.exists(client1Sync.resolve("inside.txt")),
            "File already inside sync root must not be copied to sync root");
    }

    @Test
    void duplicateNameInLocalSyncIsRejectedBeforeUploadWithoutOverwriting() throws Exception {
        watcher1.close();
        watcher1 = null;
        Files.writeString(client1Sync.resolve("local-only.txt"), "keep-me", StandardCharsets.UTF_8);
        Path externalDup = Files.writeString(externalDir.resolve("local-only.txt"), "new-external", StandardCharsets.UTF_8);

        Throwable error = uploadFailure(fileService1, externalDup);
        assertInstanceOf(FileService.SyncDestinationExistsException.class, error);
        assertEquals("keep-me", Files.readString(client1Sync.resolve("local-only.txt")));
        assertEquals("new-external", Files.readString(externalDup));
        assertFalse(Files.exists(storage.resolve("local-only.txt")),
            "Upload rejected for local sync collision must not upload to server");
    }

    @Test
    void duplicateNameOnServerFailsWithoutCopyingToSync() throws Exception {
        watcher1.close();
        watcher1 = null;
        manager1.setSession(null);
        manager2.close();
        client2.lockFileOperation();
        try {
            Path peerSource = Files.writeString(externalDir.resolve("server-dup.txt"), "from-server", StandardCharsets.UTF_8);
            new FileTransferClient(client2).upload(peerSource, "server-dup.txt", () -> false, (b, t) -> {});
        } finally {
            client2.unlockFileOperation();
        }
        assertFalse(Files.exists(client1Sync.resolve("server-dup.txt")));
        Path externalDup = Files.writeString(externalDir.resolve("server-dup.txt"), "from-client1", StandardCharsets.UTF_8);

        Throwable error = uploadFailure(fileService1, externalDup);
        assertInstanceOf(FileTransferClient.Failure.class, error);
        assertEquals(FileTransferCodec.RESULT_CONFLICT, ((FileTransferClient.Failure) error).resultCode());
        assertEquals("from-server", Files.readString(storage.resolve("server-dup.txt")));
        assertFalse(Files.exists(client1Sync.resolve("server-dup.txt")),
            "Failed upload must not create a copy in sync root");
    }

    @Test
    void failedUploadDueToMissingSourceDoesNotCopyToSync() throws Exception {
        Path missing = externalDir.resolve("missing.txt");
        Throwable error = uploadFailure(fileService1, missing);
        assertNotNull(error);
        assertFalse(Files.exists(client1Sync.resolve("missing.txt")));
        assertFalse(Files.exists(storage.resolve("missing.txt")));
    }

    @Test
    void shellControllerLateBindingWiresSyncPublicationIntoExistingFileService() throws Exception {
        Path lateSyncRoot = Files.createDirectory(temporary.resolve("late-sync"));
        SyncTransferManager lateManager = new SyncTransferManager(lateSyncRoot);
        record Window(Stage stage, Parent root, ShellController shell, FilesController files) {}
        Window window = fx(() -> {
            var loader = new FXMLLoader(Main.class.getResource("view/shell.fxml"));
            Parent root = loader.load();
            ShellController shell = loader.getController();
            // Reproduce Main.start() order: bindAutomaticSync runs AFTER ShellController.initialize().
            shell.bindAutomaticSync(lateManager);
            var stage = new Stage();
            stage.setScene(new Scene(root, 1050, 650));
            stage.show();
            ((Button) root.lookup("#devices")).fire();
            ((TextField) root.lookup("#ip")).setText("127.0.0.1");
            ((TextField) root.lookup("#port")).setText(Integer.toString(port));
            ((Button) root.lookup("#connect")).fire();
            Field filesField = ShellController.class.getDeclaredField("filesController");
            filesField.setAccessible(true);
            return new Window(stage, root, shell, (FilesController) filesField.get(shell));
        });
        try {
            Field connField = FilesController.class.getDeclaredField("connection");
            connField.setAccessible(true);
            ConnectionService shellConnection = (ConnectionService) connField.get(window.files());
            await(() -> fx(() -> shellConnection.connectedClient() != null));

            Field transfersField = FilesController.class.getDeclaredField("transfers");
            transfersField.setAccessible(true);
            FileService shellFileService = (FileService) transfersField.get(window.files());

            Path source = Files.writeString(externalDir.resolve("late-bound.txt"), "shell-upload", StandardCharsets.UTF_8);
            uploadThroughUi(shellFileService, source);

            assertEquals("shell-upload", Files.readString(storage.resolve("late-bound.txt")));
            assertEquals("shell-upload", Files.readString(lateSyncRoot.resolve("late-bound.txt")));
            assertEquals("shell-upload", Files.readString(source));
        } finally {
            lateManager.close();
            fx(() -> {
                window.shell().closeConnection();
                window.stage().close();
                return null;
            });
        }
    }

    private java.util.List<com.dacs4.filesync.shared.dto.FileVersion> listVersions(String path) throws Exception {
        client2.lockFileOperation();
        try {
            return new FileTransferClient(client2).listVersions(path);
        } finally {
            client2.unlockFileOperation();
        }
    }

    private static void uploadThroughUi(FileService service, Path source) throws Exception {
        var done = new CompletableFuture<Void>();
        fx(() -> {
            service.upload(source, () -> done.complete(null), done::completeExceptionally);
            return null;
        });
        done.get(15, TimeUnit.SECONDS);
    }

    private static Throwable uploadFailure(FileService service, Path source) throws Exception {
        var failed = new CompletableFuture<Throwable>();
        fx(() -> {
            service.upload(source, () -> failed.completeExceptionally(new AssertionError("Expected upload to fail")),
                failed::complete);
            return null;
        });
        return failed.get(15, TimeUnit.SECONDS);
    }

    private static boolean hasContent(Path directory, String path, String expected) throws IOException {
        Path file = directory.resolve(path);
        return Files.isRegularFile(file) && Files.readString(file, StandardCharsets.UTF_8).equals(expected);
    }

    private static String sha256(String content) {
        return HexFormat.of().formatHex(FileTransferCodec.sha256().digest(content.getBytes(StandardCharsets.UTF_8)));
    }

    private static void await(Callable<Boolean> check) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (!check.call()) {
            assertTrue(System.nanoTime() < deadline, "Timed out waiting for condition");
            Thread.sleep(10);
        }
    }

    private static <T> T fx(Callable<T> action) throws Exception {
        var task = new FutureTask<>(action);
        Platform.runLater(task);
        return task.get(10, TimeUnit.SECONDS);
    }
}
