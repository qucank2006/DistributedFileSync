package com.dacs4.filesync.service;

import com.dacs4.filesync.network.FileTransferClient;
import com.dacs4.filesync.network.TcpClient;
import com.dacs4.filesync.shared.dto.FileMetadata;
import com.dacs4.filesync.shared.dto.FileVersion;
import com.dacs4.filesync.shared.protocol.FileTransferCodec;
import javafx.beans.property.ReadOnlyBooleanProperty;
import javafx.beans.property.ReadOnlyBooleanWrapper;
import javafx.beans.property.ReadOnlyDoubleProperty;
import javafx.beans.property.ReadOnlyDoubleWrapper;
import javafx.concurrent.Task;

import java.nio.file.Path;
import java.io.IOException;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.BooleanSupplier;

/** One file operation at a time. Public methods are called from the JavaFX thread. */
public final class FileService {
    private static final System.Logger RESTORE_LOG = System.getLogger("com.dacs4.filesync.log.Restore");
    private record SyncPublication(Path root, com.dacs4.filesync.sync.SyncTransferManager manager) {}

    public static final class SyncDestinationExistsException extends java.nio.file.FileAlreadyExistsException {
        public SyncDestinationExistsException(String file) {
            super(file, null, "Tệp cùng tên đã có trong thư mục đồng bộ. Không ghi đè tệp hiện có.");
        }
    }

    private final ConnectionService connection;
    private volatile SyncPublication syncPublication;
    private final ReadOnlyBooleanWrapper busy = new ReadOnlyBooleanWrapper();
    private final ReadOnlyBooleanWrapper cancellable = new ReadOnlyBooleanWrapper();
    private final ReadOnlyDoubleWrapper progress = new ReadOnlyDoubleWrapper(-1);
    private AtomicBoolean cancellation;

    public FileService(ConnectionService connection) {
        this(connection, null, null);
    }

    public FileService(ConnectionService connection, Path syncRoot,
                       com.dacs4.filesync.sync.SyncTransferManager syncTransfers) {
        this.connection = connection;
        bindSyncPublication(syncRoot, syncTransfers);
    }

    public void bindSyncPublication(Path syncRoot, com.dacs4.filesync.sync.SyncTransferManager syncTransfers) {
        this.syncPublication = syncRoot == null ? null
            : new SyncPublication(syncRoot.toAbsolutePath().normalize(), syncTransfers);
    }

    public ReadOnlyBooleanProperty busyProperty() { return busy.getReadOnlyProperty(); }
    public ReadOnlyBooleanProperty cancellableProperty() { return cancellable.getReadOnlyProperty(); }
    public ReadOnlyDoubleProperty progressProperty() { return progress.getReadOnlyProperty(); }

    public void list(Consumer<List<FileMetadata>> success, Consumer<Throwable> failure) {
        start(false, (client, cancelled, report) -> client.list(), success, failure);
    }

    /** Fetches history on the file worker and delivers callbacks on the JavaFX thread. */
    public void listVersions(String path, Consumer<List<FileVersion>> success, Consumer<Throwable> failure) {
        startSessionOperation((client, cancelled, report) -> client.listVersions(path), success, failure);
    }

    public void readRestoreBase(String path, Consumer<String> success, Consumer<Throwable> failure) {
        startSessionOperation((client, cancelled, report) -> client.serverVersion(path)
            .orElseThrow(() -> new IOException("Tệp hiện tại không còn trên máy chủ.")).sha256(), success, error -> {
                RESTORE_LOG.log(System.Logger.Level.ERROR, "Could not verify current version for restore" + pathContext(path), error);
                failure.accept(error);
            });
    }

    public record ResolutionSnapshot(com.dacs4.filesync.sync.SyncFileRegistry.Fingerprint local, String serverSha256) {}

    public record ConflictContentPreview(String localSha256, String serverSha256,
                                         String localText, String serverText, String note) {}

    public void loadConflictPreview(Path localRoot, String path, BooleanSupplier cancelled,
                                    Consumer<ConflictContentPreview> success, Consumer<Throwable> failure) {
        startSessionOperation((client, token, report) -> {
            BooleanSupplier stop = () -> token.get() || cancelled.getAsBoolean();
            String localSha = null;
            String serverSha = null;
            String localText = "";
            String serverText = "";
            StringBuilder note = new StringBuilder();
            var root = com.dacs4.filesync.shared.protocol.FileTransferCodec.SafeRoot.existing(localRoot);
            try {
                var localFile = root.resolve(path, false);
                var fp = com.dacs4.filesync.sync.SyncFileRegistry.read(localFile, stop);
                localSha = fp.sha256();
                if (fp.size() <= LineDiff.MAX_BYTES) {
                    byte[] bytes = readPreviewBytes(localFile);
                    localText = bytes == null
                        ? ""
                        : decodePreviewText(bytes);
                    if (bytes == null) {
                        note.append("Bản cục bộ vượt 512 KiB nên không hiển thị xem trước văn bản. ");
                    }
                } else {
                    note.append("Bản cục bộ vượt 512 KiB nên không hiển thị xem trước văn bản. ");
                }
            } catch (java.nio.file.NoSuchFileException exception) {
                note.append("Không tìm thấy tệp cục bộ. ");
            }
            var server = client.serverVersion(path);
            if (server.isEmpty()) {
                note.append("Không tìm thấy tệp trên máy chủ.");
            } else {
                var version = server.get();
                serverSha = version.sha256();
                if (version.metadata().size() <= LineDiff.MAX_BYTES) {
                    Path scratch = java.nio.file.Files.createTempDirectory(
                        com.dacs4.filesync.shared.protocol.FileTransferCodec.SafeRoot.existing(
                            Path.of(System.getProperty("java.io.tmpdir"))).path(), "dfs-preview-");
                    try {
                        Path downloaded = client.downloadSnapshot(version,
                            com.dacs4.filesync.shared.protocol.FileTransferCodec.SafeRoot.existing(scratch),
                            stop, report);
                        byte[] bytes = readPreviewBytes(downloaded);
                        serverText = bytes == null ? "" : decodePreviewText(bytes);
                        if (bytes == null) {
                            note.append("Bản máy chủ vượt 512 KiB nên không hiển thị xem trước văn bản.");
                        }
                    } finally {
                        try (var walk = java.nio.file.Files.walk(scratch)) {
                            for (Path entry : walk.sorted(java.util.Comparator.reverseOrder()).toList()) {
                                java.nio.file.Files.deleteIfExists(entry);
                            }
                        } catch (IOException ignored) { }
                    }
                } else {
                    note.append("Bản máy chủ vượt 512 KiB nên không hiển thị xem trước văn bản.");
                }
            }
            return new ConflictContentPreview(localSha, serverSha, localText, serverText, note.toString().strip());
        }, success, failure);
    }

    private static byte[] readPreviewBytes(Path file) throws IOException {
        try (var input = java.nio.file.Files.newInputStream(file, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
            byte[] bytes = input.readNBytes(LineDiff.MAX_BYTES + 1);
            return bytes.length > LineDiff.MAX_BYTES ? null : bytes;
        }
    }

    private static String decodePreviewText(byte[] bytes) {
        try {
            return java.nio.charset.StandardCharsets.UTF_8.newDecoder()
                .decode(java.nio.ByteBuffer.wrap(bytes)).toString();
        } catch (java.nio.charset.CharacterCodingException exception) {
            return "[Tệp nhị phân hoặc không phải UTF-8 — vui lòng kiểm tra bằng SHA-256]";
        }
    }

    public void prepareResolution(Path localRoot, String path,
                                  Consumer<ResolutionSnapshot> success, Consumer<Throwable> failure) {
        startSessionOperation((client, token, report) -> {
            var root = com.dacs4.filesync.shared.protocol.FileTransferCodec.SafeRoot.existing(localRoot);
            var local = com.dacs4.filesync.sync.SyncFileRegistry.read(root.resolve(path, false), token::get);
            var server = client.serverVersion(path)
                .orElseThrow(() -> new FileTransferClient.Failure(FileTransferCodec.RESULT_CONFLICT,
                    "Không tìm thấy tệp hiện tại trên máy chủ."));
            return new ResolutionSnapshot(local, server.sha256());
        }, success, failure);
    }

    public void resolveConflict(com.dacs4.filesync.sync.SyncTransferManager manager,
                                Path localRoot, UUID conflictId, String path, int choice,
                                ResolutionSnapshot snapshot, Consumer<String> success, Consumer<Throwable> failure) {
        TcpClient session = connection.connectedClient();
        startSessionOperation((client, token, report) -> {
            var root = com.dacs4.filesync.shared.protocol.FileTransferCodec.SafeRoot.existing(localRoot);
            Path localFile = root.resolve(path, false);
            var currentLocal = com.dacs4.filesync.sync.SyncFileRegistry.read(localFile, token::get);
            if (!snapshot.local().equals(currentLocal)) {
                throw new FileTransferClient.Failure(FileTransferCodec.RESULT_CONFLICT,
                    "Tệp cục bộ đã thay đổi sau khi xác nhận. Vui lòng kiểm tra lại trước khi xử lý.");
            }
            String finalHash = choice == FileTransferCodec.RESOLVE_KEEP_LOCAL
                ? client.resolveConflictKeepLocal(conflictId, path, localFile,
                    snapshot.local().sha256(), snapshot.serverSha256(), token::get, report)
                : client.resolveConflictKeepServer(conflictId, path,
                    snapshot.local().sha256(), snapshot.serverSha256());
            String label = choice == FileTransferCodec.RESOLVE_KEEP_LOCAL ? "Giữ bản cục bộ" : "Giữ bản máy chủ";
            String explanation = "Đã xử lý xung đột (" + label + "). SHA-256 cuối: " + finalHash;
            if (manager != null) {
                manager.applyResolvedConflict(session, conflictId, path, snapshot.local(), finalHash,
                    client, token::get, explanation);
            }
            return finalHash;
        }, success, failure);
    }

    public void compare(Path localRoot, String path, BooleanSupplier cancelled,
                        Consumer<ConflictComparison.Result> success, Consumer<Throwable> failure) {
        startSessionOperation((client, token, report) ->
            ConflictComparison.capture(client, localRoot, path, () -> token.get() || cancelled.getAsBoolean(), report),
            success, failure);
    }

    public void restoreVersion(String path, UUID versionId, String expectedHash, Runnable success,
                               Consumer<Throwable> failure) {
        startSessionOperation((client, cancelled, report) -> {
            client.restoreVersion(path, versionId, expectedHash);
            return null;
        }, ignored -> {
            RESTORE_LOG.log(System.Logger.Level.INFO, "Client confirmed restore" + pathContext(path));
            success.run();
        }, error -> {
            boolean conflict = error instanceof FileTransferClient.Failure rejected
                && rejected.resultCode() == FileTransferCodec.RESULT_CONFLICT;
            RESTORE_LOG.log(conflict ? System.Logger.Level.WARNING : System.Logger.Level.ERROR,
                (conflict ? "Client restore rejected; current version changed" : "Client restore could not be confirmed")
                    + pathContext(path), error);
            failure.accept(error);
        });
    }

    private static String pathContext(String path) {
        return FileTransferCodec.validRelativePath(path) ? ": " + path : "";
    }

    private <T> void startSessionOperation(Operation<T> operation, Consumer<T> success, Consumer<Throwable> failure) {
        TcpClient session = connection.connectedClient();
        if (session == null || !session.isOpen()) {
            failure.accept(new IOException("Phiên kết nối không còn hoạt động."));
            return;
        }
        if (busy.get()) {
            failure.accept(new IllegalStateException("Đang thực hiện thao tác tệp khác."));
            return;
        }
        start(false, operation, result -> {
            if (connection.connectedClient() == session && session.isOpen()) {
                success.accept(result);
            } else {
                failure.accept(new IOException("Phiên kết nối đã thay đổi."));
            }
        }, failure);
    }

    public void upload(Path path, Runnable success, Consumer<Throwable> failure) {
        TcpClient session = connection.connectedClient();
        start(true, (client, cancelled, report) -> {
            SyncPublication publication = syncPublication;
            if (publication != null) {
                checkOutsideSyncDestination(path, publication.root());
            }
            String uploadedHash = client.uploadWithDigest(path, cancelled::get, report);
            if (publication != null) {
                publishUploadedCopy(session, path, uploadedHash, publication);
            }
            return null;
        }, ignored -> success.run(), failure);
    }

    private static void checkOutsideSyncDestination(Path source, Path syncRoot) throws IOException {
        Path input = source.toAbsolutePath().normalize();
        if (!java.nio.file.Files.exists(input, java.nio.file.LinkOption.NOFOLLOW_LINKS)
                || isInsideSyncRoot(input, syncRoot)) {
            return;
        }
        String name = input.getFileName().toString();
        if (!FileTransferCodec.validRelativePath(name)) {
            return;
        }
        if (java.nio.file.Files.isDirectory(syncRoot)) {
            Path candidate = syncRoot.resolve(name);
            if (java.nio.file.Files.exists(candidate, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
                throw new SyncDestinationExistsException(candidate.toString());
            }
        }
    }

    private static boolean isInsideSyncRoot(Path input, Path syncRoot) {
        if (input.startsWith(syncRoot)) {
            return true;
        }
        try {
            if (java.nio.file.Files.exists(syncRoot) && java.nio.file.Files.exists(input)) {
                return input.toRealPath().startsWith(syncRoot.toRealPath());
            }
        } catch (IOException ignored) {
            // Fall back to normalized path comparison.
        }
        return false;
    }

    private static void publishUploadedCopy(TcpClient session, Path source, String uploadedHash,
                                            SyncPublication publication) throws IOException {
        Path input = source.toAbsolutePath().normalize();
        Path syncRoot = publication.root();
        if (isInsideSyncRoot(input, syncRoot)) {
            return;
        }
        var root = new com.dacs4.filesync.shared.protocol.FileTransferCodec.SafeRoot(syncRoot);
        String name = input.getFileName().toString();
        Path target = root.resolve(name, true);
        Path parent = target.getParent();
        if (parent == null) {
            throw new IOException("Invalid sync destination");
        }
        java.nio.file.Files.createDirectories(parent);
        target = root.resolve(name, true);
        Path destination = target;
        com.dacs4.filesync.sync.SyncTransferManager manager = publication.manager();
        if (manager != null) {
            manager.publishUiUpload(session, syncRoot.relativize(destination), uploadedHash,
                () -> copyNew(input, destination, uploadedHash));
        } else {
            copyNew(input, destination, uploadedHash);
        }
    }

    private static void copyNew(Path source, Path destination, String expectedHash) throws IOException {
        if (java.nio.file.Files.exists(destination, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
            throw new SyncDestinationExistsException(destination.toString());
        }
        Path parent = destination.getParent();
        Path staging = java.nio.file.Files.createTempFile(parent, ".upload-", ".part");
        try {
            java.nio.file.Files.copy(source, staging, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
            String stagedHash = com.dacs4.filesync.sync.SyncFileRegistry.read(staging, () -> false).sha256();
            if (expectedHash != null && !expectedHash.isEmpty() && !expectedHash.equals(stagedHash)) {
                throw new IOException("Tệp nguồn đã thay đổi sau khi tải lên; chưa tạo bản sao trong thư mục đồng bộ.");
            }
            try {
                java.nio.file.Files.createLink(destination, staging);
            } catch (java.nio.file.FileAlreadyExistsException exception) {
                throw new SyncDestinationExistsException(destination.toString());
            }
        } finally {
            java.nio.file.Files.deleteIfExists(staging);
        }
    }

    public void download(FileMetadata file, Consumer<Path> success, Consumer<Throwable> failure) {
        start(true, (client, cancelled, report) -> {
            String configured = System.getProperty("filesync.download.dir");
            Path directory = configured == null
                ? Path.of(System.getProperty("user.home"), "Downloads", "DistributedFileSync")
                : Path.of(configured);
            return client.download(file, directory, cancelled::get, report);
        }, success, failure);
    }

    public void cancel() {
        if (cancellable.get()) {
            cancellation.set(true);
            cancellable.set(false);
        }
    }

    private <T> void start(boolean transfer, Operation<T> operation, Consumer<T> success,
                           Consumer<Throwable> failure) {
        TcpClient session = connection.connectedClient();
        if (busy.get() || session == null) {
            return;
        }
        AtomicBoolean token = new AtomicBoolean();
        cancellation = token;
        Task<T> task = new Task<>() {
            @Override
            protected T call() throws Exception {
                session.lockFileOperation();
                try {
                    if (token.get()) {
                        throw new FileTransferClient.Cancelled();
                    }
                    return operation.run(new FileTransferClient(session), token,
                        (bytes, total) -> updateProgress(total == 0 ? 1 : bytes, total == 0 ? 1 : total));
                } finally {
                    session.unlockFileOperation();
                }
            }
        };
        busy.set(true);
        cancellable.set(transfer);
        progress.bind(task.progressProperty());
        task.setOnSucceeded(event -> {
            finish();
            success.accept(task.getValue());
        });
        task.setOnFailed(event -> {
            finish();
            failure.accept(task.getException());
        });
        // Finish temporary-file cleanup even if JavaFX exits during the operation.
        Thread.ofPlatform().name("file-operation").start(task);
    }

    private void finish() {
        progress.unbind();
        busy.set(false);
        cancellable.set(false);
        cancellation = null;
    }

    @FunctionalInterface
    private interface Operation<T> {
        T run(FileTransferClient client, AtomicBoolean cancelled, FileTransferClient.Progress progress)
            throws Exception;
    }
}
