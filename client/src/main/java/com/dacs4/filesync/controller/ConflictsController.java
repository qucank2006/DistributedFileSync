package com.dacs4.filesync.controller;

import com.dacs4.filesync.network.FileTransferClient;
import com.dacs4.filesync.network.TcpClient;
import com.dacs4.filesync.service.ConnectionService;
import com.dacs4.filesync.service.FileService;
import com.dacs4.filesync.shared.protocol.FileTransferCodec;
import com.dacs4.filesync.sync.ConflictRegistry;
import com.dacs4.filesync.sync.ConflictRegistry.Entry;
import com.dacs4.filesync.sync.SyncTransferManager;
import com.dacs4.filesync.util.Views;
import javafx.application.Platform;
import javafx.beans.binding.Bindings;
import javafx.fxml.FXML;
import javafx.scene.control.*;
import javafx.scene.layout.VBox;

import java.nio.file.Path;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

public final class ConflictsController {
    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("dd/MM/uuuu HH:mm:ss")
        .withZone(ZoneId.systemDefault());

    @FXML private ComboBox<Entry> conflict;
    @FXML private Label type, detectedAt, status, explanation, emptyState;
    @FXML private Label compareAvailability, resolutionStatus, previewStatus, resolvedStatus, resolvedExplanation;
    @FXML private TextField path, resolvedPath, resolvedHash;
    @FXML private TextArea localHash, expectedHash, serverHash, localContent, serverContent;
    @FXML private ScrollPane details;
    @FXML private VBox lastResolutionCard;
    @FXML private Button compare, keepLocal, keepServer;

    private final AtomicBoolean refreshPosted = new AtomicBoolean();
    private ConflictRegistry registry;
    private SyncTransferManager syncTransfers;
    private Runnable unsubscribe;
    private Path localRoot;
    private ConnectionService connection;
    private FileService transfers;
    private ConflictDiffDialog comparison;
    private boolean updatingEntries;
    private boolean resolving;
    private boolean previewPending;
    private long previewGeneration;
    private AtomicBoolean previewCancel;

    @FXML private void initialize() {
        Views.readableChoices(conflict,
            entry -> statusLabel(entry.status()) + " · " + Views.filenameFirst(entry.path()), Entry::path);
        details.managedProperty().bind(details.visibleProperty());
        emptyState.visibleProperty().bind(details.visibleProperty().not());
        emptyState.managedProperty().bind(emptyState.visibleProperty());
        conflict.valueProperty().addListener((observable, previous, current) -> {
            if (!updatingEntries && !sameEntry(previous, current)) {
                closeComparison();
                if (!resolving) {
                    clearResolutionStatus();
                }
            }
            display(current);
        });
        compareAvailability.visibleProperty().bind(compareAvailability.textProperty().isNotEmpty());
        compareAvailability.managedProperty().bind(compareAvailability.visibleProperty());
        resolutionStatus.visibleProperty().bind(resolutionStatus.textProperty().isNotEmpty());
        resolutionStatus.managedProperty().bind(resolutionStatus.visibleProperty());
        previewStatus.visibleProperty().bind(previewStatus.textProperty().isNotEmpty());
        previewStatus.managedProperty().bind(previewStatus.visibleProperty());
        display(null);
    }

    void bindConnection(ConnectionService service) {
        connection = service;
        transfers = new FileService(service);
        transfers.busyProperty().addListener((property, previous, current) -> {
            updateActions();
            if (!current && previewPending && !resolving) {
                loadPreviewIfReady();
            }
        });
        service.statusProperty().addListener((property, previous, current) -> {
            if (comparison != null && service.connectedClient() == null) {
                comparison.showFailure("Mất kết nối máy chủ. Hãy kết nối và mở lại bản so sánh.");
            }
            updateActions();
            if (service.connectedClient() != null && conflict.getValue() != null) {
                requestPreview(conflict.getValue());
            } else {
                cancelPreview();
            }
        });
        updateActions();
    }

    void bind(SyncTransferManager manager) {
        bind(manager.conflicts(), manager.localRoot(), manager);
    }

    void bind(ConflictRegistry conflicts, Path root) {
        bind(conflicts, root, null);
    }

    private void bind(ConflictRegistry conflicts, Path root, SyncTransferManager manager) {
        close();
        localRoot = root;
        registry = conflicts;
        syncTransfers = manager;
        unsubscribe = conflicts.subscribe(this::scheduleRefresh);
        refresh();
    }

    void close() {
        cancelPreview();
        closeComparison();
        if (unsubscribe != null) {
            unsubscribe.run();
            unsubscribe = null;
        }
        registry = null;
        localRoot = null;
        syncTransfers = null;
        resolving = false;
        updateActions();
    }

    private void scheduleRefresh() {
        if (refreshPosted.compareAndSet(false, true)) {
            Platform.runLater(() -> {
                refreshPosted.set(false);
                refresh();
            });
        }
    }

    private void refresh() {
        if (registry == null) {
            return;
        }
        Entry selected = conflict.getValue();
        var entries = registry.unresolvedSnapshot();
        if (conflict.getItems().equals(entries)) {
            return;
        }
        Entry next = entries.stream().filter(entry -> sameEntry(selected, entry))
            .findFirst().orElse(entries.isEmpty() ? null : entries.getFirst());
        updatingEntries = true;
        try {
            conflict.getItems().setAll(entries);
            conflict.setValue(next);
        } finally {
            updatingEntries = false;
        }
        if (!sameEntry(selected, next)) {
            closeComparison();
        }
        display(next);
    }

    private void display(Entry entry) {
        conflict.setDisable(resolving || conflict.getItems().isEmpty());
        details.setVisible(entry != null);
        updateActions();
        if (entry == null) {
            cancelPreview();
            localContent.clear();
            serverContent.clear();
            previewStatus.setText("");
            return;
        }
        path.setText(entry.path());
        path.setTooltip(Views.fullText(entry.path()));
        type.setText(typeLabel(entry.type()));
        detectedAt.setText(TIME.format(entry.detectedAt()));
        status.setText(statusLabel(entry.status()));
        status.getStyleClass().setAll("label", "badge", switch (entry.status()) {
            case OPEN -> "danger";
            case RESOLVED -> "success";
            case REQUIRES_RECONCILIATION -> "warning";
        });
        localHash.setText(entry.localSha256());
        expectedHash.setText(entry.expectedSha256());
        serverHash.setText(entry.serverSha256());
        explanation.setText(entry.explanation());
        localContent.clear();
        serverContent.clear();
        previewStatus.setText("");
        requestPreview(entry);
    }

    private void requestPreview(Entry entry) {
        cancelPreview();
        if (entry == null || localRoot == null || transfers == null) {
            return;
        }
        TcpClient session = connection == null ? null : connection.connectedClient();
        if (session == null || !session.isOpen() || !session.supportsReconciliation()) {
            return;
        }
        previewPending = true;
        if (!resolving && !transfers.busyProperty().get()) {
            loadPreviewIfReady();
        }
    }

    private void loadPreviewIfReady() {
        Entry selected = conflict.getValue();
        TcpClient session = connection == null ? null : connection.connectedClient();
        if (!previewPending || resolving || selected == null || localRoot == null || transfers == null
                || transfers.busyProperty().get() || session == null || !session.isOpen()
                || !session.supportsReconciliation()) {
            return;
        }
        previewPending = false;
        long generation = ++previewGeneration;
        AtomicBoolean cancelled = new AtomicBoolean();
        previewCancel = cancelled;
        previewStatus.setText("Đang tải nội dung cục bộ và máy chủ…");
        transfers.loadConflictPreview(localRoot, selected.path(), cancelled::get, preview -> {
            if (generation != previewGeneration || cancelled.get() || !sameEntry(selected, conflict.getValue())
                    || session != connection.connectedClient()) {
                return;
            }
            localContent.setText(preview.localText());
            serverContent.setText(preview.serverText());
            localContent.positionCaret(0);
            serverContent.positionCaret(0);
            if ((localHash.getText() == null || localHash.getText().isBlank()) && preview.localSha256() != null) {
                localHash.setText(preview.localSha256());
            }
            if ((serverHash.getText() == null || serverHash.getText().isBlank()) && preview.serverSha256() != null) {
                serverHash.setText(preview.serverSha256());
            }
            previewStatus.setText(preview.note());
        }, error -> {
            if (generation != previewGeneration || cancelled.get() || !sameEntry(selected, conflict.getValue())) {
                return;
            }
            previewStatus.setText("Không thể tải nội dung xem trước: "
                + (error.getMessage() == null ? "Lỗi không xác định." : error.getMessage()));
        });
    }

    private void cancelPreview() {
        previewPending = false;
        previewGeneration++;
        if (previewCancel != null) {
            previewCancel.set(true);
            previewCancel = null;
        }
    }

    private static boolean sameEntry(Entry a, Entry b) {
        return Objects.equals(a == null ? null : a.id(), b == null ? null : b.id());
    }

    private void updateActions() {
        var session = connection == null ? null : connection.connectedClient();
        Entry entry = conflict.getValue();
        boolean selected = entry != null && localRoot != null;
        boolean connected = session != null && session.isOpen();
        boolean compareSupported = connected && session.supportsReconciliation();
        boolean resolveSupported = connected && session.supportsConflictResolution()
            && syncTransfers != null && entry != null && entry.status() != ConflictRegistry.Status.RESOLVED;
        boolean busy = resolving || (transfers != null && transfers.busyProperty().get());

        conflict.setDisable(resolving || conflict.getItems().isEmpty());
        compare.setDisable(!selected || !compareSupported || comparison != null || busy);
        keepLocal.setDisable(!selected || !resolveSupported || comparison != null || busy);
        keepServer.setDisable(!selected || !resolveSupported || comparison != null || busy);

        if (!selected) {
            compareAvailability.setText("");
        } else if (!connected) {
            compareAvailability.setText("Kết nối máy chủ để so sánh nội dung và xử lý xung đột.");
        } else if (!compareSupported) {
            compareAvailability.setText("Máy chủ không hỗ trợ kiểm tra bản chụp tệp.");
        } else if (!session.supportsConflictResolution()) {
            compareAvailability.setText("Máy chủ chưa hỗ trợ xử lý xung đột trực tiếp.");
        } else if (syncTransfers == null) {
            compareAvailability.setText("Chưa gắn bộ đồng bộ để áp dụng kết quả xử lý xung đột.");
        } else {
            compareAvailability.setText("");
        }
    }

    @FXML private void keepLocal() {
        resolve(FileTransferCodec.RESOLVE_KEEP_LOCAL);
    }

    @FXML private void keepServer() {
        resolve(FileTransferCodec.RESOLVE_KEEP_SERVER);
    }

    private void resolve(int choice) {
        Button source = choice == FileTransferCodec.RESOLVE_KEEP_LOCAL ? keepLocal : keepServer;
        if (source.isDisabled()) {
            return;
        }
        Entry selected = conflict.getValue();
        TcpClient session = connection.connectedClient();
        String choiceLabel = choice == FileTransferCodec.RESOLVE_KEEP_LOCAL ? "Giữ bản cục bộ" : "Giữ bản máy chủ";
        cancelPreview();
        setResolving(true);
        showResolutionStatus("Đang kiểm tra phiên bản hiện tại trên cục bộ và máy chủ…", "muted-text");
        transfers.prepareResolution(localRoot, selected.path(), snapshot -> {
            if (!isSelectionCurrent(session, selected)) {
                finishResolution("", "muted-text");
                return;
            }
            if (!confirmResolution(session, selected, choice, snapshot) || !isSelectionCurrent(session, selected)) {
                finishResolution("", "muted-text");
                return;
            }
            localHash.setText(snapshot.local().sha256());
            serverHash.setText(snapshot.serverSha256());
            showResolutionStatus("Đang gửi yêu cầu \"" + choiceLabel + "\" tới máy chủ…", "muted-text");
            transfers.resolveConflict(syncTransfers, localRoot, selected.id(), selected.path(), choice, snapshot,
                finalHash -> {
                    String summary = "Đã xử lý xung đột (" + choiceLabel + "). "
                        + "Trạng thái: Đã xử lý (RESOLVED). SHA-256 cuối: " + finalHash;
                    showLastResolution(selected.path(), finalHash, summary);
                    finishResolution(summary, "success-text");
                    refresh();
                    showSuccessDialog(selected.path(), choiceLabel, choice, finalHash);
                },
                error -> {
                    if (error instanceof FileTransferClient.Failure failure
                            && failure.resultCode() == FileTransferCodec.RESULT_CONFLICT) {
                        finishResolution("Xung đột không thể áp dụng do dữ liệu đã thay đổi (stale): "
                            + failure.getMessage() + " Vui lòng kiểm tra và so sánh lại.", "warning-text");
                    } else if (session != connection.connectedClient() || !session.isOpen()) {
                        finishResolution("Mất kết nối trong khi xử lý xung đột. Vui lòng kết nối lại và kiểm tra trạng thái tệp.",
                            "warning-text");
                    } else {
                        finishResolution("Xử lý xung đột thất bại: "
                            + (error.getMessage() == null ? "Lỗi không xác định." : error.getMessage()), "danger-text");
                    }
                    if (sameEntry(selected, conflict.getValue())) {
                        requestPreview(selected);
                    }
                });
        }, error -> {
            finishResolution("Không thể xác minh phiên bản hiện tại: "
                + (error.getMessage() == null ? "Lỗi không xác định." : error.getMessage()), "danger-text");
            if (sameEntry(selected, conflict.getValue())) {
                requestPreview(selected);
            }
        });
    }

    private boolean isSelectionCurrent(TcpClient session, Entry selected) {
        return session != null && session == connection.connectedClient() && session.isOpen()
            && sameEntry(selected, conflict.getValue())
            && conflict.getValue() != null && conflict.getValue().status() != ConflictRegistry.Status.RESOLVED;
    }

    private boolean confirmResolution(TcpClient session, Entry selected, int choice,
                                      FileService.ResolutionSnapshot snapshot) {
        boolean keepLocalChoice = choice == FileTransferCodec.RESOLVE_KEEP_LOCAL;
        String retained = keepLocalChoice ? "Bản cục bộ (Local)" : "Bản máy chủ (Server)";
        String replaced = keepLocalChoice ? "bản máy chủ hiện tại" : "bản cục bộ trên thiết bị này";
        String historyNote = keepLocalChoice
            ? "Phiên bản máy chủ hiện tại sẽ được lưu vào Lịch sử phiên bản trước khi thay thế."
            : "Phiên bản máy chủ được giữ nguyên và không tạo phiên bản trùng lặp trong Lịch sử phiên bản.";
        var confirm = new ButtonType(keepLocalChoice ? "Giữ bản cục bộ" : "Giữ bản máy chủ",
            ButtonBar.ButtonData.OK_DONE);
        var cancel = new ButtonType("Hủy", ButtonBar.ButtonData.CANCEL_CLOSE);
        var dialog = new Alert(Alert.AlertType.CONFIRMATION,
            "Tệp: " + selected.path()
                + "\nPhiên bản được giữ lại: " + retained
                + "\nThay thế: " + replaced + " sẽ bị thay thế bằng phiên bản đã chọn."
                + "\n\nSHA-256 cục bộ: " + snapshot.local().sha256()
                + "\nSHA-256 máy chủ: " + snapshot.serverSha256()
                + "\n\n" + historyNote
                + "\nSau khi máy chủ xác nhận, tất cả thiết bị đang kết nối sẽ đồng bộ về phiên bản đã chọn.",
            confirm, cancel);
        dialog.initOwner(compare.getScene().getWindow());
        dialog.setTitle("Xác nhận xử lý xung đột");
        dialog.setHeaderText("Xác nhận chọn " + retained + " làm phiên bản chuẩn?");
        dialog.setGraphic(null);
        dialog.getDialogPane().setPrefWidth(560);
        dialog.getDialogPane().getStylesheets().addAll(compare.getScene().getRoot().getStylesheets());
        var confirmButton = (Button) dialog.getDialogPane().lookupButton(confirm);
        confirmButton.setDefaultButton(false);
        confirmButton.getStyleClass().add("primary");
        confirmButton.disableProperty().bind(Bindings.createBooleanBinding(
            () -> session != connection.connectedClient() || !session.isOpen(), connection.statusProperty()));
        ((Button) dialog.getDialogPane().lookupButton(cancel)).setDefaultButton(true);
        try {
            return dialog.showAndWait().filter(confirm::equals).isPresent();
        } finally {
            confirmButton.disableProperty().unbind();
        }
    }

    private void showSuccessDialog(String filePath, String choiceLabel, int choice, String finalHash) {
        String historyNote = choice == FileTransferCodec.RESOLVE_KEEP_LOCAL
            ? "Phiên bản máy chủ trước đó đã được lưu vào Lịch sử phiên bản."
            : "Phiên bản máy chủ được giữ nguyên trong Lịch sử phiên bản.";
        var alert = new Alert(Alert.AlertType.INFORMATION,
            "Tệp: " + filePath
                + "\nLựa chọn: " + choiceLabel
                + "\nTrạng thái: Đã xử lý (RESOLVED)"
                + "\nSHA-256 cuối: " + finalHash
                + "\n\n" + historyNote
                + "\nMáy chủ đã thông báo tới tất cả thiết bị đang kết nối để đồng bộ phiên bản này.",
            new ButtonType("Đóng", ButtonBar.ButtonData.OK_DONE));
        alert.initOwner(compare.getScene().getWindow());
        alert.setTitle("Đã xử lý xung đột");
        alert.setHeaderText("Xử lý xung đột thành công");
        alert.setGraphic(null);
        alert.getDialogPane().setPrefWidth(540);
        alert.getDialogPane().getStylesheets().addAll(compare.getScene().getRoot().getStylesheets());
        alert.showAndWait();
    }

    private void showLastResolution(String filePath, String finalHash, String message) {
        resolvedPath.setText(filePath);
        resolvedPath.setTooltip(Views.fullText(filePath));
        resolvedStatus.setText(statusLabel(ConflictRegistry.Status.RESOLVED));
        resolvedStatus.getStyleClass().setAll("label", "badge", "success");
        resolvedHash.setText(finalHash);
        resolvedHash.setTooltip(Views.fullText(finalHash));
        resolvedExplanation.setText(message);
        lastResolutionCard.setVisible(true);
        lastResolutionCard.setManaged(true);
    }

    private void setResolving(boolean value) {
        resolving = value;
        updateActions();
    }

    private void finishResolution(String message, String style) {
        setResolving(false);
        showResolutionStatus(message, style);
    }

    private void showResolutionStatus(String message, String style) {
        resolutionStatus.setText(message);
        resolutionStatus.getStyleClass().setAll("label", style);
    }

    private void clearResolutionStatus() {
        resolutionStatus.setText("");
    }

    @FXML private void compare() {
        if (compare.isDisabled()) {
            return;
        }
        Entry selected = conflict.getValue();
        var session = connection.connectedClient();
        var dialog = new ConflictDiffDialog(compare.getScene().getWindow(),
            compare.getScene().getRoot().getStylesheets(), selected.path());
        comparison = dialog;
        dialog.setOnHidden(event -> {
            dialog.cancelCapture();
            if (comparison == dialog) {
                comparison = null;
                updateActions();
            }
        });
        dialog.show();
        updateActions();
        transfers.compare(localRoot, selected.path(), dialog::cancelled, result -> {
            if (comparison == dialog && !dialog.cancelled() && session == connection.connectedClient()
                    && sameEntry(selected, conflict.getValue())) {
                dialog.showResult(result);
            }
        }, error -> {
            if (comparison == dialog && !dialog.cancelled()) {
                dialog.showFailure(error.getMessage() == null ? "Không thể chuẩn bị bản so sánh." : error.getMessage());
            }
        });
    }

    private void closeComparison() {
        if (comparison != null) {
            comparison.cancelCapture();
            comparison.close();
        }
    }

    private static String typeLabel(ConflictRegistry.Type type) {
        return switch (type) {
            case SERVER_BASE_MISMATCH -> "Bản gốc trên máy chủ không khớp";
            case LOCAL_EDITS -> "Có thay đổi cục bộ";
            case LOCAL_CHANGED_DURING_DOWNLOAD -> "Tệp thay đổi trong khi tải";
            case NOTIFICATION_CHAIN -> "Chuỗi cập nhật không đầy đủ";
            case RECONCILIATION -> "Đối chiếu tệp";
        };
    }

    private static String statusLabel(ConflictRegistry.Status status) {
        return switch (status) {
            case OPEN -> "Chưa xử lý";
            case RESOLVED -> "Đã xử lý";
            case REQUIRES_RECONCILIATION -> "Cần đối chiếu";
        };
    }
}
