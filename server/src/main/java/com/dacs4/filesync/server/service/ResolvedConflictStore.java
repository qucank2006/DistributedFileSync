package com.dacs4.filesync.server.service;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/** Bounded in-memory record of completed conflict resolutions for idempotent retries. */
public final class ResolvedConflictStore {
    private static final int MAX_ENTRIES = 1024;

    public record Entry(UUID id, String path, int choice, String expectedLocalHash,
                        String expectedServerHash, String finalHash) {
        public boolean matches(String path, int choice, String expectedLocalHash, String expectedServerHash) {
            return this.path.equals(path) && this.choice == choice
                && this.expectedLocalHash.equals(expectedLocalHash)
                && this.expectedServerHash.equals(expectedServerHash);
        }
    }

    private final Map<UUID, Entry> entries = new LinkedHashMap<>();

    public synchronized Optional<Entry> find(UUID id) {
        return Optional.ofNullable(entries.get(id));
    }

    public synchronized void record(Entry entry) {
        entries.remove(entry.id());
        if (entries.size() >= MAX_ENTRIES) {
            var oldest = entries.keySet().iterator();
            if (oldest.hasNext()) {
                oldest.next();
                oldest.remove();
            }
        }
        entries.put(entry.id(), entry);
    }
}
