// SPDX-License-Identifier: AGPL-3.0-or-later
// Copyright (C) 2026 AudioScout
package be.panako.strategy.panako.storage;

import be.panako.strategy.panako.PanakoStrategy;
import be.panako.util.Config;
import be.panako.util.Key;

import java.io.ByteArrayInputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import javax.sound.sampled.AudioFileFormat;
import javax.sound.sampled.AudioFormat;
import javax.sound.sampled.AudioInputStream;
import javax.sound.sampled.AudioSystem;

/** Standalone check with v1 and v2 SQL installed on an isolated local database. */
public final class StagedClearCheck {
    public static void main(String[] args) throws Exception {
        String url = System.getenv("PANAKO_PG_URL");
        if (url == null || !url.matches("jdbc:postgresql://127\\.0\\.0\\.1:[0-9]+/ear_storage_benchmark_engine_[a-z0-9_]+")
                || !"true".equals(System.getenv("FP_COMPACT_SEGMENTS_V2"))
                || !"true".equalsIgnoreCase(System.getenv("PANAKO_PG_COMPACT"))) {
            throw new IllegalArgumentException("Use an isolated local engine test DB with staged compact mode enabled");
        }
        Path work = Files.createTempDirectory("panako-staged-clear-");
        Path cache = Files.createDirectory(work.resolve("cache"));
        Path stale = cache.resolve("42.tdb");
        Path unrelated = cache.resolve("notes.txt");
        Path replacement = work.resolve("42.wav");
        try {
            Config.set(Key.PANAKO_CACHE_FOLDER, cache.toString());
            Config.set(Key.PANAKO_CACHE_TO_FILE, args.length == 0 ? "TRUE" : "FALSE");
            Config.set(Key.PANAKO_USE_CACHED_PRINTS, "TRUE");
            Config.set(Key.PANAKO_USE_GPU_EP_EXTRACTOR, "FALSE");
            Config.set(Key.PANAKO_STORAGE, "PG");
            Files.writeString(stale, "100 42 80 4 \n");
            Files.writeString(unrelated, "not a Panako cache entry");
            int frames = 88_200;
            AudioFormat format = new AudioFormat(44_100, 16, 1, true, false);
            try (AudioInputStream audio = new AudioInputStream(
                    new ByteArrayInputStream(new byte[frames * 2]), format, frames)) {
                AudioSystem.write(audio, AudioFileFormat.Type.WAVE, replacement.toFile());
            }
            PanakoStrategy strategy = new PanakoStrategy();
            strategy.clear();
            if (!Files.exists(unrelated)) {
                throw new AssertionError("Staged clear must preserve unrelated files in the extraction cache");
            }
            strategy.store(replacement.toString(), "replacement silence");
            PanakoResourceMetadata saved = PanakoStoragePostgres.getInstance().getMetadata(42);
            if (saved == null || saved.numFingerprints != 0 || Files.exists(stale)) {
                throw new AssertionError("Clear must not let a replacement store reuse the old cached fingerprint");
            }
            System.out.println("STAGED CLEAR INVALIDATES OLD EXTRACTION CACHE: PASS");
        } finally {
            Files.deleteIfExists(stale);
            Files.deleteIfExists(unrelated);
            Files.deleteIfExists(cache);
            Files.deleteIfExists(replacement);
            Files.deleteIfExists(work);
        }
    }
}
