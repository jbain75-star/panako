// SPDX-License-Identifier: AGPL-3.0-or-later
package be.panako.strategy.panako.storage;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import be.panako.util.Config;
import be.panako.util.Key;

public class CombinedLookupBenchmark {
    public static void main(String[] args) throws Exception {
        String url = System.getenv("PANAKO_PG_URL");
        if (url == null || !url.matches("jdbc:postgresql://127\\.0\\.0\\.1:[0-9]+/ear_bench_v2_[a-z0-9_]+")) {
            throw new IllegalArgumentException("Requires an isolated ear_bench_v2_* database on localhost");
        }
        Config.set(Key.PANAKO_PG_COMPACT, "TRUE");
        Config.set(Key.PANAKO_PG_MAX_HITS_PER_HASH, "2000");
        PanakoStoragePostgres store = PanakoStoragePostgres.getInstance();
        try (BufferedReader in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
            System.out.println("ready");
            for (String line; (line = in.readLine()) != null;) {
                String[] values = line.split(" ");
                int range = Integer.parseInt(values[0]);
                for (int i = 1; i < values.length; i++) store.addToQueryQueue(Long.parseLong(values[i]));
                Map<Long,List<PanakoHit>> results = new HashMap<>();
                long start = System.nanoTime();
                store.processQueryQueue(results, range, Set.of(1, 42, 43));
                double elapsed = (System.nanoTime() - start) / 1e6;
                long rows = 0;
                long digest = 0xcbf29ce484222325L;
                for (int i = 1; i < values.length; i++) {
                    long hash = Long.parseLong(values[i]);
                    for (PanakoHit hit : results.getOrDefault(hash, List.of())) {
                        rows++;
                        digest = mix(digest, hit.originalHash);
                        digest = mix(digest, hit.matchedNearHash);
                        digest = mix(digest, hit.resourceID);
                        digest = mix(digest, hit.t);
                        digest = mix(digest, hit.f);
                    }
                }
                System.out.printf(Locale.ROOT, "{\"ms\":%.3f,\"rows\":%d,\"digest\":\"%016x\"}%n",
                        elapsed, rows, digest);
            }
        } finally {
            store.close();
        }
    }

    private static long mix(long digest, long value) {
        return (digest ^ value) * 0x100000001b3L;
    }
}
