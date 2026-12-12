package dev.ikm.ds.rocks64;

import dev.ikm.tinkar.common.id.Nid;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

class RecordMapTest {

    private static final long CONCEPT = Nid.compose64(2, 1);
    private static final long STAMP_A = Nid.compose64(3, 1);
    private static final long STAMP_B = Nid.compose64(3, 2);

    private static RecordMap map(TestDb db) {
        return new RecordMap(db.db, db.handle(Rocks64Store.Family.ENTITIES), db.handle(Rocks64Store.Family.REFERENCES), stamp -> false);
    }

    private static RecordMap ingestingMap(TestDb db) {
        return new RecordMap(db.db, db.handle(Rocks64Store.Family.ENTITIES), db.handle(Rocks64Store.Family.REFERENCES), stamp -> false, db.recordIngest());
    }

    /** A map whose load phase seals its runs small, so that many threads seal hundreds of them. */
    private static RecordMap smallRunsMap(TestDb db) {
        return new RecordMap(db.db, db.handle(Rocks64Store.Family.ENTITIES), db.handle(Rocks64Store.Family.REFERENCES),
                stamp -> false, db.recordIngest(4096, 64));
    }

    /**
     * A map in a test's try statement, which closes it whatever the test finds, and before the
     * database. Its writer must stop before the database closes: left running, it writes to a
     * closed database, the test run crashes in RocksDB, and the failed assertion is never
     * reported. A failure of the close itself is added to the test's own failure, and does not
     * take its place.
     */
    private record Opened(RecordMap map) implements AutoCloseable {
        @Override
        public void close() {
            map.close();
        }
    }

    /** A load phase: fresh records join their pattern's run, readable at once, ingested in nid order when the phase ends. */
    @Test
    void freshRecordsOfALoadPhaseAreIngestedInNidOrder(@TempDir File dir) {
        try (TestDb db = new TestDb(dir); Opened opened = new Opened(ingestingMap(db))) {
            RecordMap map = opened.map();
            map.setLoadPhase(true);
            // Concepts, and a semantic of the next pattern: in format 3 the nid gives the kind.
            long a = Nid.compose64(2, 1);
            long b = Nid.compose64(2, 2);
            long c = Nid.compose64(4, 1);
            byte[] recordA = Records.concept(a, STAMP_A);
            byte[] recordB = Records.concept(b, STAMP_A);
            byte[] recordC = Records.concept(c, STAMP_A);
            map.put(b, recordB, true); // offered out of nid order on purpose
            map.put(a, recordA, true);
            map.put(c, recordC, true);
            assertArrayEquals(recordA, map.get(a), "readable from its run");
            assertNull(map.stored(a), "not in RocksDB yet");
            map.put(a, Records.concept(a, STAMP_B), true);
            assertEquals(2, Records.versionCount(map.get(a)), "a second version unions into the run");
            map.setLoadPhase(false);
            assertEquals(3, map.recordsIngested());
            assertEquals(2, Records.versionCount(map.stored(a)), "ingested with both versions");
            assertArrayEquals(recordC, map.stored(c));
            assertArrayEquals(recordB, map.get(b), "read after the phase");
            assertEquals(0, map.flushed(), "nothing went through the writer");
        }
    }

    /** A record that is not fresh goes through the writer even in a load phase, unioned with what is stored. */
    @Test
    void aRecordWithSomethingStoredGoesThroughTheWriterInALoadPhase(@TempDir File dir) {
        try (TestDb db = new TestDb(dir); Opened opened = new Opened(ingestingMap(db))) {
            RecordMap map = opened.map();
            map.put(CONCEPT, Records.concept(CONCEPT, STAMP_A));
            map.awaitPendingWrites();
            map.setLoadPhase(true);
            map.put(CONCEPT, Records.concept(CONCEPT, STAMP_B), false);
            map.setLoadPhase(false);
            map.awaitPendingWrites();
            assertEquals(2, Records.versionCount(map.stored(CONCEPT)));
            assertEquals(0, map.recordsIngested());
        }
    }

    /** A load phase's references are collected, sorted, written once, and pending until then. */
    @Test
    void referencesOfALoadPhaseAreIngestedSorted(@TempDir File dir) throws Exception {
        try (TestDb db = new TestDb(dir); Opened opened = new Opened(ingestingMap(db))) {
            RecordMap map = opened.map();
            map.setLoadPhase(true);
            long first = Nid.compose64(4, 1);
            long second = Nid.compose64(4, 2);
            map.addReference(CONCEPT, second);
            map.addReference(CONCEPT, first);
            map.addReference(CONCEPT, first); // the same reference twice
            assertTrue(map.pendingReferencesTo(CONCEPT).containsAll(java.util.Set.of(first, second)));
            assertNull(db.db.get(db.handle(Rocks64Store.Family.REFERENCES), Keys.reference(CONCEPT, first)), "not in RocksDB yet");
            map.setLoadPhase(false);
            assertTrue(map.pendingReferencesTo(CONCEPT).isEmpty());
            assertNotNull(db.db.get(db.handle(Rocks64Store.Family.REFERENCES), Keys.reference(CONCEPT, first)));
            assertNotNull(db.db.get(db.handle(Rocks64Store.Family.REFERENCES), Keys.reference(CONCEPT, second)));
            assertEquals(3, map.referencesIngested());
            map.awaitPendingWrites();
        }
    }

    /**
     * Many threads putting fresh records of one pattern while runs fill and seal: every record
     * is readable the moment its put returns, as the store's merge requires, and every one is
     * in RocksDB when the phase ends. With runs this small, a few thousand puts seal hundreds.
     */
    @Test
    void freshPutsUnderContentionAreAlwaysReadableAndAllIngested(@TempDir File dir) throws Exception {
        try (TestDb db = new TestDb(dir); Opened opened = new Opened(smallRunsMap(db))) {
            RecordMap map = opened.map();
            map.setLoadPhase(true);
            int threads = 8;
            int perThread = 2_000;
            java.util.concurrent.atomic.AtomicInteger unreadable = new java.util.concurrent.atomic.AtomicInteger();
            java.util.List<Thread> workers = new java.util.ArrayList<>();
            for (int t = 0; t < threads; t++) {
                int from = t * perThread;
                Thread worker = new Thread(() -> {
                    for (int i = 0; i < perThread; i++) {
                        long nid = Nid.compose64(3, from + i + 1);
                        long referencing = Nid.compose64(4, from + i + 1);
                        map.put(nid, Records.concept(nid, STAMP_A), true);
                        map.addReference(nid, referencing);
                        if (map.get(nid) == null) {
                            unreadable.incrementAndGet();
                        }
                    }
                });
                workers.add(worker);
                worker.start();
            }
            for (Thread worker : workers) {
                worker.join();
            }
            assertEquals(0, unreadable.get(), "records unreadable right after their put");
            map.setLoadPhase(false);
            assertEquals((long) threads * perThread, map.recordsIngested(), "records ingested");
            assertEquals((long) threads * perThread, map.referencesIngested(), "references ingested");
            int missing = 0;
            for (int i = 1; i <= threads * perThread; i++) {
                if (map.stored(Nid.compose64(3, i)) == null) {
                    missing++;
                }
                if (db.db.get(db.handle(Rocks64Store.Family.REFERENCES), Keys.reference(Nid.compose64(3, i), Nid.compose64(4, i))) == null) {
                    missing++;
                }
            }
            assertEquals(0, missing, "records or references missing from RocksDB after the phase");
        }
    }

    /**
     * A record offered to a run that another thread is sealing at that instant must still read
     * back: the SNOMED CT import (2026-10-08) read nine records as absent right after their put,
     * every one of them in a run that had left the open runs but had not yet joined the sealed
     * set. Many threads on one pattern with small runs make that hand-off frequent.
     */
    @Test
    void putsRacingASealAreReadable(@TempDir File dir) throws Exception {
        try (TestDb db = new TestDb(dir); Opened opened = new Opened(smallRunsMap(db))) {
            RecordMap map = opened.map();
            map.setLoadPhase(true);
            int threads = 32;
            int perThread = 2_000;
            java.util.concurrent.atomic.AtomicInteger unreadable = new java.util.concurrent.atomic.AtomicInteger();
            java.util.List<Thread> workers = new java.util.ArrayList<>();
            for (int t = 0; t < threads; t++) {
                int from = t * perThread;
                Thread worker = new Thread(() -> {
                    for (int i = 0; i < perThread; i++) {
                        long nid = Nid.compose64(3, from + i + 1);
                        map.put(nid, Records.concept(nid, STAMP_A), true);
                        if (map.get(nid) == null) {
                            unreadable.incrementAndGet();
                        }
                    }
                });
                workers.add(worker);
                worker.start();
            }
            for (Thread worker : workers) {
                worker.join();
            }
            map.setLoadPhase(false);
            assertEquals(0, unreadable.get(), "records unreadable right after their put");
            assertEquals((long) threads * perThread, map.recordsIngested(), "records ingested");
            int missing = 0;
            for (int i = 1; i <= threads * perThread; i++) {
                if (map.stored(Nid.compose64(3, i)) == null) {
                    missing++;
                }
            }
            assertEquals(0, missing, "records missing from RocksDB after the phase");
        }
    }

    /**
     * A put that saw the phase on an instant before it ended must not leave a run behind: the
     * switch waits for every offer in flight, and the drain that follows it finds every run.
     */
    @Test
    void putsRacingThePhaseEndLeaveNoRunBehind(@TempDir File dir) throws Exception {
        try (TestDb db = new TestDb(dir); Opened opened = new Opened(smallRunsMap(db))) {
            RecordMap map = opened.map();
            map.setLoadPhase(true);
            int threads = 16;
            int perThread = 3_000;
            java.util.concurrent.CountDownLatch started = new java.util.concurrent.CountDownLatch(threads);
            java.util.List<Thread> workers = new java.util.ArrayList<>();
            for (int t = 0; t < threads; t++) {
                int from = t * perThread;
                Thread worker = new Thread(() -> {
                    started.countDown();
                    for (int i = 0; i < perThread; i++) {
                        long nid = Nid.compose64(3, from + i + 1);
                        map.put(nid, Records.concept(nid, STAMP_A), true);
                    }
                });
                workers.add(worker);
                worker.start();
            }
            started.await();
            Thread.sleep(20);
            map.setLoadPhase(false);
            int openRuns = map.openRuns();
            for (Thread worker : workers) {
                worker.join();
            }
            assertEquals(0, openRuns, "runs open right after the phase ended");
            map.awaitPendingWrites();
            int missing = 0;
            for (int i = 1; i <= threads * perThread; i++) {
                if (map.stored(Nid.compose64(3, i)) == null) {
                    missing++;
                }
            }
            assertEquals(0, missing, "records missing from RocksDB after the phase and the queue drained");
        }
    }

    /**
     * A record offered to a run that another thread opened an instant before must read back.
     * A concurrent map publishes a new entry before it counts it, so for that instant the open
     * runs hold the run yet report themselves empty: FormatVersion3IT, in a loaded reactor
     * build, read two pattern chronologies as absent right after their put (2026-11-16), each
     * in the open run of the pattern of patterns, with nothing sealed and nothing ingested. Each
     * round here begins with no run open, and every thread offers a record of a new pattern at
     * once, so that one thread opens the run while the others join it.
     */
    @Test
    void aRecordOfARunAnotherThreadJustOpenedIsReadable(@TempDir File dir) throws Exception {
        try (TestDb db = new TestDb(dir); Opened opened = new Opened(ingestingMap(db))) {
            RecordMap map = opened.map();
            int threads = 4 * Runtime.getRuntime().availableProcessors();
            int rounds = 300;
            java.util.concurrent.atomic.AtomicInteger unreadable = new java.util.concurrent.atomic.AtomicInteger();
            java.util.concurrent.atomic.AtomicInteger pattern = new java.util.concurrent.atomic.AtomicInteger(100);
            // The last thread to arrive ends the round's phase, which ingests its run, and begins
            // the next one with a new pattern: every round starts with no run open.
            java.util.concurrent.CyclicBarrier start = new java.util.concurrent.CyclicBarrier(threads, () -> {
                map.setLoadPhase(false);
                map.setLoadPhase(true);
                pattern.incrementAndGet();
            });
            java.util.List<Thread> workers = new java.util.ArrayList<>();
            for (int t = 0; t < threads; t++) {
                int element = t + 1;
                Thread worker = new Thread(() -> {
                    try {
                        for (int r = 0; r < rounds; r++) {
                            start.await();
                            long nid = Nid.compose64(pattern.get(), element);
                            map.put(nid, Records.concept(nid, STAMP_A), true);
                            if (map.get(nid) == null) {
                                unreadable.incrementAndGet();
                            }
                        }
                    } catch (InterruptedException | java.util.concurrent.BrokenBarrierException e) {
                        throw new IllegalStateException(e);
                    }
                });
                workers.add(worker);
                worker.start();
            }
            for (Thread worker : workers) {
                worker.join();
            }
            map.setLoadPhase(false);
            assertEquals(0, unreadable.get(), "records unreadable right after their put, in a run another thread had just opened");
            assertEquals((long) threads * rounds, map.recordsIngested(), "records ingested");
        }
    }

    @Test
    void sortPairsOrdersByBothKeys() {
        long[] a = {5, 3, 5, 1, 3, 5, 2, 9, 9, 0, 7, 7, 7, 4, 6, 8, 5, 3, 1, 2};
        long[] b = {2, 9, 1, 1, 3, 0, 2, 1, 0, 5, 7, 1, 3, 4, 6, 8, 2, 3, 0, 2};
        RecordMap.sortPairs(a, b, a.length);
        for (int i = 1; i < a.length; i++) {
            assertTrue(a[i - 1] < a[i] || (a[i - 1] == a[i] && b[i - 1] <= b[i]), "sorted at " + i);
        }
        assertEquals(0, a[0]);
        assertEquals(9, a[a.length - 1]);
    }

    @Test
    void aRecordIsReadBackAtOnceAndWrittenBehind(@TempDir File dir) {
        try (TestDb db = new TestDb(dir); Opened opened = new Opened(map(db))) {
            RecordMap map = opened.map();
            byte[] record = Records.concept(CONCEPT, STAMP_A);
            map.put(CONCEPT, record);
            assertArrayEquals(record, map.get(CONCEPT), "read while pending");
            map.awaitPendingWrites();
            assertArrayEquals(record, map.stored(CONCEPT), "written behind");
            assertArrayEquals(record, map.get(CONCEPT), "read after the write");
            assertEquals(1, map.flushed());
        }
    }

    @Test
    void aSecondVersionUnionsWithTheFirstAtEveryStep(@TempDir File dir) {
        try (TestDb db = new TestDb(dir); Opened opened = new Opened(map(db))) {
            RecordMap map = opened.map();
            map.put(CONCEPT, Records.concept(CONCEPT, STAMP_A));
            map.awaitPendingWrites();
            map.put(CONCEPT, Records.concept(CONCEPT, STAMP_B));
            assertEquals(2, Records.versionCount(map.get(CONCEPT)), "pending unioned with stored");
            map.awaitPendingWrites();
            assertEquals(2, Records.versionCount(map.stored(CONCEPT)), "the writer unioned with stored");
            map.put(CONCEPT, Records.concept(CONCEPT, STAMP_A));
            map.put(CONCEPT, Records.concept(CONCEPT, STAMP_B));
            assertEquals(2, Records.versionCount(map.get(CONCEPT)), "the same versions again change nothing");
            // The close writes what is pending; the try statement's close then finds nothing to do.
            map.close();
            assertEquals(2, Records.versionCount(map.stored(CONCEPT)), "written by the close");
        }
    }

    /** More puts than a batch holds: every one is written and counted, so a wait for the writer ends. */
    @Test
    void everyPutOfSeveralBatchesIsWrittenAndCounted(@TempDir File dir) {
        try (TestDb db = new TestDb(dir); Opened opened = new Opened(map(db))) {
            RecordMap map = opened.map();
            int puts = 40_000;
            for (int element = 1; element <= puts; element++) {
                long nid = Nid.compose64(2, element);
                map.put(nid, Records.concept(nid, STAMP_A));
            }
            map.awaitPendingWrites();
            assertEquals(puts, map.enqueued());
            assertEquals(puts, map.flushed(), "every queued entry counted");
            for (int element = 1; element <= puts; element += 997) {
                assertNotNull(map.stored(Nid.compose64(2, element)), "element " + element + " written");
            }
            assertNotNull(map.stored(Nid.compose64(2, puts)));
        }
    }

    @Test
    void aMissingRecordIsNull(@TempDir File dir) {
        try (TestDb db = new TestDb(dir); Opened opened = new Opened(map(db))) {
            RecordMap map = opened.map();
            assertNull(map.get(Nid.compose64(2, 99)));
        }
    }

    @Test
    void severalRecordsAreReadAtOnce(@TempDir File dir) {
        try (TestDb db = new TestDb(dir); Opened opened = new Opened(map(db))) {
            RecordMap map = opened.map();
            long first = Nid.compose64(2, 1);
            long second = Nid.compose64(2, 2);
            long missing = Nid.compose64(2, 3);
            map.put(first, Records.concept(first, STAMP_A));
            map.awaitPendingWrites();
            map.put(second, Records.concept(second, STAMP_A));
            byte[][] records = map.getAll(new long[]{first, second, missing});
            assertNotNull(records[0]);
            assertNotNull(records[1], "pending records are read too");
            assertNull(records[2]);
        }
    }

    @Test
    void referencesArePendingUntilWritten(@TempDir File dir) throws Exception {
        try (TestDb db = new TestDb(dir); Opened opened = new Opened(map(db))) {
            RecordMap map = opened.map();
            long semantic = Nid.compose64(4, 1);
            map.addReference(CONCEPT, semantic);
            assertTrue(map.pendingReferencesTo(CONCEPT).contains(semantic));
            map.awaitPendingWrites();
            assertTrue(map.pendingReferencesTo(CONCEPT).isEmpty());
            assertNotNull(db.db.get(db.handle(Rocks64Store.Family.REFERENCES), Keys.reference(CONCEPT, semantic)));
        }
    }

    /**
     * A reference is found from the moment its add returns, pending or stored, even when the add
     * meets the writer clearing the component's pending references. The writer takes a written
     * reference out of the component's set and drops the set once it is empty; an add that
     * reached the set between those two steps was left in a set nothing reads, and the reference
     * was neither pending nor stored until the next batch wrote it. In a busy reactor build a
     * count of 1,000 references, taken right after the last merge, read 999 so (2026-12-11).
     * Each round here makes the two meet: the writer clears the components in the order their
     * references were added, from the moment the epoch moves, and from that same moment the test
     * adds the next references in the opposite order, so the two cross at some component.
     */
    @Test
    void aReferenceAddedWhileTheWriterClearsItsComponentIsFound(@TempDir File dir) throws Exception {
        try (TestDb db = new TestDb(dir)) {
            RecordMap map = map(db);
            int components = 256;
            int rounds = 400;
            long[] referenced = new long[components];
            long[] referencing = new long[components];
            int element = 0;
            for (int c = 0; c < components; c++) {
                referenced[c] = Nid.compose64(2, c + 1);
                referencing[c] = Nid.compose64(4, ++element);
                map.addReference(referenced[c], referencing[c]);
            }
            // The map is closed whatever a round finds: its writer must stop before the database closes.
            try {
                for (int round = 1; round <= rounds; round++) {
                    for (int c = 0; c < components; c++) {
                        referencing[c] = Nid.compose64(4, ++element);
                    }
                    long epoch = map.referenceEpoch();
                    // A record wakes the writer, which writes the references of the round before.
                    long record = Nid.compose64(3, round);
                    map.put(record, Records.concept(record, STAMP_A));
                    awaitReferenceEpochAfter(map, epoch);
                    // The writer clears in the order of the round before, so this round adds the other way.
                    if (round % 2 == 1) {
                        for (int c = components - 1; c >= 0; c--) {
                            map.addReference(referenced[c], referencing[c]);
                        }
                    } else {
                        for (int c = 0; c < components; c++) {
                            map.addReference(referenced[c], referencing[c]);
                        }
                    }
                    assertEveryReferenceIsPendingOrStored(db, map, referenced, referencing, "round " + round);
                }
            } finally {
                map.close();
            }
        }
    }

    /**
     * The same meeting in a load phase, where the thread that fills a chunk of references writes
     * it and then clears them from the pending ones: a reference another thread adds as its
     * component is cleared is found, pending or stored. Left in a dropped set, it was unseen
     * until the next chunk filled or the phase ended. Each round one thread fills the chunk and
     * clears the components first to last, and this one adds the next references last to first
     * from the moment the epoch moves.
     */
    @Test
    void aReferenceAddedWhileAChunkIsClearedIsFound(@TempDir File dir) throws Exception {
        try (TestDb db = new TestDb(dir)) {
            int components = 256;
            int rounds = 100;
            // A chunk holds two references to each component: this thread's of one round and the
            // filling thread's of the next, whose last one fills it.
            RecordMap map = new RecordMap(db.db, db.handle(Rocks64Store.Family.ENTITIES), db.handle(Rocks64Store.Family.REFERENCES),
                    stamp -> false, db.recordIngest(RecordMap.RUN_BYTES, 2 * components));
            map.setLoadPhase(true);
            long[] referenced = new long[components];
            long[] referencing = new long[components];
            int element = 0;
            for (int c = 0; c < components; c++) {
                referenced[c] = Nid.compose64(2, c + 1);
                referencing[c] = Nid.compose64(4, ++element);
                map.addReference(referenced[c], referencing[c]);
            }
            java.util.concurrent.ExecutorService filler = java.util.concurrent.Executors.newSingleThreadExecutor();
            try {
                for (int round = 1; round <= rounds; round++) {
                    long[] filling = new long[components];
                    for (int c = 0; c < components; c++) {
                        filling[c] = Nid.compose64(4, ++element);
                        referencing[c] = Nid.compose64(4, ++element);
                    }
                    long epoch = map.referenceEpoch();
                    java.util.concurrent.Future<?> filled = filler.submit(() -> {
                        for (int c = 0; c < components; c++) {
                            map.addReference(referenced[c], filling[c]);
                        }
                    });
                    awaitReferenceEpochAfter(map, epoch);
                    for (int c = components - 1; c >= 0; c--) {
                        map.addReference(referenced[c], referencing[c]);
                    }
                    filled.get(30, java.util.concurrent.TimeUnit.SECONDS);
                    assertEveryReferenceIsPendingOrStored(db, map, referenced, referencing, "round " + round);
                }
                map.setLoadPhase(false);
                assertEquals((long) components * (2 * rounds + 1), map.referencesIngested(), "references ingested");
            } finally {
                // The filling thread ends and the map closes whatever a round finds, before the database closes.
                filler.shutdown();
                filler.awaitTermination(30, java.util.concurrent.TimeUnit.SECONDS);
                map.close();
            }
        }
    }

    /** Spins until the epoch of the references column has moved: references were just written, and are about to be cleared from the pending ones. */
    private static void awaitReferenceEpochAfter(RecordMap map, long epoch) {
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(30);
        for (long spins = 0; map.referenceEpoch() == epoch; spins++) {
            if ((spins & 0xFFFF) == 0 && System.nanoTime() > deadline) {
                fail("No references were written within 30 seconds");
            }
            Thread.onSpinWait();
        }
    }

    /** Pending is read before stored, as the store reads them: the writer moves a reference from the one to the other. */
    private static void assertEveryReferenceIsPendingOrStored(TestDb db, RecordMap map, long[] referenced, long[] referencing,
                                                               String when) throws org.rocksdb.RocksDBException {
        int unseen = 0;
        for (int c = 0; c < referenced.length; c++) {
            if (!map.pendingReferencesTo(referenced[c]).contains(referencing[c])
                    && db.db.get(db.handle(Rocks64Store.Family.REFERENCES), Keys.reference(referenced[c], referencing[c])) == null) {
                unseen++;
            }
        }
        assertEquals(0, unseen, when + ": references neither pending nor stored right after their add");
    }
}
