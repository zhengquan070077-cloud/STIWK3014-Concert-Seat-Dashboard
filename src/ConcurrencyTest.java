import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

// Automated concurrent program test suite verifying safety, liveness, and parallel stream accuracy
public class ConcurrencyTest {
    private static int passed = 0;
    private static int failed = 0;

    public static void main(String[] args) throws Exception {
        System.out.println("=== STIWK3014 Real-Time Concert Ticketing Concurrency Test Suite ===");

        runTest("1. Single-Seat High Contention (200 threads -> no double hold/booking)",
                ConcurrencyTest::testSingleSeatNoOverbooking);
        runTest("2. Venue-Wide Bounded Pool Rush (conservation of seats, revenue, tickets)",
                ConcurrencyTest::testVenueRushConservation);
        runTest("3. Adjacent Seat Lock Ordering (20 conflicting pairs -> atomic, no deadlock)",
                ConcurrencyTest::testAdjacentSeatLockOrdering);
        runTest("4. Invalid & Duplicate Adjacent Seat Handling",
                ConcurrencyTest::testInvalidAndDuplicateAdjacentSeats);
        runTest("5. Deadlock Simulation & Lock Recovery (A01/A02)",
                ConcurrencyTest::testDeadlockRecovery);
        runTest("6. Livelock Simulation & Resolution (B01/B02)",
                ConcurrencyTest::testLivelockResolution);
        runTest("7. Parallel Stream Snapshot & 100k Benchmark Consistency",
                ConcurrencyTest::testAnalyticsAndBenchmarkConsistency);

        System.out.println("====================================================================");
        System.out.printf("SUMMARY: %d passed, %d failed%n", passed, failed);
        if (failed > 0) {
            System.exit(1);
        }
    }

    @FunctionalInterface
    private interface TestCase {
        void run() throws Exception;
    }

    private static void runTest(String name, TestCase test) {
        try {
            test.run();
            passed++;
            System.out.println("[PASS] " + name);
        } catch (Throwable t) {
            failed++;
            System.out.println("[FAIL] " + name + " -> " + t.getMessage());
        }
    }

    private static void assertTrue(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    private static void assertEquals(long expected, long actual, String message) {
        if (expected != actual) {
            throw new AssertionError(message + " (expected=" + expected + ", actual=" + actual + ")");
        }
    }

    private static void testSingleSeatNoOverbooking() throws Exception {
        ConcertVenue venue = new ConcertVenue("Test Concert", 4, 5);
        SeatAllocationService service = new SeatAllocationService(venue);

        int threadCount = 200;
        CountDownLatch startGate = new CountDownLatch(1);
        CountDownLatch doneGate = new CountDownLatch(threadCount);
        AtomicInteger holdWins = new AtomicInteger(0);
        AtomicInteger confirmWins = new AtomicInteger(0);

        for (int i = 0; i < threadCount; i++) {
            final String userId = "Contender-" + i;
            new Thread(() -> {
                try {
                    startGate.await();
                    if (service.holdSingleSeat(userId, "A01")) {
                        holdWins.incrementAndGet();
                        if (service.confirmReservation(userId, "A01")) {
                            confirmWins.incrementAndGet();
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    doneGate.countDown();
                }
            }).start();
        }

        startGate.countDown();
        assertTrue(doneGate.await(10, TimeUnit.SECONDS), "Threads did not finish in time");
        assertEquals(1, holdWins.get(), "Exactly one thread must hold A01");
        assertEquals(1, confirmWins.get(), "Exactly one thread must confirm A01");
        assertEquals(199, service.getBookingMetricsSnapshot().getRejectedRequests(), "All other 199 must be rejected");
        assertEquals(1, service.getBookingMetricsSnapshot().getIssuedTickets(), "Exactly 1 ticket must be issued");
    }

    private static void testVenueRushConservation() throws Exception {
        ConcertVenue venue = new ConcertVenue("Test Concert", 4, 5);
        SeatAllocationService service = new SeatAllocationService(venue);

        ExecutorService pool = new ThreadPoolExecutor(
                10, 20, 10L, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(100),
                new ThreadPoolExecutor.CallerRunsPolicy()
        );

        List<Seat> seats = venue.getAllSeats();
        for (int i = 0; i < 60; i++) {
            String userId = "RushUser-" + i;
            String seatId = seats.get(i % seats.size()).getSeatId();
            boolean vip = (i % 10 == 0);
            pool.execute(new UserBookingTask(userId, service, Collections.singletonList(seatId), vip));
        }

        pool.shutdown();
        assertTrue(pool.awaitTermination(30, TimeUnit.SECONDS), "Bounded pool tasks timed out");

        VenueAnalyticsEngine.VenueSnapshot snap = VenueAnalyticsEngine.computeLiveSnapshot(seats);
        long avail = snap.getStatusCounts().getOrDefault(SeatStatus.AVAILABLE, 0L);
        long hold = snap.getStatusCounts().getOrDefault(SeatStatus.ON_HOLD, 0L);
        long res = snap.getStatusCounts().getOrDefault(SeatStatus.RESERVED, 0L);

        assertEquals(20, avail + hold + res, "Total seats must be conserved");
        assertEquals(0, hold, "No seats should stay ON_HOLD after all tasks finish");

        double manualRevenue = 0.0;
        long manualReserved = 0L;
        for (Seat s : seats) {
            if (s.getStatus() == SeatStatus.RESERVED) {
                manualReserved++;
                manualRevenue += s.getPrice();
            }
        }
        assertEquals(manualReserved, res, "Parallel snapshot reserved count must match manual scan");
        assertEquals(manualReserved, service.getBookingMetricsSnapshot().getIssuedTickets(),
                "Issued ticket counter must equal reserved seats");
        assertTrue(Math.abs(manualRevenue - snap.getTotalRevenue()) < 0.001,
                "Parallel revenue must match manual sum");
        assertTrue(Math.abs(((manualReserved * 100.0) / 20.0) - snap.getOccupancyRatePercent()) < 0.001,
                "Occupancy rate must match reserved/total");
    }

    private static void testAdjacentSeatLockOrdering() throws Exception {
        ConcertVenue venue = new ConcertVenue("Test Concert", 4, 5);
        SeatAllocationService service = new SeatAllocationService(venue);

        int pairs = 20;
        CountDownLatch startGate = new CountDownLatch(1);
        CountDownLatch doneGate = new CountDownLatch(pairs);
        AtomicInteger successCount = new AtomicInteger(0);

        for (int i = 0; i < pairs; i++) {
            final String userId = "Pair-" + i;
            final List<String> seats = (i % 2 == 0)
                    ? Arrays.asList("C01", "C02")
                    : Arrays.asList("C02", "C01");
            new Thread(() -> {
                try {
                    startGate.await();
                    if (service.bookAdjacentSeatsSafe(userId, seats)) {
                        successCount.incrementAndGet();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    doneGate.countDown();
                }
            }).start();
        }

        startGate.countDown();
        assertTrue(doneGate.await(10, TimeUnit.SECONDS), "Adjacent seat threads hung (possible deadlock)");
        assertEquals(1, successCount.get(), "Exactly one conflicting pair must win C01/C02");
        assertEquals(2, service.getBookingMetricsSnapshot().getIssuedTickets(), "Winning pair must issue 2 tickets");
        String holder1 = venue.getSeat("C01").getHolderUserId();
        String holder2 = venue.getSeat("C02").getHolderUserId();
        assertTrue(holder1 != null && holder1.equals(holder2), "Both C01 and C02 must belong to the same winner");
    }

    private static void testInvalidAndDuplicateAdjacentSeats() {
        ConcertVenue venue = new ConcertVenue("Test Concert", 4, 5);
        SeatAllocationService service = new SeatAllocationService(venue);

        boolean invalidResult = service.bookAdjacentSeatsSafe("Family-Bad", Arrays.asList("D05", "D06", "D07"));
        assertTrue(!invalidResult, "Non-existent seats must fail gracefully without throwing");
        assertEquals(SeatStatus.AVAILABLE.ordinal(), venue.getSeat("D05").getStatus().ordinal(),
                "D05 must remain AVAILABLE when bundle contains invalid seats");

        boolean dupResult = service.bookAdjacentSeatsSafe("Dup-User", Arrays.asList("D01", "D01"));
        assertTrue(dupResult, "Duplicate seat ID should deduplicate and succeed once");
        assertEquals(1, service.getBookingMetricsSnapshot().getIssuedTickets(),
                "Duplicate seat ID must only issue 1 ticket");
    }

    private static void testDeadlockRecovery() throws Exception {
        ConcertVenue venue = new ConcertVenue("Test Concert", 4, 5);
        SeatAllocationService service = new SeatAllocationService(venue);

        Thread t1 = new Thread(() -> service.simulateDeadlockUnsafe("DL-1", "A01", "A02"));
        Thread t2 = new Thread(() -> service.simulateDeadlockUnsafe("DL-2", "A02", "A01"));
        t1.start();
        t2.start();
        t1.join(6000);
        t2.join(6000);

        assertTrue(!t1.isAlive() && !t2.isAlive(), "Deadlock simulation threads must recover within timeout");
        assertTrue(venue.getSeat("A01").getRwLock().writeLock().tryLock(500, TimeUnit.MILLISECONDS),
                "A01 write lock must be released after deadlock recovery");
        venue.getSeat("A01").getRwLock().writeLock().unlock();
        assertTrue(venue.getSeat("A02").getRwLock().writeLock().tryLock(500, TimeUnit.MILLISECONDS),
                "A02 write lock must be released after deadlock recovery");
        venue.getSeat("A02").getRwLock().writeLock().unlock();
    }

    private static void testLivelockResolution() throws Exception {
        ConcertVenue venue = new ConcertVenue("Test Concert", 4, 5);
        SeatAllocationService service = new SeatAllocationService(venue);

        AtomicInteger resolved = new AtomicInteger(0);
        Thread t1 = new Thread(() -> {
            if (service.simulateLivelockDemo("LL-1", "B01", "B02")) {
                resolved.incrementAndGet();
            }
        });
        Thread t2 = new Thread(() -> {
            if (service.simulateLivelockDemo("LL-2", "B02", "B01")) {
                resolved.incrementAndGet();
            }
        });
        t1.start();
        t2.start();
        t1.join(8000);
        t2.join(8000);

        assertTrue(!t1.isAlive() && !t2.isAlive(), "Livelock demo threads must terminate cleanly");
        assertEquals(2, resolved.get(), "Both threads should resolve livelock via backoff or ordered locking");
        assertTrue(venue.getSeat("B01").getRwLock().writeLock().tryLock(500, TimeUnit.MILLISECONDS),
                "B01 lock must be released after livelock demo");
        venue.getSeat("B01").getRwLock().writeLock().unlock();
        assertTrue(venue.getSeat("B02").getRwLock().writeLock().tryLock(500, TimeUnit.MILLISECONDS),
                "B02 lock must be released after livelock demo");
        venue.getSeat("B02").getRwLock().writeLock().unlock();
    }

    private static void testAnalyticsAndBenchmarkConsistency() {
        ConcertVenue venue = new ConcertVenue("Test Concert", 4, 5);
        SeatAllocationService service = new SeatAllocationService(venue);

        assertTrue(service.bookAdjacentSeatsSafe("VIP-Buyer", Arrays.asList("A01", "A02")), "Should book VIP seats");
        assertTrue(service.bookAdjacentSeatsSafe("CAT1-Buyer", Arrays.asList("B01")), "Should book CAT1 seat");
        assertTrue(service.bookAdjacentSeatsSafe("CAT2-Buyer", Arrays.asList("D03", "D04", "D05")), "Should book CAT2 seats");

        VenueAnalyticsEngine.VenueSnapshot snap = VenueAnalyticsEngine.computeLiveSnapshot(venue.getAllSeats());
        assertEquals(3, snap.getTierTotalCounts().size(), "All 3 tiers (VIP, CAT1, CAT2) must exist in 4x5 venue");
        assertEquals(5, snap.getTierTotalCounts().get("VIP"), "VIP should have 5 seats");
        assertEquals(5, snap.getTierTotalCounts().get("CAT1"), "CAT1 should have 5 seats");
        assertEquals(10, snap.getTierTotalCounts().get("CAT2"), "CAT2 should have 10 seats");

        double expectedRevenue = (2 * 888.0) + 588.0 + (3 * 288.0);
        assertTrue(Math.abs(expectedRevenue - snap.getTotalRevenue()) < 0.001, "Total revenue mismatch");
        assertTrue(Math.abs(30.0 - snap.getOccupancyRatePercent()) < 0.001, "Expected 6/20 = 30.0% occupancy");

        VenueAnalyticsEngine.BenchmarkResult bench = VenueAnalyticsEngine.runDetailedBenchmark();
        assertTrue(bench.isConsistent(), "Sequential and Parallel stream benchmark revenues must match");
        System.out.println("       " + bench.toFormattedString());
    }
}
