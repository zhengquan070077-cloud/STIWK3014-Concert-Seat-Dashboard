import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.Collectors;

public class VenueAnalyticsEngine {
    private static final int BENCHMARK_SEAT_COUNT = 100_000;
    private static final int BENCHMARK_WARMUP_RUNS = 3;
    private static final int BENCHMARK_MEASURED_RUNS = 5;

    // Immutable per-seat sample captured once so all metrics derive from a consistent snapshot
    private static final class SeatSample {
        final String category;
        final double price;
        final SeatStatus status;

        SeatSample(Seat seat) {
            this.category = seat.getCategory();
            this.price = seat.getPrice();
            this.status = seat.getStatus();
        }
    }

    // Immutable snapshot returned to UI and tests
    public static final class VenueSnapshot {
        private final Map<SeatStatus, Long> statusCounts;
        private final Map<String, Long> tierTotalCounts;
        private final Map<String, Long> tierReservedCounts;
        private final Map<String, Double> tierRevenue;
        private final long totalSeats;
        private final double totalRevenue;
        private final double occupancyRatePercent;

        public VenueSnapshot(
                Map<SeatStatus, Long> statusCounts,
                Map<String, Long> tierTotalCounts,
                Map<String, Long> tierReservedCounts,
                Map<String, Double> tierRevenue,
                long totalSeats,
                double totalRevenue,
                double occupancyRatePercent) {
            this.statusCounts = Collections.unmodifiableMap(statusCounts);
            this.tierTotalCounts = Collections.unmodifiableMap(tierTotalCounts);
            this.tierReservedCounts = Collections.unmodifiableMap(tierReservedCounts);
            this.tierRevenue = Collections.unmodifiableMap(tierRevenue);
            this.totalSeats = totalSeats;
            this.totalRevenue = totalRevenue;
            this.occupancyRatePercent = occupancyRatePercent;
        }

        public Map<SeatStatus, Long> getStatusCounts() {
            return statusCounts;
        }

        public Map<String, Long> getTierTotalCounts() {
            return tierTotalCounts;
        }

        public Map<String, Long> getTierReservedCounts() {
            return tierReservedCounts;
        }

        public Map<String, Double> getTierRevenue() {
            return tierRevenue;
        }

        public long getTotalSeats() {
            return totalSeats;
        }

        public double getTotalRevenue() {
            return totalRevenue;
        }

        public double getOccupancyRatePercent() {
            return occupancyRatePercent;
        }
    }

    public static final class BenchmarkResult {
        private final int seatCount;
        private final int availableCores;
        private final double seqRevenue;
        private final double parRevenue;
        private final double avgSeqTimeMs;
        private final double avgParTimeMs;
        private final double speedup;
        private final boolean consistent;

        public BenchmarkResult(
                int seatCount,
                int availableCores,
                double seqRevenue,
                double parRevenue,
                double avgSeqTimeMs,
                double avgParTimeMs,
                double speedup,
                boolean consistent) {
            this.seatCount = seatCount;
            this.availableCores = availableCores;
            this.seqRevenue = seqRevenue;
            this.parRevenue = parRevenue;
            this.avgSeqTimeMs = avgSeqTimeMs;
            this.avgParTimeMs = avgParTimeMs;
            this.speedup = speedup;
            this.consistent = consistent;
        }

        public double getSeqRevenue() {
            return seqRevenue;
        }

        public double getParRevenue() {
            return parRevenue;
        }

        public double getAvgSeqTimeMs() {
            return avgSeqTimeMs;
        }

        public double getAvgParTimeMs() {
            return avgParTimeMs;
        }

        public double getSpeedup() {
            return speedup;
        }

        public boolean isConsistent() {
            return consistent;
        }

        public String toFormattedString() {
            return String.format(
                    "Benchmark (%dk Seats, %d cores) | Revenue: RM %.2f | Seq: %.2f ms vs Par: %.2f ms (%.2fx) | Match: %s",
                    seatCount / 1000, availableCores, parRevenue, avgSeqTimeMs, avgParTimeMs,
                    speedup, consistent ? "OK" : "MISMATCH"
            );
        }
    }

    // Real-time status counts using Parallel Stream pipeline and concurrent merging collector
    public static Map<SeatStatus, Long> getLiveStatusCounts(List<Seat> seats) {
        return seats.parallelStream()
                .collect(Collectors.groupingByConcurrent(Seat::getStatus, Collectors.counting()));
    }

    // Real-time total revenue using Parallel Stream 3-arg reduction (identity, accumulator, combiner)
    public static double calculateLiveRevenue(List<Seat> seats) {
        return seats.parallelStream()
                .filter(seat -> seat.getStatus() == SeatStatus.RESERVED)
                .reduce(
                        0.0,
                        (partialSum, seat) -> partialSum + seat.getPrice(),
                        Double::sum
                );
    }

    // Computes a single consistent snapshot including occupancy rate and per-tier breakdowns
    public static VenueSnapshot computeLiveSnapshot(List<Seat> seats) {
        List<SeatSample> samples = new ArrayList<>(seats.size());
        for (Seat seat : seats) {
            samples.add(new SeatSample(seat));
        }

        Map<SeatStatus, Long> statusCounts = samples.parallelStream()
                .collect(Collectors.groupingByConcurrent(s -> s.status, Collectors.counting()));

        Map<String, Long> tierTotalRaw = samples.parallelStream()
                .collect(Collectors.groupingByConcurrent(s -> s.category, Collectors.counting()));

        Map<String, Long> tierReservedRaw = samples.parallelStream()
                .filter(s -> s.status == SeatStatus.RESERVED)
                .collect(Collectors.groupingByConcurrent(s -> s.category, Collectors.counting()));

        Map<String, Double> tierRevenueRaw = samples.parallelStream()
                .filter(s -> s.status == SeatStatus.RESERVED)
                .collect(Collectors.groupingByConcurrent(
                        s -> s.category,
                        Collectors.summingDouble(s -> s.price)
                ));

        // Explicit decomposition & merging via 3-arg parallel reduce (accumulator + combiner)
        double totalRevenue = samples.parallelStream()
                .filter(s -> s.status == SeatStatus.RESERVED)
                .reduce(
                        0.0,
                        (acc, sample) -> acc + sample.price,
                        Double::sum
                );

        long totalSeats = samples.size();
        long reservedSeats = statusCounts.getOrDefault(SeatStatus.RESERVED, 0L);
        double occupancyRate = totalSeats == 0 ? 0.0 : (reservedSeats * 100.0) / totalSeats;

        // Preserve consistent display order across venue tiers
        Map<String, Long> tierTotals = new LinkedHashMap<>();
        Map<String, Long> tierReserved = new LinkedHashMap<>();
        Map<String, Double> tierRevenue = new LinkedHashMap<>();
        String[] tierOrder = {"VIP", "CAT1", "CAT2"};
        for (String tier : tierOrder) {
            if (tierTotalRaw.containsKey(tier)) {
                tierTotals.put(tier, tierTotalRaw.get(tier));
                tierReserved.put(tier, tierReservedRaw.getOrDefault(tier, 0L));
                tierRevenue.put(tier, tierRevenueRaw.getOrDefault(tier, 0.0));
            }
        }

        return new VenueSnapshot(
                statusCounts, tierTotals, tierReserved, tierRevenue,
                totalSeats, totalRevenue, occupancyRate
        );
    }

    // Performance benchmark: 100,000 seats across VIP/CAT1/CAT2, warmed up & averaged, verifying seq == par
    public static BenchmarkResult runDetailedBenchmark() {
        List<Seat> massiveDataset = new ArrayList<>(BENCHMARK_SEAT_COUNT);
        Random rand = new Random(42); // Fixed seed for reproducible benchmark runs
        for (int i = 0; i < BENCHMARK_SEAT_COUNT; i++) {
            String category;
            double price;
            int bucket = i % 3;
            if (bucket == 0) {
                category = "VIP";
                price = 888.0;
            } else if (bucket == 1) {
                category = "CAT1";
                price = 588.0;
            } else {
                category = "CAT2";
                price = 288.0;
            }
            Seat s = new Seat("BENCH-" + i, category, price);
            if (rand.nextBoolean()) {
                s.setStatusUnsafe(SeatStatus.RESERVED, "User-" + i);
            }
            massiveDataset.add(s);
        }

        // Snapshot statuses once (isolated single-owner dataset) so timing measures stream work,
        // not artificial fair ReentrantReadWriteLock acquisition overhead.
        double seqRevenue = 0.0;
        double parRevenue = 0.0;

        for (int w = 0; w < BENCHMARK_WARMUP_RUNS; w++) {
            seqRevenue = sumSequential(massiveDataset);
            parRevenue = sumParallel(massiveDataset);
        }

        long totalSeqNs = 0L;
        long totalParNs = 0L;
        for (int r = 0; r < BENCHMARK_MEASURED_RUNS; r++) {
            long startSeq = System.nanoTime();
            seqRevenue = sumSequential(massiveDataset);
            totalSeqNs += (System.nanoTime() - startSeq);

            long startPar = System.nanoTime();
            parRevenue = sumParallel(massiveDataset);
            totalParNs += (System.nanoTime() - startPar);
        }

        double avgSeqMs = (totalSeqNs / (double) BENCHMARK_MEASURED_RUNS) / 1_000_000.0;
        double avgParMs = (totalParNs / (double) BENCHMARK_MEASURED_RUNS) / 1_000_000.0;
        double speedup = avgParMs > 0.0 ? avgSeqMs / avgParMs : 0.0;
        boolean consistent = Math.abs(seqRevenue - parRevenue) < 0.001;
        int cores = Runtime.getRuntime().availableProcessors();

        return new BenchmarkResult(
                BENCHMARK_SEAT_COUNT, cores, seqRevenue, parRevenue,
                avgSeqMs, avgParMs, speedup, consistent
        );
    }

    public static String runPerformanceBenchmark() {
        return runDetailedBenchmark().toFormattedString();
    }

    private static double sumSequential(List<Seat> seats) {
        return seats.stream()
                .filter(s -> s.getStatusUnsafe() == SeatStatus.RESERVED)
                .mapToDouble(Seat::getPrice)
                .sum();
    }

    private static double sumParallel(List<Seat> seats) {
        return seats.parallelStream()
                .filter(s -> s.getStatusUnsafe() == SeatStatus.RESERVED)
                .reduce(
                        0.0,
                        (partialSum, seat) -> partialSum + seat.getPrice(),
                        Double::sum
                );
    }
}
