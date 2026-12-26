import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class SeatAllocationService {
    private static final Comparator<String> SEAT_ID_COMPARATOR = (a, b) -> {
        int rowCompare = extractRowPrefix(a).compareTo(extractRowPrefix(b));
        if (rowCompare != 0) {
            return rowCompare;
        }
        return Integer.compare(extractSeatNumber(a), extractSeatNumber(b));
    };

    private final ConcertVenue venue;
    // Thread-safe observer list prevents ConcurrentModificationException under concurrent updates
    private final List<SeatUpdateListener> listeners = new CopyOnWriteArrayList<>();
    // Explicit ReentrantLock (Lock interface) serializing simulated payment gateway authorizations
    private final Lock paymentGatewayLock = new ReentrantLock(true);
    private final Random random = new Random();

    // Shared cross-seat ledger protected via intrinsic monitor synchronization (synchronized keyword)
    private int issuedTicketCount = 0;
    private int rejectedRequestCount = 0;
    private int releasedHoldCount = 0;

    public static final class BookingMetrics {
        private final int issuedTickets;
        private final int rejectedRequests;
        private final int releasedHolds;

        public BookingMetrics(int issuedTickets, int rejectedRequests, int releasedHolds) {
            this.issuedTickets = issuedTickets;
            this.rejectedRequests = rejectedRequests;
            this.releasedHolds = releasedHolds;
        }

        public int getIssuedTickets() {
            return issuedTickets;
        }

        public int getRejectedRequests() {
            return rejectedRequests;
        }

        public int getReleasedHolds() {
            return releasedHolds;
        }
    }

    private static final class PendingNotification {
        final Seat seat;
        final SeatStatus statusSnapshot;
        final String message;

        PendingNotification(Seat seat, SeatStatus statusSnapshot, String message) {
            this.seat = seat;
            this.statusSnapshot = statusSnapshot;
            this.message = message;
        }
    }

    public SeatAllocationService(ConcertVenue venue) {
        this.venue = venue;
    }

    public void addListener(SeatUpdateListener listener) {
        if (listener != null) {
            listeners.add(listener);
        }
    }

    public void logActivity(String seatId, String message) {
        Seat seat = venue.getSeat(seatId);
        if (seat != null) {
            notifyListeners(seat, seat.getStatus(), message);
        }
    }

    private void notifyListeners(Seat seat, SeatStatus statusSnapshot, String message) {
        for (SeatUpdateListener listener : listeners) {
            listener.onSeatUpdated(seat, statusSnapshot, message);
        }
    }

    // Synchronized critical section methods protecting shared cross-seat booking metrics
    private synchronized String issueNextTicket() {
        issuedTicketCount++;
        return String.format("TKT-%04d", issuedTicketCount);
    }

    private synchronized void recordRejectedRequest() {
        rejectedRequestCount++;
    }

    private synchronized void recordReleasedHold() {
        releasedHoldCount++;
    }

    public synchronized BookingMetrics getBookingMetricsSnapshot() {
        return new BookingMetrics(issuedTicketCount, rejectedRequestCount, releasedHoldCount);
    }

    // Uses ReentrantLock (fair mode) to protect payment gateway authorization independently of seat locks
    public boolean authorizePayment(String userId, String seatId, boolean willSucceed) throws InterruptedException {
        boolean locked = false;
        try {
            locked = paymentGatewayLock.tryLock(5000, TimeUnit.MILLISECONDS);
            if (!locked) {
                logActivity(seatId, String.format("[PAYMENT BUSY] %s timed out waiting for gateway lock on %s", userId, seatId));
                return false;
            }
            Thread.sleep(40 + random.nextInt(60));
            if (willSucceed) {
                logActivity(seatId, String.format("[PAYMENT OK] %s authorized payment for %s", userId, seatId));
                return true;
            } else {
                logActivity(seatId, String.format("[PAYMENT FAILED] %s payment declined/timed out for %s", userId, seatId));
                return false;
            }
        } finally {
            if (locked) {
                paymentGatewayLock.unlock();
            }
        }
    }

    // Uses ReentrantReadWriteLock write lock to protect the seat state transition critical section
    public boolean holdSingleSeat(String userId, String seatId) {
        Seat seat = venue.getSeat(seatId);
        if (seat == null || userId == null) {
            return false;
        }

        boolean acquired;
        SeatStatus statusSnapshot;
        String message;

        ReentrantReadWriteLock.WriteLock writeLock = seat.getRwLock().writeLock();
        writeLock.lock();
        try {
            if (seat.getStatusUnsafe() == SeatStatus.AVAILABLE) {
                seat.setStatusUnsafe(SeatStatus.ON_HOLD, userId);
                statusSnapshot = SeatStatus.ON_HOLD;
                message = String.format("[HOLD] %s locked seat %s (%s)", userId, seatId, seat.getCategory());
                acquired = true;
            } else {
                statusSnapshot = seat.getStatusUnsafe();
                message = String.format("[REJECTED] %s failed on %s (Already %s)", userId, seatId, statusSnapshot);
                recordRejectedRequest();
                acquired = false;
            }
        } finally {
            writeLock.unlock();
        }

        // Notify listeners strictly outside the write lock to avoid lock-ordering risks
        notifyListeners(seat, statusSnapshot, message);
        return acquired;
    }

    public boolean confirmReservation(String userId, String seatId) {
        Seat seat = venue.getSeat(seatId);
        if (seat == null || userId == null) {
            return false;
        }

        boolean confirmed = false;
        SeatStatus statusSnapshot = null;
        String message = null;

        ReentrantReadWriteLock.WriteLock writeLock = seat.getRwLock().writeLock();
        writeLock.lock();
        try {
            if (seat.getStatusUnsafe() == SeatStatus.ON_HOLD && userId.equals(seat.getHolderUserIdUnsafe())) {
                seat.setStatusUnsafe(SeatStatus.RESERVED, userId);
                String ticketNo = issueNextTicket();
                statusSnapshot = SeatStatus.RESERVED;
                message = String.format("[CONFIRMED] %s finalized %s (%s)", userId, seatId, ticketNo);
                confirmed = true;
            }
        } finally {
            writeLock.unlock();
        }

        if (confirmed) {
            notifyListeners(seat, statusSnapshot, message);
        }
        return confirmed;
    }

    public void releaseSeat(String userId, String seatId, String reason) {
        Seat seat = venue.getSeat(seatId);
        if (seat == null || userId == null) {
            return;
        }

        boolean released = false;
        SeatStatus statusSnapshot = null;
        String message = null;

        ReentrantReadWriteLock.WriteLock writeLock = seat.getRwLock().writeLock();
        writeLock.lock();
        try {
            if (seat.getStatusUnsafe() == SeatStatus.ON_HOLD && userId.equals(seat.getHolderUserIdUnsafe())) {
                seat.setStatusUnsafe(SeatStatus.AVAILABLE, null);
                recordReleasedHold();
                statusSnapshot = SeatStatus.AVAILABLE;
                message = String.format("[RELEASED] %s released %s (%s)", userId, seatId, reason);
                released = true;
            }
        } finally {
            writeLock.unlock();
        }

        if (released) {
            notifyListeners(seat, statusSnapshot, message);
        }
    }

    // 1. Global Lock Ordering (deduplicated ascending seatId) eliminates circular wait (deadlock).
    // 2. tryLock(timeout) prevents indefinite blocking by aborting cleanly when contention exceeds 300ms.
    // Note: Bundle reservations commit AVAILABLE -> RESERVED atomically under all locks to minimize hold duration.
    public boolean bookAdjacentSeatsSafe(String userId, List<String> requestedSeatIds) {
        if (userId == null || requestedSeatIds == null || requestedSeatIds.isEmpty()) {
            return false;
        }

        Set<String> sortedUniqueIds = new TreeSet<>(SEAT_ID_COMPARATOR);
        for (String id : requestedSeatIds) {
            if (id != null && !id.trim().isEmpty()) {
                sortedUniqueIds.add(id.trim());
            }
        }
        if (sortedUniqueIds.isEmpty()) {
            return false;
        }

        // Validate all requested seat IDs before acquiring any locks
        List<Seat> targetSeats = new ArrayList<>(sortedUniqueIds.size());
        for (String id : sortedUniqueIds) {
            Seat seat = venue.getSeat(id);
            if (seat == null) {
                recordRejectedRequest();
                Seat fallbackSeat = targetSeats.isEmpty() ? null : targetSeats.get(0);
                if (fallbackSeat != null) {
                    notifyListeners(fallbackSeat, fallbackSeat.getStatus(),
                            String.format("[INVALID SEAT] %s requested non-existent seat %s; bundle aborted", userId, id));
                }
                return false;
            }
            targetSeats.add(seat);
        }

        List<Seat> acquiredSeats = new ArrayList<>(targetSeats.size());
        List<PendingNotification> notifications = new ArrayList<>();
        boolean success = false;

        try {
            for (Seat seat : targetSeats) {
                if (seat.getRwLock().writeLock().tryLock(300, TimeUnit.MILLISECONDS)) {
                    acquiredSeats.add(seat);
                } else {
                    recordRejectedRequest();
                    notifications.add(new PendingNotification(seat, seat.getStatus(),
                            String.format("[TIMEOUT/ROLLBACK] %s timed out waiting for %s", userId, seat.getSeatId())));
                    return false;
                }
            }

            // Ensure every seat in the bundle is currently AVAILABLE
            for (Seat seat : acquiredSeats) {
                SeatStatus currentStatus = seat.getStatusUnsafe();
                if (currentStatus != SeatStatus.AVAILABLE) {
                    recordRejectedRequest();
                    notifications.add(new PendingNotification(seat, currentStatus,
                            String.format("[ADJACENT FAILED] %s cannot book bundle; %s is %s",
                                    userId, seat.getSeatId(), currentStatus)));
                    return false;
                }
            }

            // Commit the entire bundle atomically while holding all write locks
            for (Seat seat : acquiredSeats) {
                seat.setStatusUnsafe(SeatStatus.RESERVED, userId);
                String ticketNo = issueNextTicket();
                notifications.add(new PendingNotification(seat, SeatStatus.RESERVED,
                        String.format("[ADJACENT SUCCESS] %s booked bundle seat %s (%s)",
                                userId, seat.getSeatId(), ticketNo)));
            }
            success = true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            recordRejectedRequest();
            return false;
        } finally {
            // Release all acquired locks in reverse order before firing notifications
            for (int i = acquiredSeats.size() - 1; i >= 0; i--) {
                acquiredSeats.get(i).getRwLock().writeLock().unlock();
            }
            for (PendingNotification n : notifications) {
                notifyListeners(n.seat, n.statusSnapshot, n.message);
            }
        }
        return success;
    }

    // Demonstrates circular-wait deadlock with bounded tryLock recovery so the UI never hangs permanently
    public void simulateDeadlockUnsafe(String userId, String firstSeatId, String secondSeatId) {
        Seat first = venue.getSeat(firstSeatId);
        Seat second = venue.getSeat(secondSeatId);
        if (first == null || second == null || userId == null) {
            return;
        }

        boolean acquiredFirst = false;
        boolean acquiredSecond = false;
        String finalMessage = null;
        Seat finalSeat = first;
        SeatStatus finalStatus = null;

        try {
            first.getRwLock().writeLock().lock();
            acquiredFirst = true;
            notifyListeners(first, first.getStatusUnsafe(),
                    String.format("[DEADLOCK-TEST] %s holds %s, waiting for %s...", userId, firstSeatId, secondSeatId));

            Thread.sleep(150);

            if (second.getRwLock().writeLock().tryLock(2000, TimeUnit.MILLISECONDS)) {
                acquiredSecond = true;
                finalSeat = second;
                finalStatus = second.getStatusUnsafe();
                finalMessage = String.format("[DEADLOCK-TEST] %s acquired both %s and %s!", userId, firstSeatId, secondSeatId);
            } else {
                ThreadMXBean mxBean = ManagementFactory.getThreadMXBean();
                long[] deadlocked = mxBean.findDeadlockedThreads();
                int cycleCount = deadlocked == null ? 0 : deadlocked.length;
                finalStatus = first.getStatusUnsafe();
                finalMessage = String.format(
                        "[DEADLOCK DETECTED] %s timed out waiting for %s (>2s, JVM cycle threads: %d) - releasing %s via finally to recover.",
                        userId, secondSeatId, cycleCount, firstSeatId);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            if (acquiredSecond) {
                second.getRwLock().writeLock().unlock();
            }
            if (acquiredFirst) {
                first.getRwLock().writeLock().unlock();
            }
        }

        if (finalMessage != null) {
            notifyListeners(finalSeat, finalStatus, finalMessage);
        }
    }

    // Demonstrates livelock (two threads repeatedly yielding locks to each other) and resolution via lock ordering + backoff
    public boolean simulateLivelockDemo(String userId, String firstSeatId, String secondSeatId) {
        Seat first = venue.getSeat(firstSeatId);
        Seat second = venue.getSeat(secondSeatId);
        if (first == null || second == null || userId == null) {
            return false;
        }

        int maxRetries = 4;
        for (int attempt = 1; attempt <= maxRetries; attempt++) {
            boolean gotFirst = false;
            boolean gotSecond = false;
            String msg = null;
            SeatStatus firstStatus = null;

            try {
                gotFirst = first.getRwLock().writeLock().tryLock(100, TimeUnit.MILLISECONDS);
                if (gotFirst) {
                    firstStatus = first.getStatusUnsafe();
                    Thread.sleep(60); // Give peer thread time to grab the opposite lock
                    gotSecond = second.getRwLock().writeLock().tryLock(80, TimeUnit.MILLISECONDS);
                    if (gotSecond) {
                        msg = String.format("[LIVELOCK RESOLVED] %s acquired %s & %s on attempt %d",
                                userId, firstSeatId, secondSeatId, attempt);
                        return true;
                    } else {
                        msg = String.format("[LIVELOCK RETRY %d/%d] %s yielded %s after %s was busy",
                                attempt, maxRetries, userId, firstSeatId, secondSeatId);
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            } finally {
                if (gotSecond) {
                    second.getRwLock().writeLock().unlock();
                }
                if (gotFirst) {
                    first.getRwLock().writeLock().unlock();
                }
                if (msg != null) {
                    notifyListeners(first, firstStatus != null ? firstStatus : first.getStatus(), msg);
                }
            }

            // Randomized backoff breaks symmetry
            try {
                Thread.sleep(30 + random.nextInt(120));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }

        // Deterministic fallback: acquire locks in global ascending order to guarantee progress
        List<Seat> ordered = new ArrayList<>();
        if (SEAT_ID_COMPARATOR.compare(firstSeatId, secondSeatId) <= 0) {
            ordered.add(first);
            ordered.add(second);
        } else {
            ordered.add(second);
            ordered.add(first);
        }

        List<Seat> acquired = new ArrayList<>(2);
        boolean resolved = false;
        try {
            for (Seat s : ordered) {
                if (s.getRwLock().writeLock().tryLock(500, TimeUnit.MILLISECONDS)) {
                    acquired.add(s);
                } else {
                    return false;
                }
            }
            resolved = true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } finally {
            for (int i = acquired.size() - 1; i >= 0; i--) {
                acquired.get(i).getRwLock().writeLock().unlock();
            }
            if (resolved) {
                notifyListeners(first, first.getStatus(),
                        String.format("[LIVELOCK RESOLVED] %s broke livelock using ordered locking (%s, %s)",
                                userId, ordered.get(0).getSeatId(), ordered.get(1).getSeatId()));
            }
        }
        return resolved;
    }

    private static String extractRowPrefix(String seatId) {
        int i = 0;
        while (i < seatId.length() && Character.isLetter(seatId.charAt(i))) {
            i++;
        }
        return seatId.substring(0, i);
    }

    private static int extractSeatNumber(String seatId) {
        int i = 0;
        while (i < seatId.length() && Character.isLetter(seatId.charAt(i))) {
            i++;
        }
        if (i >= seatId.length()) {
            return 0;
        }
        try {
            return Integer.parseInt(seatId.substring(i));
        } catch (NumberFormatException e) {
            return 0;
        }
    }
}
