import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicBoolean;

public class UserBookingTask implements Runnable {
    private final String userId;
    private final SeatAllocationService service;
    private final List<String> targetSeatIds;
    private final boolean vipPriority;
    private final Random random = new Random();

    public UserBookingTask(String userId, SeatAllocationService service, List<String> targetSeatIds) {
        this(userId, service, targetSeatIds, false);
    }

    public UserBookingTask(String userId, SeatAllocationService service, List<String> targetSeatIds, boolean vipPriority) {
        this.userId = userId;
        this.service = service;
        this.targetSeatIds = targetSeatIds;
        this.vipPriority = vipPriority;
    }

    @Override
    public void run() {
        if (targetSeatIds == null || targetSeatIds.isEmpty()) {
            return;
        }

        // Thread influencing: adjust the executing thread's priority directly (and restore in finally)
        Thread currentThread = Thread.currentThread();
        int originalPriority = currentThread.getPriority();
        if (vipPriority) {
            currentThread.setPriority(Thread.MAX_PRIORITY);
        }

        try {
            if (targetSeatIds.size() > 1) {
                service.bookAdjacentSeatsSafe(userId, targetSeatIds);
                return;
            }

            // Two-stage process for a single seat:
            // 1. Lock seat (ON_HOLD)
            // 2. Run payment authorization (ReentrantLock) and notification prep in parallel (Thread.join)
            // 3. Only if payment succeeds: generate QR ticket & email dispatch (join), then confirm (RESERVED)
            String seatId = targetSeatIds.get(0);
            if (!service.holdSingleSeat(userId, seatId)) {
                return;
            }

            if (vipPriority) {
                service.logActivity(seatId, String.format("[VIP PRIORITY] %s running at thread priority %d on %s",
                        userId, currentThread.getPriority(), seatId));
            }

            try {
                boolean willSucceed = random.nextInt(100) < 80;
                AtomicBoolean paymentApproved = new AtomicBoolean(false);
                AtomicBoolean paymentInterrupted = new AtomicBoolean(false);

                Thread paymentThread = new Thread(() -> {
                    try {
                        boolean approved = service.authorizePayment(userId, seatId, willSucceed);
                        paymentApproved.set(approved);
                    } catch (InterruptedException e) {
                        paymentInterrupted.set(true);
                        Thread.currentThread().interrupt();
                    }
                }, userId + "-PaymentThread");

                Thread emailPrepThread = new Thread(() -> {
                    try {
                        Thread.sleep(100 + random.nextInt(120));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }, userId + "-EmailPrepThread");

                paymentThread.start();
                emailPrepThread.start();

                // Coordinate worker threads via Thread.join()
                paymentThread.join();
                emailPrepThread.join();

                if (paymentInterrupted.get()) {
                    service.releaseSeat(userId, seatId, "Payment Interrupted");
                    return;
                }

                if (paymentApproved.get()) {
                    Thread ticketGenThread = new Thread(() -> {
                        try {
                            Thread.sleep(80 + random.nextInt(120));
                            service.logActivity(seatId, String.format("[E-TICKET] QR code & email dispatched to %s for %s", userId, seatId));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }, userId + "-TicketGenThread");

                    ticketGenThread.start();
                    ticketGenThread.join();

                    service.confirmReservation(userId, seatId);
                } else {
                    service.releaseSeat(userId, seatId, "Payment Failed/Timeout");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                service.releaseSeat(userId, seatId, "Interrupted");
            }
        } finally {
            currentThread.setPriority(originalPriority);
        }
    }
}
