import java.util.concurrent.locks.ReentrantReadWriteLock;

public class Seat {
    private final String seatId;
    private final String category;
    private final double price;
    private SeatStatus status;
    private String holderUserId;
    // Fair ReadWriteLock reduces starvation under heavy concurrent seat queries/updates
    private final ReentrantReadWriteLock rwLock = new ReentrantReadWriteLock(true);

    public Seat(String seatId, String category, double price) {
        this.seatId = seatId;
        this.category = category;
        this.price = price;
        this.status = SeatStatus.AVAILABLE;
        this.holderUserId = null;
    }

    public String getSeatId() {
        return seatId;
    }

    public String getCategory() {
        return category;
    }

    public double getPrice() {
        return price;
    }

    public ReentrantReadWriteLock getRwLock() {
        return rwLock;
    }

    public SeatStatus getStatus() {
        rwLock.readLock().lock();
        try {
            return status;
        } finally {
            rwLock.readLock().unlock();
        }
    }

    public String getHolderUserId() {
        rwLock.readLock().lock();
        try {
            return holderUserId;
        } finally {
            rwLock.readLock().unlock();
        }
    }

    // Package-private: only callers in the same package holding the write lock
    // (or working on unshared objects during initialization/benchmarking) may use these.
    SeatStatus getStatusUnsafe() {
        return status;
    }

    String getHolderUserIdUnsafe() {
        return holderUserId;
    }

    void setStatusUnsafe(SeatStatus status, String holderUserId) {
        this.status = status;
        this.holderUserId = holderUserId;
    }
}
