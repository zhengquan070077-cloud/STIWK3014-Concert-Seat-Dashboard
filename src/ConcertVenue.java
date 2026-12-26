import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class ConcertVenue {
    private final String concertName;
    private final int rows;
    private final int cols;
    private final Map<String, Seat> seatMap = new ConcurrentHashMap<>();
    private final List<Seat> orderedSeatList = new ArrayList<>();

    public ConcertVenue(String concertName, int rows, int cols) {
        if (rows <= 0 || cols <= 0) {
            throw new IllegalArgumentException("Rows and columns must be positive.");
        }
        this.concertName = concertName;
        this.rows = rows;
        this.cols = cols;
        initVisualSeats(rows, cols);
    }

    // Initialize the seating matrix across all three tiers (VIP, CAT1, CAT2)
    private void initVisualSeats(int rows, int cols) {
        int vipEndRow = Math.max(1, rows / 4);
        int cat1EndRow = Math.max(vipEndRow + 1, rows / 2);

        for (int r = 0; r < rows; r++) {
            char rowLabel = (char) ('A' + r);
            String category;
            double price;
            if (r < vipEndRow) {
                category = "VIP";
                price = 888.0;
            } else if (r < cat1EndRow) {
                category = "CAT1";
                price = 588.0;
            } else {
                category = "CAT2";
                price = 288.0;
            }

            for (int c = 1; c <= cols; c++) {
                String seatId = String.format("%c%02d", rowLabel, c);
                Seat seat = new Seat(seatId, category, price);
                seatMap.put(seatId, seat);
                orderedSeatList.add(seat);
            }
        }
    }

    public Seat getSeat(String seatId) {
        return seatId == null ? null : seatMap.get(seatId);
    }

    public List<Seat> getAllSeats() {
        return Collections.unmodifiableList(orderedSeatList);
    }

    public String getConcertName() {
        return concertName;
    }

    public int getRows() {
        return rows;
    }

    public int getCols() {
        return cols;
    }
}
