import javax.swing.SwingUtilities;

public class Main {
    public static void main(String[] args) {
        // Create a 4 rows x 5 columns = 20 visual monitoring seats across VIP, CAT1, and CAT2 tiers
        ConcertVenue venue = new ConcertVenue("Coldplay: Music of the Spheres World Tour", 4, 5);
        SeatAllocationService allocationService = new SeatAllocationService(venue);

        SwingUtilities.invokeLater(() -> {
            ReservationDashBoard dashboard = new ReservationDashBoard(venue, allocationService);
            dashboard.setVisible(true);
        });
    }
}
