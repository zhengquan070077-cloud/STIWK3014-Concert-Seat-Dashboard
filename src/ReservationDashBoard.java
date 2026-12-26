import javax.swing.BorderFactory;
import javax.swing.JButton;
import javax.swing.JFrame;
import javax.swing.JLabel;
import javax.swing.JPanel;
import javax.swing.JScrollPane;
import javax.swing.JTextArea;
import javax.swing.SwingUtilities;
import javax.swing.border.EmptyBorder;
import java.awt.BorderLayout;
import java.awt.Color;
import java.awt.Dimension;
import java.awt.Font;
import java.awt.GridLayout;
import java.awt.Insets;
import java.awt.event.WindowAdapter;
import java.awt.event.WindowEvent;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class ReservationDashBoard extends JFrame implements SeatUpdateListener {
    private static final int RUSH_USER_COUNT = 50;
    private static final int POOL_CORE_SIZE = 10;
    private static final int POOL_MAX_SIZE = 20;
    private static final int BOUNDED_QUEUE_CAPACITY = 100;

    private final ConcertVenue venue;
    private final SeatAllocationService service;
    private final Map<String, JButton> seatButtonMap = new HashMap<>();

    // Real-time statistics labels at the top
    private final JLabel statsLabel = new JLabel("Initializing...");
    private final JLabel tierLabel = new JLabel("Tier Breakdown: Initializing...");
    private final JLabel benchmarkLabel = new JLabel("Parallel Stream Benchmark: Ready");

    // Real-time activity log area on the right
    private final JTextArea activityLogArea = new JTextArea();
    private final DateTimeFormatter timeFormatter = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");

    // Background executor keeps Parallel Stream analytics off the Swing Event Dispatch Thread (EDT)
    private final ExecutorService statsExecutor = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "Analytics-Refresh-Thread");
        t.setDaemon(true);
        return t;
    });
    private final AtomicBoolean refreshRunning = new AtomicBoolean(false);
    private final AtomicBoolean refreshDirty = new AtomicBoolean(false);

    // Status colors
    private static final Color COLOR_AVAILABLE = new Color(46, 204, 113); // Green
    private static final Color COLOR_ON_HOLD   = new Color(241, 196, 15); // Yellow
    private static final Color COLOR_RESERVED  = new Color(231, 76, 60);  // Red

    public ReservationDashBoard(ConcertVenue venue, SeatAllocationService service) {
        this.venue = venue;
        this.service = service;
        this.service.addListener(this);

        setTitle("Real-Time Concert Ticketing and Seat Reservation System - " + venue.getConcertName());
        setSize(1280, 740);
        setDefaultCloseOperation(JFrame.EXIT_ON_CLOSE);
        setLayout(new BorderLayout(10, 10));

        addWindowListener(new WindowAdapter() {
            @Override
            public void windowClosing(WindowEvent e) {
                statsExecutor.shutdownNow();
            }
        });

        initTopPanel();
        initCenterSeatGrid();
        initRightActivityMonitor();
        initBottomControlBar();

        scheduleStatsRefresh();
    }

    private void initTopPanel() {
        JPanel topPanel = new JPanel(new GridLayout(3, 1, 4, 4));
        topPanel.setBorder(new EmptyBorder(10, 15, 8, 15));
        topPanel.setBackground(new Color(33, 47, 61));

        statsLabel.setForeground(Color.WHITE);
        statsLabel.setFont(new Font("SansSerif", Font.BOLD, 15));

        tierLabel.setForeground(new Color(213, 245, 227));
        tierLabel.setFont(new Font("Monospaced", Font.PLAIN, 12));

        benchmarkLabel.setForeground(new Color(133, 193, 233));
        benchmarkLabel.setFont(new Font("Monospaced", Font.PLAIN, 12));

        topPanel.add(statsLabel);
        topPanel.add(tierLabel);
        topPanel.add(benchmarkLabel);
        add(topPanel, BorderLayout.NORTH);
    }

    private void initCenterSeatGrid() {
        JPanel gridContainer = new JPanel(new BorderLayout());
        gridContainer.setBorder(BorderFactory.createTitledBorder(
                String.format("Live Venue Seat Matrix (%dx%d = %d Seats | Green=Available, Yellow=On-Hold, Red=Reserved)",
                        venue.getRows(), venue.getCols(), venue.getAllSeats().size())
        ));

        JPanel seatGrid = new JPanel(new GridLayout(venue.getRows(), venue.getCols(), 8, 8));
        seatGrid.setBorder(new EmptyBorder(10, 10, 10, 10));

        for (Seat seat : venue.getAllSeats()) {
            JButton btn = new JButton(String.format("<html><center>%s<br><small>%s</small></center></html>",
                    seat.getSeatId(), seat.getCategory()));
            btn.setFont(new Font("SansSerif", Font.BOLD, 13));
            btn.setMargin(new Insets(0, 0, 0, 0));
            btn.setBackground(COLOR_AVAILABLE);
            btn.setOpaque(true);
            btn.setBorderPainted(false);
            btn.setFocusPainted(false);
            btn.setToolTipText(String.format("%s - %s (RM %.2f)", seat.getSeatId(), seat.getCategory(), seat.getPrice()));
            seatButtonMap.put(seat.getSeatId(), btn);
            seatGrid.add(btn);
        }

        gridContainer.add(seatGrid, BorderLayout.CENTER);
        add(gridContainer, BorderLayout.CENTER);
    }

    private void initRightActivityMonitor() {
        JPanel rightPanel = new JPanel(new BorderLayout());
        rightPanel.setPreferredSize(new Dimension(460, 0));
        rightPanel.setBorder(BorderFactory.createTitledBorder("Real-Time Reservation Activity Feed"));

        activityLogArea.setEditable(false);
        activityLogArea.setFont(new Font("Monospaced", Font.PLAIN, 11));
        JScrollPane scrollPane = new JScrollPane(activityLogArea);

        rightPanel.add(scrollPane, BorderLayout.CENTER);
        add(rightPanel, BorderLayout.EAST);
    }

    private void initBottomControlBar() {
        JPanel controlPanel = new JPanel(new GridLayout(1, 5, 8, 0));
        controlPanel.setBorder(new EmptyBorder(5, 15, 10, 15));

        JButton btnSingleRush = new JButton("1. 50 Users Rush (20 Seats)");
        JButton btnAdjacentSafe = new JButton("2. Safe Adjacent (Lock Order)");
        JButton btnDeadlockDemo = new JButton("3. Simulate Deadlock (A01/A02)");
        JButton btnLivelockDemo = new JButton("4. Simulate Livelock (B01/B02)");
        JButton btnBenchmark = new JButton("5. 100k Stream Benchmark");

        btnSingleRush.addActionListener(e -> triggerConcurrentRush());
        btnAdjacentSafe.addActionListener(e -> triggerSafeAdjacentBooking());
        btnDeadlockDemo.addActionListener(e -> triggerDeadlockSimulation());
        btnLivelockDemo.addActionListener(e -> triggerLivelockSimulation());
        btnBenchmark.addActionListener(e -> {
            btnBenchmark.setEnabled(false);
            benchmarkLabel.setText("Parallel Stream Benchmark: Running (warmup + 5 runs)...");
            new Thread(() -> {
                String res = VenueAnalyticsEngine.runPerformanceBenchmark();
                SwingUtilities.invokeLater(() -> {
                    benchmarkLabel.setText(res);
                    btnBenchmark.setEnabled(true);
                });
            }, "Benchmark-Runner-Thread").start();
        });

        controlPanel.add(btnSingleRush);
        controlPanel.add(btnAdjacentSafe);
        controlPanel.add(btnDeadlockDemo);
        controlPanel.add(btnLivelockDemo);
        controlPanel.add(btnBenchmark);
        add(controlPanel, BorderLayout.SOUTH);
    }

    // Observer callback: update UI strictly on Swing EDT using the captured statusSnapshot
    @Override
    public void onSeatUpdated(Seat seat, SeatStatus statusSnapshot, String activityMessage) {
        String timestamp = LocalTime.now().format(timeFormatter);
        String formattedLog = String.format("[%s] %s\n", timestamp, activityMessage);

        SwingUtilities.invokeLater(() -> {
            JButton btn = seatButtonMap.get(seat.getSeatId());
            if (btn != null && statusSnapshot != null) {
                switch (statusSnapshot) {
                    case AVAILABLE:
                        btn.setBackground(COLOR_AVAILABLE);
                        break;
                    case ON_HOLD:
                        btn.setBackground(COLOR_ON_HOLD);
                        break;
                    case RESERVED:
                        btn.setBackground(COLOR_RESERVED);
                        break;
                    default:
                        break;
                }
            }
            activityLogArea.append(formattedLog);
            activityLogArea.setCaretPosition(activityLogArea.getDocument().getLength());
        });

        scheduleStatsRefresh();
    }

    // Runs analytics aggregation off the EDT; coalesces bursts while guaranteeing final state is rendered
    private void scheduleStatsRefresh() {
        refreshDirty.set(true);
        if (!refreshRunning.compareAndSet(false, true)) {
            return;
        }
        statsExecutor.execute(() -> {
            try {
                while (refreshDirty.getAndSet(false)) {
                    VenueAnalyticsEngine.VenueSnapshot snapshot =
                            VenueAnalyticsEngine.computeLiveSnapshot(venue.getAllSeats());
                    SeatAllocationService.BookingMetrics metrics =
                            service.getBookingMetricsSnapshot();

                    long avail = snapshot.getStatusCounts().getOrDefault(SeatStatus.AVAILABLE, 0L);
                    long hold = snapshot.getStatusCounts().getOrDefault(SeatStatus.ON_HOLD, 0L);
                    long res = snapshot.getStatusCounts().getOrDefault(SeatStatus.RESERVED, 0L);

                    String statsText = String.format(
                            "LIVE | Avail: %d | Hold: %d | Reserved: %d | Occupancy: %.1f%% | Revenue: RM %.2f | Tickets: %d | Rejected: %d",
                            avail, hold, res, snapshot.getOccupancyRatePercent(), snapshot.getTotalRevenue(),
                            metrics.getIssuedTickets(), metrics.getRejectedRequests()
                    );

                    StringBuilder tierText = new StringBuilder("TIERS | ");
                    boolean first = true;
                    for (String tier : snapshot.getTierTotalCounts().keySet()) {
                        if (!first) {
                            tierText.append("   |   ");
                        }
                        first = false;
                        long tierRes = snapshot.getTierReservedCounts().getOrDefault(tier, 0L);
                        long tierTotal = snapshot.getTierTotalCounts().getOrDefault(tier, 0L);
                        double tierRev = snapshot.getTierRevenue().getOrDefault(tier, 0.0);
                        tierText.append(String.format("%s: %d/%d sold (RM %.2f)", tier, tierRes, tierTotal, tierRev));
                    }

                    String finalTierText = tierText.toString();
                    SwingUtilities.invokeLater(() -> {
                        statsLabel.setText(statsText);
                        tierLabel.setText(finalTierText);
                    });
                }
            } finally {
                refreshRunning.set(false);
                if (refreshDirty.get()) {
                    scheduleStatsRefresh();
                }
            }
        });
    }

    // Stress Test Button 1: 50 concurrent users competing for 20 seats via a bounded ThreadPoolExecutor
    private void triggerConcurrentRush() {
        ExecutorService executor = new ThreadPoolExecutor(
                POOL_CORE_SIZE,
                POOL_MAX_SIZE,
                30L,
                TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(BOUNDED_QUEUE_CAPACITY),
                new ThreadPoolExecutor.CallerRunsPolicy()
        );
        List<Seat> allSeats = venue.getAllSeats();
        Random rand = new Random();

        for (int i = 1; i <= RUSH_USER_COUNT; i++) {
            String userId = String.format("User-%02d", i);
            String targetId = allSeats.get(rand.nextInt(allSeats.size())).getSeatId();
            boolean isVipPriority = (i % 10 == 0);

            UserBookingTask task = new UserBookingTask(
                    userId, service, Collections.singletonList(targetId), isVipPriority
            );
            executor.execute(task);
        }
        executor.shutdown();
    }

    // Stress Test Button 2: Safe adjacent-seat bundle bookings using global lock ordering
    private void triggerSafeAdjacentBooking() {
        new Thread(new UserBookingTask("Couple-A", service, Arrays.asList("C01", "C02")), "Couple-A-Thread").start();
        new Thread(new UserBookingTask("Couple-B", service, Arrays.asList("C02", "C01")), "Couple-B-Thread").start();
        new Thread(new UserBookingTask("Family-C", service, Arrays.asList("D03", "D04", "D05")), "Family-C-Thread").start();
    }

    // Stress Test Button 3: Deadlock liveness problem (circular wait on A01/A02 with timed recovery)
    private void triggerDeadlockSimulation() {
        new Thread(() -> service.simulateDeadlockUnsafe("Deadlock-User1", "A01", "A02"), "Deadlock-Thread-1").start();
        new Thread(() -> service.simulateDeadlockUnsafe("Deadlock-User2", "A02", "A01"), "Deadlock-Thread-2").start();
    }

    // Stress Test Button 4: Livelock liveness problem (polite retry/backoff on B01/B02 with ordered fallback)
    private void triggerLivelockSimulation() {
        new Thread(() -> service.simulateLivelockDemo("Livelock-User1", "B01", "B02"), "Livelock-Thread-1").start();
        new Thread(() -> service.simulateLivelockDemo("Livelock-User2", "B02", "B01"), "Livelock-Thread-2").start();
    }
}
