import java.rmi.Naming;
import java.rmi.RemoteException;
import java.rmi.registry.LocateRegistry;
import java.rmi.server.UnicastRemoteObject;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Scanner;

public class AuctionServer extends UnicastRemoteObject
        implements AuctionRemote {

    private long clock = 0;

    private double highestBid = 0.0;
    private String highestBidder = "None";

    private boolean auctionActive = true;

    private final Map<String, BidderCallback> bidders =
            new HashMap<String, BidderCallback>();

    private final Map<String, Integer> vectorClock =
            new HashMap<String, Integer>();

    private final List<String> eventLog =
            new ArrayList<String>();

    private final List<BidRecord> bidHistory =
            new ArrayList<BidRecord>();

    private static final String SERVER_ID = "SERVER";

    protected AuctionServer() throws RemoteException {
        super();

        vectorClock.put(SERVER_ID, 0);

        logEvent("Auction server initialized");
    }

    // Merge received vector clock and process a receive event.
    private void receiveEvent(
            long clientClock,
            Map<String, Integer> clientVector) {

        clock = Math.max(clock, clientClock);

        if (clientVector != null) {
            for (Map.Entry<String, Integer> entry
                    : clientVector.entrySet()) {

                String process = entry.getKey();
                int receivedValue = entry.getValue();

                int currentValue =
                        vectorClock.containsKey(process)
                        ? vectorClock.get(process) : 0;

                vectorClock.put(
                        process,
                        Math.max(currentValue, receivedValue)
                );
            }
        }

        tick();
    }

    // Increment server logical clocks for an internal event.
    private void tick() {

        clock++;

        int current =
                vectorClock.containsKey(SERVER_ID)
                ? vectorClock.get(SERVER_ID) : 0;

        vectorClock.put(SERVER_ID, current + 1);
    }

    private void logEvent(String description) {

        String entry =
                "[SERVER] " + description
                + " | Lamport Clock: " + clock
                + " | Vector Clock: " + vectorClock;

        eventLog.add(entry);

        System.out.println(entry);
    }

    private Map<String, Integer> copyVectorClock() {

        return new HashMap<String, Integer>(vectorClock);
    }

    // Compare two vector clocks.
    // Returns true if neither vector clock causally precedes the other.
    private boolean areConcurrent(
            Map<String, Integer> first,
            Map<String, Integer> second) {

        boolean firstLessOrEqual = true;
        boolean secondLessOrEqual = true;

        List<String> processes = new ArrayList<String>();

        processes.addAll(first.keySet());

        for (String process : second.keySet()) {
            if (!processes.contains(process)) {
                processes.add(process);
            }
        }

        for (String process : processes) {

            int a = first.containsKey(process)
                    ? first.get(process) : 0;

            int b = second.containsKey(process)
                    ? second.get(process) : 0;

            if (a > b) {
                firstLessOrEqual = false;
            }

            if (b > a) {
                secondLessOrEqual = false;
            }
        }

        return !firstLessOrEqual && !secondLessOrEqual;
    }

    @Override
    public synchronized void registerBidder(
            String bidderId,
            BidderCallback callback,
            long clientClock,
            Map<String, Integer> clientVector)
            throws RemoteException {

        receiveEvent(clientClock, clientVector);

        bidders.put(bidderId, callback);

        logEvent("Bidder registered: " + bidderId);

        tick();

        callback.onBidUpdate(
                new AuctionUpdate(
                        "Welcome " + bidderId,
                        highestBid,
                        highestBidder,
                        auctionActive,
                        clock,
                        copyVectorClock()
                )
        );
    }

    @Override
    public synchronized AuctionUpdate placeBid(
            String bidderId,
            double amount,
            long clientClock,
            Map<String, Integer> clientVector)
            throws RemoteException {

        receiveEvent(clientClock, clientVector);

        logEvent(
                "Bid received from " + bidderId
                + " | Amount: " + amount
        );

        // Validate auction status.
        if (!auctionActive) {

            logEvent("Bid rejected: Auction has ended");

            return createUpdate("Bid rejected: Auction has ended");
        }

        // Validate bid amount.
        if (Double.isNaN(amount)
                || Double.isInfinite(amount)
                || amount <= 0) {

            logEvent("Bid rejected: Invalid bid amount");

            return createUpdate("Bid rejected: Invalid bid amount");
        }

        // Detect concurrency with previously submitted bids.
        boolean concurrent = false;

        for (BidRecord record : bidHistory) {

            if (areConcurrent(clientVector, record.vectorClock)) {

                concurrent = true;

                logEvent(
                        "Concurrent submission detected: "
                        + bidderId + " and " + record.bidderId
                );
            }
        }

        // Save this bid submission.
        bidHistory.add(
                new BidRecord(
                        bidderId,
                        amount,
                        new HashMap<String, Integer>(clientVector)
                )
        );

        boolean accepted = false;

        if (amount > highestBid) {

            accepted = true;

        } else if (Double.compare(amount, highestBid) == 0
                && highestBidder.equals("None")) {

            accepted = true;

        } else if (Double.compare(amount, highestBid) == 0
                && bidderId.compareTo(highestBidder) < 0) {

            accepted = true;
        }

        if (accepted) {

            highestBid = amount;
            highestBidder = bidderId;

            tick();

            logEvent(
                    "Highest bid updated: "
                    + highestBid + " by " + highestBidder
            );

            broadcast("New highest bid: " + highestBid
                    + " by " + highestBidder);

            return createUpdate(
                    concurrent
                    ? "Bid accepted. Concurrent bid detected."
                    : "Bid accepted. You are the highest bidder."
            );
        }

        logEvent(
                "Bid rejected: Amount does not beat the current highest bid"
        );

        return createUpdate(
                concurrent
                ? "Bid rejected. Concurrent submission detected."
                : "Bid rejected. Current highest bid is " + highestBid
        );
    }

    @Override
    public synchronized AuctionUpdate getAuctionStatus(
            String bidderId,
            long clientClock,
            Map<String, Integer> clientVector)
            throws RemoteException {

        receiveEvent(clientClock, clientVector);

        logEvent("Auction status requested by " + bidderId);

        return createUpdate("Auction status");
    }

    private AuctionUpdate createUpdate(String message) {

        tick();

        return new AuctionUpdate(
                message,
                highestBid,
                highestBidder,
                auctionActive,
                clock,
                copyVectorClock()
        );
    }

    // Broadcast the latest auction state to all bidders.
    private void broadcast(String message) {

        List<String> disconnected = new ArrayList<String>();

        for (Map.Entry<String, BidderCallback> entry
                : bidders.entrySet()) {

            String bidderId = entry.getKey();
            BidderCallback callback = entry.getValue();

            try {

                tick();

                logEvent("Update sent to " + bidderId);

                callback.onBidUpdate(
                        new AuctionUpdate(
                                message,
                                highestBid,
                                highestBidder,
                                auctionActive,
                                clock,
                                copyVectorClock()
                        )
                );

            } catch (RemoteException e) {

                System.out.println(
                        "Could not send update to " + bidderId
                );

                disconnected.add(bidderId);
            }
        }

        for (String bidderId : disconnected) {
            bidders.remove(bidderId);
            logEvent("Disconnected bidder removed: " + bidderId);
        }
    }

    // This method is private: only the server console can end the auction.
    private synchronized void endAuction() {

        if (!auctionActive) {
            System.out.println("Auction has already ended.");
            return;
        }

        tick();

        auctionActive = false;

        logEvent("Auction ended by server");

        String result;

        if (highestBidder.equals("None")) {

            result = "Auction ended. No bids were received.";

        } else {

            result = "Auction ended. Winner: "
                    + highestBidder
                    + " | Winning bid: "
                    + highestBid;
        }

        broadcast(result);

        System.out.println("\n========== FINAL RESULT ==========");
        System.out.println(result);
        System.out.println("==================================");
    }

    // Server-side console menu.
    private void runServerConsole() {

        Scanner scanner = new Scanner(System.in);

        while (true) {

            System.out.println("\n===== AUCTION SERVER MENU =====");
            System.out.println("1. View auction status");
            System.out.println("2. End auction");
            System.out.println("3. View event log");
            System.out.println("4. Exit server");
            System.out.print("Enter choice: ");

            String choice = scanner.nextLine();

            if (choice.equals("1")) {

                synchronized (this) {

                    System.out.println("Auction active: " + auctionActive);
                    System.out.println("Highest bid: " + highestBid);
                    System.out.println("Highest bidder: " + highestBidder);
                    System.out.println("Registered bidders: "
                            + bidders.keySet());
                }

            } else if (choice.equals("2")) {

                endAuction();

            } else if (choice.equals("3")) {

                synchronized (this) {

                    System.out.println("\n===== EVENT LOG =====");

                    for (String event : eventLog) {
                        System.out.println(event);
                    }
                }

            } else if (choice.equals("4")) {

                endAuction();

                System.out.println("Shutting down auction server.");

                scanner.close();

                System.exit(0);

            } else {

                System.out.println("Invalid choice.");
            }
        }
    }

    public static void main(String[] args) {

        if (args.length != 1) {

            System.out.println(
                    "Usage: java AuctionServer <server-IP>"
            );

            return;
        }

        String serverIP = args[0];

        try {

            LocateRegistry.createRegistry(1099);

            AuctionServer server = new AuctionServer();

            Naming.rebind(
                    "rmi://" + serverIP + ":1099/AuctionService",
                    server
            );

            System.out.println(
                    "Auction server is running at " + serverIP
            );

            server.runServerConsole();

        } catch (Exception e) {

            System.out.println("Server error: " + e.getMessage());

            e.printStackTrace();
        }
    }

    // Stores each bidder's submitted bid and vector clock.
    private static class BidRecord {

        String bidderId;
        double amount;
        Map<String, Integer> vectorClock;

        BidRecord(
                String bidderId,
                double amount,
                Map<String, Integer> vectorClock) {

            this.bidderId = bidderId;
            this.amount = amount;
            this.vectorClock = vectorClock;
        }
    }
}