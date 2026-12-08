import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

public class AuctionUpdate implements Serializable {

    private static final long serialVersionUID = 1L;

    public String message;
    public double highestBid;
    public String highestBidder;
    public boolean auctionActive;

    // Server's Lamport logical timestamp
    public long timestamp;

    // Server's vector clock
    public Map<String, Integer> vectorClock;

    public AuctionUpdate(
            String message,
            double highestBid,
            String highestBidder,
            boolean auctionActive,
            long timestamp,
            Map<String, Integer> vectorClock) {

        this.message = message;
        this.highestBid = highestBid;
        this.highestBidder = highestBidder;
        this.auctionActive = auctionActive;
        this.timestamp = timestamp;

        this.vectorClock = new HashMap<String, Integer>(
                vectorClock
        );
    }
}