import java.rmi.Remote;
import java.rmi.RemoteException;
import java.util.Map;

public interface AuctionRemote extends Remote {

    void registerBidder(
        String bidderId,
        BidderCallback callback,
        long clientClock,
        Map<String, Integer> vectorClock
    ) throws RemoteException;

    AuctionUpdate placeBid(
        String bidderId,
        double amount,
        long clientClock,
        Map<String, Integer> vectorClock
    ) throws RemoteException;

    AuctionUpdate getAuctionStatus(
        String bidderId,
        long clientClock,
        Map<String, Integer> vectorClock
    ) throws RemoteException;
}