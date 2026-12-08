import java.rmi.Remote;
import java.rmi.RemoteException;

public interface BidderCallback extends Remote {

    void onBidUpdate(AuctionUpdate update)
            throws RemoteException;
}