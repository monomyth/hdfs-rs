import java.io.RandomAccessFile;
import java.nio.channels.OverlappingFileLockException;

/** Holds or probes the same whole-file record lock Java's Storage.tryLock uses. */
public final class TryLock {
    public static void main(String[] args) throws Exception {
        try (RandomAccessFile file = new RandomAccessFile(args[0], "rw")) {
            var lock = file.getChannel().tryLock();
            if (lock == null) {
                System.exit(2);
            }
            System.out.println("locked");
            System.out.flush();
            if (args.length > 1 && "hold".equals(args[1])) {
                Thread.sleep(30_000);
            }
        } catch (OverlappingFileLockException ex) {
            System.exit(2);
        }
    }
}
