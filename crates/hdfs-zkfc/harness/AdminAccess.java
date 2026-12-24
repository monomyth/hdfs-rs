import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.authorize.AccessControlList;

/**
 * Hadoop 3.5.0 DFSZKFailoverController.checkRpcAdminAccess, without the RPC
 * server. Prints allow or deny for one ACL, login user, and caller.
 */
public final class AdminAccess {
    private AdminAccess() {}

    public static void main(String[] args) {
        if (args.length != 3) {
            throw new IllegalArgumentException("acl login caller");
        }
        AccessControlList acl = new AccessControlList(args[0]);
        UserGroupInformation caller = UserGroupInformation.createRemoteUser(args[2]);
        UserGroupInformation login = UserGroupInformation.createRemoteUser(args[1]);
        boolean allowed = acl.isUserAllowed(caller)
            || caller.getShortUserName().equals(login.getShortUserName());
        System.out.println(allowed ? "allow" : "deny");
    }
}
