package dev.jinhyeon.notificationlab.campaign.prepared;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.jinhyeon.notificationlab.campaign.prepared.PreparedCampaignBatches.FcmReceipt;
import dev.jinhyeon.notificationlab.campaign.prepared.PreparedCampaignBatches.Reconciliation;
import dev.jinhyeon.notificationlab.provider.FcmMessageName;
import dev.jinhyeon.notificationprotocol.PreparedPushBatch;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/** Records a confirmed receipt supplied by the operator. The command only connects to MySQL. */
public final class FcmAcceptanceReconcileCommand {
    private FcmAcceptanceReconcileCommand() { }

    public static void main(String[] args) {
        try {
            var result = reconcile(args);
            System.out.println("PREPARED_FCM_RECONCILIATION " + result);
            if (result == Reconciliation.RECORDED || result == Reconciliation.ALREADY_RECORDED) return;
        } catch (IllegalArgumentException invalid) {
            System.err.println("PREPARED_FCM_RECONCILIATION INVALID_INPUT. Supply a receipt project, campaign UUID, "
                    + "notification UUID and matching FCM message name, with DB_URL, MYSQL_USER and MYSQL_PASSWORD set.");
        } catch (JsonProcessingException | RuntimeException failure) {
            System.err.println("PREPARED_FCM_RECONCILIATION FAILED " + failure.getClass().getSimpleName());
        }
        System.exit(1);
    }

    private static Reconciliation reconcile(String[] args) throws JsonProcessingException {
        if (args.length != 4) throw new IllegalArgumentException();
        UUID campaignId = UUID.fromString(args[1]);
        UUID notificationId = UUID.fromString(args[2]);
        var plan = new PreparedPushBatch.Plan(campaignId, 1, PreparedPushBatch.PAGE_SIZE);
        if (!plan.notificationId(0).equals(notificationId) || !args[0].equals(FcmMessageName.projectOf(args[3]))) {
            throw new IllegalArgumentException();
        }

        var dataSource = new DriverManagerDataSource(requiredEnv("DB_URL"), requiredEnv("MYSQL_USER"), requiredEnv("MYSQL_PASSWORD"));
        var mapper = new ObjectMapper();
        var batches = new PreparedCampaignBatches(new JdbcTemplate(dataSource), mapper);
        byte[] receipt = mapper.writeValueAsBytes(new FcmReceipt(notificationId, args[3]));
        var transaction = new TransactionTemplate(new JdbcTransactionManager(dataSource));
        return transaction.execute(status -> batches.reconcileFcmAcceptance(campaignId, receipt));
    }

    private static String requiredEnv(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) throw new IllegalArgumentException();
        return value;
    }
}
