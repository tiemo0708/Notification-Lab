package dev.jinhyeon.notificationlab.campaign.batch;

import java.sql.DriverManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;

class CampaignClaimCommitHistoryTest {
    @ParameterizedTest
    @CsvSource({
            "0,statement/sql/commit,12,100,true,NO_STATEMENT",
            "2,statement/sql/insert,12,100,true,LATEST_NOT_COMMIT",
            "2,statement/sql/commit,,100,true,INVALID_COMMIT_RANGE",
            "2,statement/sql/commit,9,100,true,INVALID_COMMIT_RANGE",
            "2,statement/sql/commit,12,,true,MISSING_TIMER",
            "1,statement/sql/commit,12,100,true,NO_PREDECESSOR",
            "2,statement/sql/commit,12,100,false,PREDECESSOR_NOT_ATTEMPT_INSERT"
    })
    void classifiesOnlyTheObservedMismatch(int count, String latest, Long end, Long timer, boolean insert,
                                           CampaignClaimCommitHistory.Miss expected) throws Exception {
        assertThat(read(count, latest, end, timer, insert)).isEqualTo(expected);
    }

    @Test
    void matchesCompletedCommitFollowingAttemptInsert() throws Exception {
        assertThat(read(2, "statement/sql/commit", 12L, 100L, true))
                .isEqualTo(new CampaignClaimCommitHistory.Commit(1, 10, 12, 100));
    }

    private CampaignClaimCommitHistory.Observation read(int count, String latest, Long end, Long timer, boolean insert)
            throws Exception {
        try (var db = DriverManager.getConnection("jdbc:h2:mem:");
             var query = db.prepareStatement("""
                     SELECT 1, 10, CAST(? AS BIGINT), CAST(? AS VARCHAR), CAST(? AS BIGINT), CAST(? AS BOOLEAN)
                     FROM SYSTEM_RANGE(1, 2) WHERE X <= ? ORDER BY X
                     """)) {
            query.setObject(1, end);
            query.setString(2, latest);
            query.setObject(3, timer);
            query.setBoolean(4, insert);
            query.setInt(5, count);
            try (var rows = query.executeQuery()) { return CampaignClaimCommitHistory.readCommit(rows); }
        }
    }
}
