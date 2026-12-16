package dev.jinhyeon.notificationlab.provider;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;

class StandbyAssignmentsTest {
    private static final String OWNER = "lab: partitions assigned: [topic-0]\n";
    private static final String IDLE = "lab: partitions assigned: []\n";

    @Test
    void previousSoloCallbackDoesNotCompleteTheTwoMemberGeneration() {
        String first = sync(1, "a") + OWNER;
        String second = sync(2, "b") + IDLE;
        assertThat(pair(first, second).ready()).isFalse();
        assertThat(pair(first + sync(2, "a"), second).ready()).isFalse();
        var settled = pair(first + sync(2, "a") + OWNER, second);
        assertThat(settled.ready()).isTrue();
        assertThat(settled.a().callbacks()).isEqualTo(2);
        assertThat(settled.b().callbacks()).isEqualTo(1);
    }

    @Test
    void sameMembersAndOwnershipDoNotHideARealRebalance() {
        String a = sync(2, "a") + IDLE;
        String b = sync(2, "b") + OWNER;
        var initial = pair(a, b);
        var rejoined = pair(a + sync(3, "a") + IDLE, b + sync(3, "b") + OWNER);
        assertThat(initial.ready()).isTrue();
        assertThat(rejoined.ready()).isTrue();
        assertThat(rejoined).isNotEqualTo(initial);
    }

    @Test
    void requiresBothAdminMembersAndCompletedCallbacksOfTheTargetGroup() {
        String a = sync(2, "a") + OWNER;
        String b = sync(2, "b") + IDLE;
        assertThat(pair(a, a).ready()).isFalse();
        assertThat(pair(a, sync(2, "stale") + IDLE).ready()).isFalse();
        assertThat(pair(a, b.replace("groupId=lab", "groupId=other")).ready()).isFalse();
        assertThat(pair(a, b.replace("lab:", "other:")).ready()).isFalse();
        assertThat(pair(a, b.replace("[]", "[")).ready()).isFalse();
    }

    private static StandbyAssignments pair(String a, String b) {
        return StandbyAssignments.read("lab", List.of("a", "b"), a, b);
    }

    private static String sync(int generation, String member) {
        return "[Consumer clientId=synthetic, groupId=lab] Successfully synced group in generation "
                + "Generation{generationId=" + generation + ", memberId='" + member + "', protocol='range'}\n";
    }
}
