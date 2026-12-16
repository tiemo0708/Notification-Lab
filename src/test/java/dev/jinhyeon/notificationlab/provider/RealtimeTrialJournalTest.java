package dev.jinhyeon.notificationlab.provider;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RealtimeTrialJournalTest {
    @Test
    void aFreshTrialNeverOverwritesTheLastCompleteCheckpoint(@TempDir Path storage) throws Exception {
        var journal = new RealtimeTrialJournal(storage, "run-");
        var times = new ArrayList<>(List.of(700L));
        var entry = new RealtimeTrialJournal.Entry("baseline", "POST_TIMEOUT", 32, 8, 9, 10,
                30, 9, 9, 0, times, Map.of());
        times.add(800L);
        journal.write(entry);
        var next = new RealtimeTrialJournal(storage, "run-");
        assertThat(next.file()).isNotEqualTo(journal.file());
        assertThat(Files.size(next.file())).isZero();
        var json = new ObjectMapper().readTree(journal.file().toFile());
        assertThat(json.get("apiUs").size()).isOne();
        assertThat(json.get("unconfirmedPost").asInt()).isEqualTo(10);
        assertThat(json.get("evidence").has("published")).isFalse();
    }

    @Test
    void rejectsAnUnknownRequestCountedAsConfirmedOrNotSent() {
        assertThatThrownBy(() -> new RealtimeTrialJournal.Entry("baseline", "POST_TIMEOUT", 32,
                8, 9, 9, 30, 9, 9, 0, List.of(700L), Map.of())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RealtimeTrialJournal.Entry("baseline", "POST_TIMEOUT", 32,
                8, 9, 10, 31, 9, 9, 0, List.of(700L), Map.of())).isInstanceOf(IllegalArgumentException.class);
    }
}
