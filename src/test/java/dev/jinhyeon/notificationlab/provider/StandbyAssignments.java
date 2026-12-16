package dev.jinhyeon.notificationlab.provider;

import java.util.List;
import java.util.regex.Pattern;

/** Test-only observations of the classic consumer's SyncGroup completion and Spring's assignment callback. */
record StandbyAssignments(Worker a, Worker b) {
    private static final Pattern GENERATION = Pattern.compile("Generation\\{generationId=(\\d+), memberId='([^']+)'");

    // Keep only the index in the ordered Admin snapshot (owner, standby), never the raw member ID.
    record Worker(int callbacks, int generation, int memberIndex) { }

    static StandbyAssignments read(String group, List<String> members, String logA, String logB) {
        return new StandbyAssignments(readWorker(group, members, logA), readWorker(group, members, logB));
    }

    private static Worker readWorker(String group, List<String> members, String log) {
        String sync = "groupId=" + group + "] Successfully synced group in generation ";
        String assignment = group + ": partitions assigned: ";
        int callbacks = 0;
        int generation = -1;
        int member = -1;
        boolean pending = true;
        for (String line : log.lines().toList()) {
            if (line.contains(sync)) {
                var match = GENERATION.matcher(line);
                pending = true;
                generation = -1;
                member = -1;
                if (match.find()) {
                    generation = Integer.parseInt(match.group(1));
                    member = members.indexOf(match.group(2));
                }
            } else if (line.contains(assignment) && line.endsWith("]")) {
                callbacks++;
                pending = false;
            }
        }
        // A previous callback must not satisfy a newer SyncGroup, even for an empty assignment.
        return new Worker(callbacks, pending ? -1 : generation, member);
    }

    boolean ready() {
        return a.generation() >= 0 && a.generation() == b.generation()
                && a.memberIndex() >= 0 && b.memberIndex() >= 0 && a.memberIndex() != b.memberIndex();
    }
}
