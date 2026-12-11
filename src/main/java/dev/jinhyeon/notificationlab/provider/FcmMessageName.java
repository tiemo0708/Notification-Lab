package dev.jinhyeon.notificationlab.provider;

import java.util.regex.Pattern;

public final class FcmMessageName {
    private static final int MAX_LENGTH = 255;
    private static final Pattern FORMAT = Pattern.compile(
            "projects/([a-z][a-z0-9-]{4,28}[a-z0-9]|[0-9]{1,20})/messages/[A-Za-z0-9:%._~-]+");

    private FcmMessageName() { }

    /** Returns the project ID or number from a valid FCM message name. */
    public static String projectOf(String name) {
        if (name == null || name.length() > MAX_LENGTH) return null;
        var parts = FORMAT.matcher(name);
        return parts.matches() ? parts.group(1) : null;
    }

    public static boolean matchesProject(String name, String projectId) {
        String project = projectOf(name);
        return project != null && (project.equals(projectId) || Character.isDigit(project.charAt(0)));
    }
}
