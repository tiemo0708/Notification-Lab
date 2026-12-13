package dev.jinhyeon.notificationlab.config;

import java.nio.file.Path;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;

@ConfigurationProperties("app.provider.fcm")
public record FcmLabProperties(String projectId, Path deviceTokenFile, Path accessTokenFile, Path sendMarker,
                               Integer mockPort) {
    public FcmLabProperties(String projectId, Path deviceTokenFile, Path accessTokenFile, Path sendMarker) {
        this(projectId, deviceTokenFile, accessTokenFile, sendMarker, null);
    }

    @ConstructorBinding
    public FcmLabProperties {
        if (mockPort != null) {
            if (mockPort < 1 || mockPort > 65535 || !"synthetic-fcm-campaign".equals(projectId)
                    || sendMarker == null || deviceTokenFile != null || accessTokenFile != null) {
                throw new IllegalArgumentException("Local mock FCM requires a synthetic project, port and marker only");
            }
        } else if (projectId == null || !projectId.matches("[a-z][a-z0-9-]{4,28}[a-z0-9]")
                || deviceTokenFile == null || accessTokenFile == null || sendMarker == null) {
            throw new IllegalArgumentException("FCM lab requires a project, two private token files, and a send marker");
        }
    }
}
