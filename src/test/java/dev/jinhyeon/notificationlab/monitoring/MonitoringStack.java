package dev.jinhyeon.notificationlab.monitoring;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Map;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.MountableFile;
import org.yaml.snakeyaml.Yaml;

import static org.assertj.core.api.Assertions.assertThat;

/** Exercise the provisioned dashboard and rules against only the apps owned by the current test. */
public final class MonitoringStack implements AutoCloseable {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final Network network = Network.newNetwork();
    private final GenericContainer<?> prometheus;
    private final GenericContainer<?> grafana;

    public MonitoringStack() throws IOException {
        JsonNode compose = JSON.valueToTree(new Yaml().load(Files.readString(Path.of("compose.monitoring.yml"))));
        var settings = compose.at("/services/prometheus");
        var commands = new ArrayList<String>();
        settings.path("command").forEach(command -> commands.add(command.asText()));
        prometheus = service(settings, 9090).withNetworkAliases("prometheus")
                .withWorkingDirectory("/etc/prometheus")
                .withCopyFileToContainer(MountableFile.forHostPath("monitoring/prometheus/rules.yml"), "/etc/prometheus/rules.yml")
                .withCopyFileToContainer(MountableFile.forHostPath("monitoring/prometheus/rules-test.yml"), "/etc/prometheus/rules-test.yml")
                .withCommand(commands.toArray(String[]::new))
                .waitingFor(Wait.forHttp("/-/ready").forPort(9090));
        grafana = service(compose.at("/services/grafana"), 3000)
                .withCopyFileToContainer(MountableFile.forHostPath("monitoring/grafana/provisioning"), "/etc/grafana/provisioning")
                .withCopyFileToContainer(MountableFile.forHostPath("monitoring/grafana/dashboards"), "/var/lib/grafana/dashboards")
                .waitingFor(Wait.forHttp("/api/health").forPort(3000));
    }

    public void start(Path output, Map<String, Integer> ports) throws IOException {
        org.testcontainers.Testcontainers.exposeHostPorts(ports.values().stream().mapToInt(Integer::intValue).toArray());
        JsonNode config = JSON.valueToTree(new Yaml().load(Files.readString(Path.of("monitoring/prometheus/prometheus.yml"))));
        var targets = (ArrayNode) config.at("/scrape_configs/0/static_configs");
        for (int i = targets.size() - 1; i >= 0; i--) {
            var target = targets.get(i);
            var port = ports.get(target.at("/labels/lane").asText());
            if (port == null) targets.remove(i);
            else ((ArrayNode) target.path("targets")).removeAll().add("host.testcontainers.internal:" + port);
        }
        assertThat(targets.size()).isEqualTo(ports.size());
        var file = output.resolve("prometheus.yml");
        JSON.writeValue(file.toFile(), config);
        prometheus.withCopyFileToContainer(MountableFile.forHostPath(file), "/etc/prometheus/prometheus.yml").start();
        grafana.start();
    }

    int checkRules() throws Exception {
        var check = prometheus.execInContainer("/bin/promtool", "check", "config", "/etc/prometheus/prometheus.yml");
        assertThat(check.getExitCode()).as(check.getStdout() + check.getStderr()).isZero();
        var rules = prometheus.execInContainer("/bin/promtool", "test", "rules", "/etc/prometheus/rules-test.yml");
        assertThat(rules.getExitCode()).as(rules.getStdout() + rules.getStderr()).isZero();
        return JSON.readTree(Path.of("monitoring/prometheus/rules-test.yml").toFile()).required("tests").size();
    }

    private GenericContainer<?> service(JsonNode settings, int port) {
        String limit = settings.path("mem_limit").asText();
        assertThat(limit).matches("[0-9]+m");
        int memoryMiB = Integer.parseInt(limit.substring(0, limit.length() - 1));
        assertThat(memoryMiB).isBetween(128, 512);
        var container = localContainer(settings.path("image").asText(), port, memoryMiB).withNetwork(network);
        settings.path("environment").properties().forEach(entry -> container.withEnv(entry.getKey(), entry.getValue().asText()));
        return container;
    }

    static GenericContainer<?> localContainer(String image, int port, int memoryMiB) {
        return new GenericContainer<>(image).withExposedPorts(port)
                .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withMemory(memoryMiB * 1024L * 1024)
                        .withPortBindings(new PortBinding(Ports.Binding.bindIpAndPort("127.0.0.1", 0), new ExposedPort(port))));
    }

    public String prometheusUrl() { return "http://" + prometheus.getHost() + ":" + prometheus.getMappedPort(9090); }
    public String grafanaUrl() { return "http://" + grafana.getHost() + ":" + grafana.getMappedPort(3000); }

    public static JsonNode get(HttpClient http, String url) throws Exception {
        var response = http.send(HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(5)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as("GET %s", URI.create(url).getPath()).isEqualTo(200);
        return JSON.readTree(response.body());
    }

    @Override
    public void close() {
        try (network; prometheus; grafana) {
            // Close in reverse order, including when only one service started.
        }
    }
}
