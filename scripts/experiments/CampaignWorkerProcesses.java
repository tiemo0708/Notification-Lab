package dev.jinhyeon.notificationlab.campaign.batch;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.jinhyeon.notificationlab.config.TrafficRouting;
import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.ConsumerGroupState;
import org.apache.kafka.common.TopicPartition;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Two worker-only JVMs on the same cpuset, with one private control socket per process. */
public final class CampaignWorkerProcesses implements AutoCloseable {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final List<String> NAMES = List.of("campaign-a", "campaign-b");
    private final Map<String, Process> processes = new LinkedHashMap<>();
    private final Map<String, Channel> channels = new TreeMap<>();

    private CampaignWorkerProcesses() { }

    static CampaignWorkerProcesses start(Path reportDir, String mockUrl, String quotaKey, int perProcess) throws Exception {
        var workers = new CampaignWorkerProcesses();
        try (var listener = new ServerSocket(0, 2, InetAddress.getLoopbackAddress())) {
            listener.setSoTimeout(1000);
            for (String name : NAMES) {
                var command = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-Xms96m", "-Xmx320m", "-XX:ActiveProcessorCount=4"));
                // Forward only the experiment and worker flags used to construct the measured application.
                System.getProperties().stringPropertyNames().stream().sorted()
                        .filter(key -> key.startsWith("campaign.delivery.") || key.startsWith("app.worker."))
                        .forEach(key -> command.add("-D" + key + "=" + System.getProperty(key)));
                command.addAll(List.of("-cp", System.getProperty("java.class.path"), CampaignWorkerProcesses.class.getName(),
                        name, Integer.toString(listener.getLocalPort()), Integer.toString(perProcess)));
                var builder = new ProcessBuilder(command).redirectErrorStream(true)
                        .redirectOutput(reportDir.resolve(name + ".log").toFile());
                builder.environment().put("LAB_WORKER_MOCK", mockUrl);
                builder.environment().put("LAB_WORKER_QUOTA_KEY", quotaKey);
                workers.processes.put(name, builder.start());
            }
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(55);
            while (workers.channels.size() < NAMES.size()) {
                for (var entry : workers.processes.entrySet()) {
                    if (!entry.getValue().isAlive()) throw new IOException(entry.getKey() + " exited before ready");
                }
                if (System.nanoTime() >= deadline) throw new IOException("Worker startup exceeded 55 seconds");
                Socket socket;
                try { socket = listener.accept(); }
                catch (java.net.SocketTimeoutException retry) { continue; }
                try {
                    var channel = new Channel(socket);
                    var hello = channel.read();
                    String name = hello.required("name").asText();
                    assertThat(workers.processes).containsKey(name);
                    assertThat(workers.channels).doesNotContainKey(name);
                    assertThat(hello.required("pid").asLong()).isEqualTo(workers.processes.get(name).pid());
                    workers.channels.put(name, channel);
                } catch (Exception | Error e) {
                    socket.close();
                    throw e;
                }
            }
            return workers;
        } catch (Exception | Error failure) {
            try { workers.close(); } catch (Exception cleanup) { failure.addSuppressed(cleanup); }
            throw failure;
        }
    }

    long completed() throws IOException {
        long total = 0;
        for (var peer : channels.values()) total += peer.request("count").longValue();
        return total;
    }

    Map<String, JsonNode> snapshot() throws IOException {
        var result = new TreeMap<String, JsonNode>();
        for (var entry : channels.entrySet()) result.put(entry.getKey(), entry.getValue().request("snapshot"));
        return result;
    }

    record Ownership(Map<String, List<Integer>> requests, Map<String, List<Integer>> retries) { }

    static Ownership ownership(Admin admin, TrafficRouting routing, int perProcess) throws Exception {
        return ownership(admin, routing, perProcess, 6);
    }

    static Ownership ownership(Admin admin, TrafficRouting routing, int perProcess, int requestPartitions) throws Exception {
        var group = admin.describeConsumerGroups(List.of(routing.group())).all().get(5, TimeUnit.SECONDS).get(routing.group());
        assertThat(group.state()).isEqualTo(ConsumerGroupState.STABLE);
        assertThat(group.members()).hasSize(2 * perProcess);
        var requests = new TreeMap<String, List<Integer>>();
        var retries = new TreeMap<String, List<Integer>>();
        for (var member : group.members()) {
            var partitions = member.assignment().topicPartitions();
            var id = member.clientId();
            assertThat(requests).doesNotContainKey(id);
            assertThat(partitions).allMatch(p -> p.topic().equals(routing.topic()) || p.topic().equals(routing.retryTopic()));
            var requestIds = partitions.stream().filter(p -> p.topic().equals(routing.topic()))
                    .map(TopicPartition::partition).sorted().toList();
            assertThat(requestIds).isNotEmpty().hasSizeLessThanOrEqualTo(Math.ceilDiv(requestPartitions, 2 * perProcess));
            requests.put(id, requestIds);
            retries.put(id, partitions.stream().filter(p -> p.topic().equals(routing.retryTopic()))
                    .map(TopicPartition::partition).sorted().toList());
        }
        for (String name : NAMES) assertThat(requests.keySet().stream().filter(id -> id.startsWith(name + "-")).count())
                .as("members of " + name).isEqualTo(perProcess);
        assertThat(requests.values().stream().flatMap(List::stream).sorted().toList())
                .isEqualTo(java.util.stream.IntStream.range(0, requestPartitions).boxed().toList());
        assertThat(retries.values().stream().flatMap(List::stream).sorted().toList()).containsExactly(0, 1, 2);
        return new Ownership(requests, retries);
    }

    static Ownership awaitOwnership(Admin admin, TrafficRouting routing, int perProcess) throws Exception {
        return awaitOwnership(admin, routing, perProcess, 6);
    }

    static Ownership awaitOwnership(Admin admin, TrafficRouting routing, int perProcess, int requestPartitions) throws Exception {
        await().pollInterval(Duration.ofMillis(250)).atMost(Duration.ofSeconds(35))
                .untilAsserted(() -> ownership(admin, routing, perProcess, requestPartitions));
        return ownership(admin, routing, perProcess, requestPartitions);
    }

    static void serve(String name, int port, Supplier<Long> count, Supplier<Map<String, Object>> snapshot) throws IOException {
        try (var socket = new Socket(InetAddress.getLoopbackAddress(), port)) {
            var channel = new Channel(socket);
            socket.setSoTimeout(0); // The parent's close or process exit releases this private socket.
            channel.reply(Map.of("name", name, "pid", ProcessHandle.current().pid()));
            for (String command; (command = channel.reader.readLine()) != null;) {
                switch (command) {
                    case "count" -> channel.reply(count.get());
                    case "snapshot" -> channel.reply(snapshot.get());
                    default -> throw new IOException("Unknown worker control request");
                }
            }
        }
    }

    private static final class Channel {
        final Socket socket;
        final BufferedReader reader;
        final BufferedWriter writer;
        Channel(Socket socket) throws IOException {
            this.socket = socket;
            socket.setTcpNoDelay(true);
            socket.setSoTimeout(8000);
            reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
            writer = new BufferedWriter(new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8));
        }
        JsonNode read() throws IOException {
            String line = reader.readLine();
            if (line == null) throw new IOException("Worker control socket closed");
            return JSON.readTree(line);
        }
        JsonNode request(String command) throws IOException { write(command); return read(); }
        void reply(Object value) throws IOException { write(JSON.writeValueAsString(value)); }
        void write(String value) throws IOException { writer.write(value); writer.newLine(); writer.flush(); }
    }

    @Override public void close() throws Exception {
        IOException failure = null;
        for (var peer : channels.values()) {
            try { peer.socket.close(); } catch (IOException e) { failure = e; }
        }
        for (var entry : processes.entrySet()) {
            var process = entry.getValue();
            if (!channels.containsKey(entry.getKey()) && process.isAlive()) process.destroy();
            if (!process.waitFor(15, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                process.waitFor(5, TimeUnit.SECONDS);
                failure = new IOException(entry.getKey() + " did not shut down in time");
            } else if (process.exitValue() != 0) {
                failure = new IOException(entry.getKey() + " exited with " + process.exitValue());
            }
        }
        if (failure != null) throw failure;
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 3 || !NAMES.contains(args[0])) throw new IllegalArgumentException("Expected worker slot, port and concurrency");
        new CampaignDeliveryPilotTest().runWorkerProcess(args[0], Integer.parseInt(args[1]), Integer.parseInt(args[2]));
    }
}
