package dev.jinhyeon.notificationlab.campaign.batch;

import com.zaxxer.hikari.HikariDataSource;
import dev.jinhyeon.notificationlab.NotificationLabApplication;
import dev.jinhyeon.notificationlab.campaign.batch.DeliveryTiming.Part;
import dev.jinhyeon.notificationlab.outbox.SubmissionService;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.core.Ordered;
import org.springframework.web.filter.OncePerRequestFilter;
import org.springframework.web.util.ContentCachingResponseWrapper;

/** Opt-in child JVM. Observe only synchronous submission, leaving the relay and consumer untouched. */
public final class RealtimeAdmissionProcess {
    public static final String ORDINAL = "X-Lab-Sample";
    private static final String JFR_PATH = System.getProperty("test.realtime.jfr");
    private static final int HOLD_AT = Integer.getInteger("test.realtime.holdResponseAt", -1);
    private static final ThreadLocal<Sample> CURRENT = new ThreadLocal<>();

    public static void main(String[] args) throws Exception {
        // The child dumps once at exit, outside the measured request path.
        if (JFR_PATH != null) RealtimeJvmObservation.start(Path.of(JFR_PATH));
        DeliveryTiming.ApiObserver collector = (part, nanos, failed) -> CURRENT.get().record(part, nanos, failed);
        var port = Integer.getInteger("test.realtime.mysqlPort");
        var db = port == null ? null : new RealtimeDbObservation(port, () -> CURRENT.get().ordinal, collector);
        var timing = new DeliveryTiming(db == null ? collector : db);
        new SpringApplicationBuilder(NotificationLabApplication.class, Wiring.class)
                .initializers(context -> {
                    context.getBeanFactory().registerSingleton("deliveryTiming", timing);
                    if (db != null) context.addApplicationListener(db);
                }).run(args);
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class Wiring {
        @Bean static BeanPostProcessor submissionDataSource(DeliveryTiming timing) {
            return new BeanPostProcessor() {
                @Override public Object postProcessAfterInitialization(Object bean, String name) {
                    return bean instanceof HikariDataSource pool ? timing.dataSource(pool) : bean;
                }
            };
        }

        @Bean SmartInitializingSingleton submissionTimer(DeliveryTiming timing, SubmissionService submission) {
            return () -> timing.attachSubmission(submission);
        }

        @Bean FilterRegistrationBean<OncePerRequestFilter> sampleFilter() {
            var registration = new FilterRegistrationBean<OncePerRequestFilter>(new OncePerRequestFilter() {
                @Override protected boolean shouldNotFilter(HttpServletRequest request) {
                    return !"POST".equals(request.getMethod());
                }

                @Override protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response,
                                                         FilterChain chain) throws ServletException, IOException {
                    int ordinal = request.getIntHeader(ORDINAL);
                    var sample = new Sample();
                    sample.ordinal = ordinal;
                    CURRENT.set(sample);
                    try {
                        var event = JFR_PATH == null ? null : new RealtimeJvmObservation.Admission(ordinal);
                        long start = System.nanoTime();
                        if (ordinal == HOLD_AT && ordinal > 0) {
                            // Explicit local fault trial only. The submission transaction can commit normally.
                            var held = new ContentCachingResponseWrapper(response);
                            chain.doFilter(request, held);
                            if (held.getStatus() == 202) {
                                System.out.println("FCM_HELD_202 n=" + ordinal);
                                try {
                                    Thread.sleep(6_500); // Deliberately exceed the client's five-second limit.
                                } catch (InterruptedException stopped) {
                                    Thread.currentThread().interrupt();
                                    throw new IOException(stopped);
                                }
                            }
                            held.copyBodyToResponse();
                        } else {
                            chain.doFilter(request, response);
                        }
                        long server = System.nanoTime() - start;
                        if (event != null) event.finish();
                        if (response.getStatus() == 202) System.out.println(sample.line(ordinal, server));
                    } finally {
                        CURRENT.remove();
                    }
                }
            });
            registration.addUrlPatterns("/notifications");
            registration.setOrder(Ordered.HIGHEST_PRECEDENCE + 10);
            return registration;
        }
    }

    static final class Sample {
        private final long[] nanos = new long[Part.values().length];
        private final int[] counts = new int[nanos.length];
        private final long[] executions = new long[4];
        private int ordinal;
        private boolean failed;

        void record(Part part, long elapsed, boolean error) {
            int i = part.ordinal();
            if (part == Part.EXECUTE && counts[i] < executions.length) executions[counts[i]] = elapsed;
            counts[i]++;
            nanos[i] += elapsed;
            failed |= error;
        }

        String line(int ordinal, long server) {
            long store = nanos[Part.STORE_CALL.ordinal()];
            // STORE_CALL encloses the other measurements. It must not be added to the JDBC sum.
            long jdbc = Arrays.stream(nanos).sum() - store;
            if (failed || ordinal < 1 || store > server || jdbc > store
                    || counts[Part.STORE_CALL.ordinal()] != 1 || counts[Part.ACQUIRE.ordinal()] != 1
                    || counts[Part.EXECUTE.ordinal()] != executions.length || counts[Part.COMMIT.ordinal()] != 1
                    || counts[Part.ROLLBACK.ordinal()] != 0 || counts[Part.RELEASE.ordinal()] != 1) {
                throw new IllegalStateException("Incomplete or overlapping REALTIME transaction timings");
            }
            return "FCM_JDBC n=" + ordinal + " serverNs=" + server + " storeNs=" + store + " jdbcNs=" + jdbc
                    + " acquireNs=" + nanos[Part.ACQUIRE.ordinal()] + " commitNs=" + nanos[Part.COMMIT.ordinal()]
                    + " releaseNs=" + nanos[Part.RELEASE.ordinal()] + " autoNs=" + nanos[Part.AUTOCOMMIT_STATE.ordinal()]
                    + " sqlNs=" + executions[0] + "," + executions[1] + "," + executions[2] + "," + executions[3];
        }
    }
}
