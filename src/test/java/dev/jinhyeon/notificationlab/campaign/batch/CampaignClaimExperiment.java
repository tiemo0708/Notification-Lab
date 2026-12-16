package dev.jinhyeon.notificationlab.campaign.batch;

import dev.jinhyeon.notificationlab.NotificationLabApplication;
import dev.jinhyeon.notificationlab.worker.WorkerStore;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.aopalliance.intercept.MethodInterceptor;
import org.springframework.aop.framework.Advised;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.TestConfiguration;

/** Holds the real worker after its claim transaction returns and before the first HTTP call. */
@TestConfiguration(proxyBeanMethods = false)
public class CampaignClaimExperiment {
    CampaignClaimExperiment(WorkerStore store, @Value("${experiment.hold-after-claim-commit}") String marker) {
        ((Advised) store).addAdvice(0, (MethodInterceptor) invocation -> {
            Object result = invocation.proceed();
            if (invocation.getMethod().getName().equals("claimCampaignBatch")) {
                Files.writeString(Path.of(marker), Integer.toString(((List<?>) result).size()), StandardOpenOption.CREATE_NEW);
                new CountDownLatch(1).await(45, TimeUnit.SECONDS);
                throw new IllegalStateException("Worker was not killed at the claimed boundary");
            }
            return result;
        });
    }

    public static void main(String[] args) {
        new SpringApplicationBuilder(NotificationLabApplication.class, CampaignClaimExperiment.class)
                .web(WebApplicationType.NONE).run(args);
    }
}
