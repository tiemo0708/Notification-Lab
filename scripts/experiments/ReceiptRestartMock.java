import dev.jinhyeon.notificationmock.MockPushEndpoint;
import dev.jinhyeon.notificationmock.MockServerApplication;
import java.util.Map;
import java.util.stream.Collectors;
import org.springframework.boot.SpringApplication;
import org.springframework.core.MethodParameter;
import org.springframework.http.MediaType;
import org.springframework.http.converter.HttpMessageConverter;
import org.springframework.http.server.ServerHttpRequest;
import org.springframework.http.server.ServerHttpResponse;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.servlet.mvc.method.annotation.ResponseBodyAdvice;

/** Standalone probe. Attach completed group counts to the existing response before the client can kill the JVM. */
@RestControllerAdvice(assignableTypes = MockPushEndpoint.class)
public class ReceiptRestartMock implements ResponseBodyAdvice<Object> {
    private final MockPushEndpoint endpoint;

    public ReceiptRestartMock(MockPushEndpoint endpoint) { this.endpoint = endpoint; }

    public static void main(String[] args) {
        var spring = new SpringApplication(MockServerApplication.class, ReceiptRestartMock.class);
        spring.setDefaultProperties(Map.of("spring.config.name", "mock-server"));
        spring.run(args);
    }

    @Override
    public boolean supports(MethodParameter method, Class<? extends HttpMessageConverter<?>> converter) {
        return method.getMethod() != null && method.getMethod().getName().equals("push");
    }

    @Override
    public Object beforeBodyWrite(Object body, MethodParameter method, MediaType type,
                                  Class<? extends HttpMessageConverter<?>> converter,
                                  ServerHttpRequest request, ServerHttpResponse response) {
        var counts = endpoint.receiptSyncs().entrySet().stream()
                .map(entry -> entry.getKey() + "=" + entry.getValue()).collect(Collectors.joining(","));
        response.getHeaders().set("X-Lab-Receipt-Groups", counts);
        return body;
    }
}
