package dev.jinhyeon.notificationlab.api;

import dev.jinhyeon.notificationlab.campaign.prepared.PreparedFcmQuarantineService;
import dev.jinhyeon.notificationlab.campaign.prepared.PreparedFcmQuarantineService.Quarantine;
import dev.jinhyeon.notificationlab.campaign.prepared.PreparedFcmQuarantineService.Redrive;
import dev.jinhyeon.notificationlab.deadletter.RedriveRequest;
import jakarta.validation.Valid;
import java.net.URI;
import java.util.List;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@ConditionalOnProperty(name = "app.provider.mode", havingValue = "FCM")
@ConditionalOnProperty(name = "app.provider.fcm.mock-port")
@RequestMapping("/campaigns/prepared/fcm/quarantines")
public class PreparedFcmQuarantineController {
    private final PreparedFcmQuarantineService service;

    public PreparedFcmQuarantineController(PreparedFcmQuarantineService service) { this.service = service; }

    @GetMapping
    public List<Quarantine> list(@RequestParam(required = false) UUID after) {
        return service.list(after);
    }

    @GetMapping("/{campaignId}")
    public ResponseEntity<Quarantine> find(@PathVariable UUID campaignId) {
        return ResponseEntity.of(service.find(campaignId));
    }

    @PostMapping("/{campaignId}/redrive")
    public ResponseEntity<Redrive> redrive(@PathVariable UUID campaignId, @Valid @RequestBody RedriveRequest request) {
        var result = service.redrive(campaignId, request);
        return ResponseEntity.status(result.replayed() ? 200 : 202)
                .location(URI.create("/campaigns/" + result.redrive().targetCampaignId()))
                .body(result.redrive());
    }
}
