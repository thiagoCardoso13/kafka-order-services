package com.thiago.orders.notification;

import java.util.List;
import java.util.UUID;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** Lets you see what would have been sent. A real system would not expose this without authentication. */
@RestController
class NotificationController {

    private final NotificationRepository notifications;

    NotificationController(NotificationRepository notifications) {
        this.notifications = notifications;
    }

    @GetMapping("/notifications")
    List<Notification> byOrder(@RequestParam UUID orderId) {
        return notifications.findByOrderIdOrderByCreatedAt(orderId);
    }
}
