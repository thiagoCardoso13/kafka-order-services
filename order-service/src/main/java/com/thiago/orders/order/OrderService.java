package com.thiago.orders.order;

import java.util.Optional;
import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class OrderService {

    private final OrderRepository orders;
    private final ApplicationEventPublisher events;

    OrderService(OrderRepository orders, ApplicationEventPublisher events) {
        this.orders = orders;
        this.events = events;
    }

    @Transactional
    public Order place(CreateOrderRequest request) {
        var items = request.items().stream()
                .map(item -> new OrderItem(item.product(), item.quantity(), item.unitPrice().setScale(2)))
                .toList();
        Order order = orders.save(Order.place(request.customerEmail(), items));
        events.publishEvent(OrderPlaced.of(order));
        return order;
    }

    @Transactional(readOnly = true)
    public Optional<Order> find(UUID id) {
        return orders.findById(id);
    }
}
