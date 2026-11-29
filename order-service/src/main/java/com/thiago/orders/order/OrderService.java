package com.thiago.orders.order;

import java.util.Optional;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class OrderService {

    private final OrderRepository orders;
    private final Outbox outbox;

    OrderService(OrderRepository orders, Outbox outbox) {
        this.orders = orders;
        this.outbox = outbox;
    }

    @Transactional
    public Order place(CreateOrderRequest request) {
        var items = request.items().stream()
                .map(item -> new OrderItem(item.product(), item.quantity(), item.unitPrice().setScale(2)))
                .toList();
        Order order = orders.save(Order.place(request.customerEmail(), items));
        // The order id is the key: all events of one order go to the same partition and keep their order.
        outbox.add(OrderTopics.ORDERS_PLACED, order.getId().toString(), OrderPlaced.of(order));
        return order;
    }

    @Transactional(readOnly = true)
    public Optional<Order> find(UUID id) {
        return orders.findById(id);
    }
}
