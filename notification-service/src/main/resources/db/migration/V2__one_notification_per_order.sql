-- Rows repeated before this rule existed are removed, keeping one per order.
delete from notifications a using notifications b
where a.order_id = b.order_id and a.id > b.id;

drop index notifications_order_id;

alter table notifications add constraint notifications_one_per_order unique (order_id);
