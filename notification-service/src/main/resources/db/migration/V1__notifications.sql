create table notifications (
    id         uuid primary key,
    order_id   uuid         not null,
    recipient  varchar(254) not null,
    subject    varchar(200) not null,
    body       varchar(500) not null,
    created_at timestamptz  not null
);

create index notifications_order_id on notifications (order_id);
