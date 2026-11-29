create table orders (
    id             uuid primary key,
    customer_email varchar(254)  not null,
    status         varchar(20)   not null check (status in ('PENDING', 'CONFIRMED', 'CANCELLED')),
    total_amount   numeric(12, 2) not null,
    created_at     timestamptz   not null
);

create table order_items (
    order_id    uuid          not null references orders (id),
    line_number int           not null,
    product     varchar(100)  not null,
    quantity    int           not null check (quantity > 0),
    unit_price  numeric(8, 2) not null check (unit_price > 0),
    primary key (order_id, line_number)
);
