-- One payment per order: the primary key is what stops an order from being charged twice.
create table payments (
    order_id       uuid           primary key,
    status         varchar(20)    not null,
    amount         numeric(12, 2) not null,
    result_message text           not null,
    created_at     timestamptz    not null default now()
);
