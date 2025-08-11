-- Таблица "orders" для основных данных заказа
CREATE TABLE orders (
    order_uid VARCHAR(255) PRIMARY KEY,
    track_number VARCHAR(255) NOT NULL,
    entry VARCHAR(255),
    locale VARCHAR(255),
    internal_signature TEXT,
    customer_id VARCHAR(255),
    delivery_service VARCHAR(255),
    shardkey VARCHAR(255),
    sm_id INTEGER,
    date_created TIMESTAMPTZ,
    oof_shard VARCHAR(255)
);

-- Таблица "deliveries" для информации о доставке
CREATE TABLE deliveries (
    order_uid VARCHAR(255) PRIMARY KEY,
    name VARCHAR(255),
    phone VARCHAR(255),
    zip VARCHAR(255),
    city VARCHAR(255),
    address TEXT,
    region VARCHAR(255),
    email VARCHAR(255),
    FOREIGN KEY (order_uid) REFERENCES orders (order_uid) ON DELETE CASCADE
);

-- Таблица "payments" для информации об оплате
CREATE TABLE payments (
    order_uid VARCHAR(255) PRIMARY KEY,
    transaction VARCHAR(255) NOT NULL,
    request_id VARCHAR(255),
    currency VARCHAR(255),
    provider VARCHAR(255),
    amount INTEGER,
    payment_dt BIGINT,
    bank VARCHAR(255),
    delivery_cost INTEGER,
    goods_total INTEGER,
    custom_fee INTEGER,
    FOREIGN KEY (order_uid) REFERENCES orders (order_uid) ON DELETE CASCADE
);

-- Таблица "items" для информации о товарах в заказе
CREATE TABLE items (
    item_id SERIAL PRIMARY KEY,
    order_uid VARCHAR(255),
    chrt_id INTEGER,
    track_number VARCHAR(255),
    price INTEGER,
    rid VARCHAR(255),
    name VARCHAR(255),
    sale INTEGER,
    size VARCHAR(255),
    total_price INTEGER,
    nm_id INTEGER,
    brand VARCHAR(255),
    status INTEGER,
    FOREIGN KEY (order_uid) REFERENCES orders (order_uid) ON DELETE CASCADE
);