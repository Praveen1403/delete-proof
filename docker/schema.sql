CREATE TABLE customers (
  id        text PRIMARY KEY,
  full_name text NOT NULL,
  email     text NOT NULL,
  phone     text NOT NULL
);
CREATE TABLE tickets (
  id          bigint PRIMARY KEY,
  customer_id text NOT NULL REFERENCES customers(id),
  subject     text NOT NULL,
  body        text NOT NULL
);
