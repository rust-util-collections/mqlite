CREATE TABLE account (
    tenant INTEGER,
    id BIGINT,
    title TEXT NOT NULL,
    balance INTEGER NOT NULL CHECK (balance >= 0),
    active BOOLEAN,
    payload BYTEA,
    alias TEXT UNIQUE,
    PRIMARY KEY (tenant, id)
);
CREATE INDEX account_balance ON account (tenant, balance);
CREATE TABLE event (
    id BIGINT PRIMARY KEY,
    tenant INTEGER,
    account_id BIGINT,
    delta INTEGER NOT NULL CHECK (delta <> 0),
    FOREIGN KEY (tenant, account_id) REFERENCES account (tenant, id) ON DELETE RESTRICT
);
INSERT INTO account VALUES
    (1, 4294967297, 'alpha', 100, TRUE, '\x00ff'::BYTEA, 'a'),
    (1, -7, 'beta', 200, FALSE, '\x0102'::BYTEA, NULL),
    (2, 9, 'gamma', 50, NULL, NULL, NULL);
BEGIN;
SAVEPOINT before_transfer;
UPDATE account SET balance = 900 WHERE tenant = 1 AND id = 4294967297;
ROLLBACK TO before_transfer;
UPDATE account SET balance = balance + 5 WHERE tenant = 1 AND id = 4294967297;
INSERT INTO event VALUES (10, 1, 4294967297, 5);
RELEASE before_transfer;
COMMIT;
BEGIN;
CREATE TABLE discarded (id INTEGER PRIMARY KEY);
ROLLBACK;
