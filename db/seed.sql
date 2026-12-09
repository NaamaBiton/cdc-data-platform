USE app_db;
INSERT INTO users (username, email, password_hash)
VALUES ('admin', 'admin@example.com', SHA2('admin123', 256));

INSERT INTO todos (user_id, title) VALUES (1, 'Clean the house');

-- MySQL account for Debezium: it reads the binlog like a replica, so it needs replication privileges
CREATE USER IF NOT EXISTS 'debezium'@'%' IDENTIFIED BY 'dbz';
GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT
  ON *.* TO 'debezium'@'%';
FLUSH PRIVILEGES;
