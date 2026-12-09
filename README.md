# CDC Data Platform

A small pipeline that tracks every change in a MySQL database.

Debezium reads the MySQL binlog and sends each insert, update and delete to Kafka. A Node.js consumer reads those events. It logs each one as JSON and counts it in Prometheus. Fluent Bit ships the logs to Elasticsearch, and Grafana shows both.
## Architecture 

![alt text](image-1.png)

## How to run

```bash
docker-compose up
```

The first start takes a few minutes. Docker needs about 3 GB of RAM.

To stop, run `docker-compose down`. Add `-v` to delete the data as well.

## Links

- Grafana dashboard: http://localhost:3000
- Consumer metrics: http://localhost:65530/metrics
- Prometheus: http://localhost:9090
- Elasticsearch: http://localhost:9200/cdc-events/_search
- Connector status: http://localhost:8083/connectors/mysql-cdc/status

## Try it

Open MySQL:

```bash
docker-compose exec mysql mysql -uroot -prootpass app_db
```

Make some changes:

```sql
INSERT INTO todos (user_id, title) VALUES (1, 'Buy milk');
UPDATE todos SET done = TRUE WHERE id = 1;
DELETE FROM todos WHERE title = 'Buy milk';
```

Watch the events with `docker-compose logs -f consumer`, or open the dashboard in Grafana.

## Architecture

```
MySQL -> Debezium (Kafka Connect) -> Kafka -> Node.js consumer
                                                  |-> logs    -> Fluent Bit -> Elasticsearch -> Grafana
                                                  |-> metrics -> Prometheus               -> Grafana
```

- **mysql**: the database. On first start it runs `db/schema.sql` and `db/seed.sql`. These create the tables, the default user (`admin` / `admin123`) and a `debezium` user with replication permissions.
- **kafka**: a single broker.
- **connect**: Kafka Connect with the Debezium MySQL connector.
- **connect-init**: registers the connector on startup by sending `debezium/mysql-connector.json` to Kafka Connect.
- **consumer**: reads the topic `cdc.events`, logs each event and updates the `cdc_events_total{table, operation}` counter.
- **fluent-bit**: collects the consumer's logs and sends them to Elasticsearch.
- **elasticsearch**: stores the logs.
- **prometheus**: scrapes the consumer's metrics every 5 seconds.
- **grafana**: data sources and dashboard are set up automatically from the `grafana/` folder.

## Notes

- All tables go to one Kafka topic, `cdc.events`. The table name comes from the event itself.
- Debezium uses short codes for operations. The consumer turns them into names: `c` = insert, `u` = update, `d` = delete, `r` = snapshot (rows that already existed when it started).
- The pie chart shows only insert, update and delete from the last hour.
- `password_hash` is hidden in the logs.
