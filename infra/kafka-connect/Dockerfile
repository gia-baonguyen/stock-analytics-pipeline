FROM confluentinc/cp-kafka-connect:7.5.0

# 1. Cài đặt Delta Lake Connector (Để ghi xuống MinIO)
RUN confluent-hub install --no-prompt confluentinc/kafka-connect-s3:10.5.0
# Lưu ý: Nếu muốn dùng Delta Native thì cài: io.delta/kafka-connect-delta:latest
# Ở đây mình dùng S3 Sink phổ biến trước cho dễ, sau này đổi sang Delta sau.

# 2. Cài đặt JDBC Connector (Để ghi xuống TimescaleDB)
RUN confluent-hub install --no-prompt confluentinc/kafka-connect-jdbc:10.7.0

# 3. Cài đặt PostgreSQL Driver (Bắt buộc)
USER root
RUN cd /usr/share/confluent-hub-components/confluentinc-kafka-connect-jdbc/lib && \
    curl -O https://jdbc.postgresql.org/download/postgresql-42.6.0.jar
USER appuser