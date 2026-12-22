FROM confluentinc/cp-kafka-connect:7.9.1

ARG MONGO_CONNECTOR_VERSION=3.1.3

USER root
RUN mkdir -p /usr/share/confluent-hub-components/mongo-kafka-connect \
  && curl -fsSL -o /usr/share/confluent-hub-components/mongo-kafka-connect/mongo-kafka-connect-${MONGO_CONNECTOR_VERSION}-all.jar \
    https://repo1.maven.org/maven2/org/mongodb/kafka/mongo-kafka-connect/${MONGO_CONNECTOR_VERSION}/mongo-kafka-connect-${MONGO_CONNECTOR_VERSION}-all.jar
USER appuser