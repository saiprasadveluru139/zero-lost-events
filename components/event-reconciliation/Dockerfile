# Multi-stage build for the kafka-event-reconciliation component.
# Stage 1 clones the component repository and builds it with Maven;
# stage 2 runs the resulting jar on a Java 21 runtime. The component is
# configured entirely through environment variables (see
# docker-compose.yml and .env.example in the umbrella repository).
FROM maven:3.9.9-eclipse-temurin-21 AS build
ARG COMPONENT_REPOSITORY_URL=https://github.com/saiprasadveluru139/kafka-event-reconciliation.git
ARG COMPONENT_REPOSITORY_REFERENCE=main
WORKDIR /build
RUN git clone --depth 1 --branch $COMPONENT_REPOSITORY_REFERENCE $COMPONENT_REPOSITORY_URL component
WORKDIR /build/component
RUN mvn -q -DskipTests package

FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /build/component/target/*.jar /app/
COPY components/event-reconciliation/entrypoint.sh /app/entrypoint.sh
RUN chmod +x /app/entrypoint.sh
ENTRYPOINT ["/app/entrypoint.sh"]
