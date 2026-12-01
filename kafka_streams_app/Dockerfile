FROM eclipse-temurin:21-jre-jammy

WORKDIR /app

COPY target/kafka-streams-app-1.0.0.jar app.jar

ENV KAFKA_BOOTSTRAP_SERVERS=kafka:9092
ENV APPLICATION_ID=iot-cloud-streams-app
ENV NUM_STREAM_THREADS=1

CMD ["java", "-jar", "app.jar"]
