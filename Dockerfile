FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /build
COPY pom.xml .
COPY src src
RUN mvn -B -DskipTests package
FROM eclipse-temurin:21-jre
COPY --from=build /build/target/experiment-hub-1.0.jar /app.jar
ENTRYPOINT ["java","-jar","/app.jar"]
