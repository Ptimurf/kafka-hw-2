FROM bellsoft/liberica-runtime-container:jdk-21-musl AS builder
COPY pom.xml /opt
COPY src /opt/src
RUN apk update
RUN apk add maven
RUN apk add libstdc++
RUN ls /opt
RUN mvn -f /opt/pom.xml clean package

FROM alpine/java:21-jre
RUN apk add libstdc++
WORKDIR /opt
COPY --from=builder /opt/target/*.jar ./hw-2.jar
ENTRYPOINT ["java", "-jar", "hw-2.jar"]