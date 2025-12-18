FROM sbtscala/scala-sbt:eclipse-temurin-jammy-11.0.17_8_1.8.2_2.13.10

WORKDIR /app

# Install basic tools
RUN apt-get update && apt-get install -y netcat

# Pre-cache sbt
COPY build.sbt /app/
COPY project /app/project/
RUN sbt update
