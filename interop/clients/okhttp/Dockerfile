# OkHttp driver image: the JVM/Android HTTP stack.

FROM eclipse-temurin:25-jdk AS build
RUN apt-get update && apt-get install -y curl && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . ./
RUN curl -fsSL -o okhttp.jar https://repo1.maven.org/maven2/com/squareup/okhttp3/okhttp/4.12.0/okhttp-4.12.0.jar \
 && curl -fsSL -o okio.jar https://repo1.maven.org/maven2/com/squareup/okio/okio-jvm/3.6.0/okio-jvm-3.6.0.jar \
 && curl -fsSL -o kotlin-stdlib.jar https://repo1.maven.org/maven2/org/jetbrains/kotlin/kotlin-stdlib/1.9.22/kotlin-stdlib-1.9.22.jar \
 && curl -fsSL -o annotations.jar https://repo1.maven.org/maven2/org/jetbrains/annotations/13.0/annotations-13.0.jar \
 && javac -cp "okhttp.jar:okio.jar:kotlin-stdlib.jar:annotations.jar" \
        -d /out OkHttpDriver.java \
 && cp okhttp.jar okio.jar kotlin-stdlib.jar annotations.jar /out/

FROM eclipse-temurin:25-jre AS driver
COPY --from=build /out /app
ENTRYPOINT ["java", "-cp", "/app:/app/okhttp.jar:/app/okio.jar:/app/kotlin-stdlib.jar:/app/annotations.jar", "OkHttpDriver"]
