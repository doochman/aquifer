FROM eclipse-temurin:17.0.21.1_2-jre-jammy

# Unity Catalog OSS server, assembled from its own Maven Central artefacts instead of the upstream image (which
# builds with sbt at start-up and carries a 1.4 GB build cache). jars.lock pins every jar of the server's runtime
# classpath by SHA-256; lock_jars.py (in ../databricks) rewrites it when the version is bumped.
ARG UC_VERSION=0.7.0

COPY jars.lock /tmp/jars.lock
RUN set -eu; \
    mkdir -p /opt/uc/lib; cd /opt/uc/lib; \
    while read -r sum path; do \
      curl -fsSLo "$(basename "$path")" "https://repo1.maven.org/maven2/$path"; \
      echo "$sum  $(basename "$path")" | sha256sum -c --quiet -; \
    done < /tmp/jars.lock; \
    test -f "unitycatalog-server-${UC_VERSION}.jar"; \
    rm /tmp/jars.lock

COPY conf/ /opt/uc/etc/conf/
COPY entrypoint.sh bootstrap.sh /opt/uc/
RUN useradd --system --uid 185 --gid 0 --home-dir /opt/uc uc \
    && mkdir -p /var/lib/unitycatalog/db /var/lib/unitycatalog/data \
    && chown -R uc /var/lib/unitycatalog /opt/uc/etc \
    && chmod 755 /opt/uc/entrypoint.sh /opt/uc/bootstrap.sh

# uid 185 is the Spark image's user: both write under the same table storage root, and the server writes its token
# keys into etc/conf at start-up, so the root file system is not read-only.
USER uc
WORKDIR /opt/uc
EXPOSE 8080
ENTRYPOINT ["/opt/uc/entrypoint.sh"]
