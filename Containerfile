# snout-pheme's image, with its one program. In a Cloud pod it runs as two containers, the core and the connectors
# (PHEME_PROCESS=connect); beside a private MySQL as one, with a settings file.
#
#   docker buildx build -f pheme/Containerfile --platform linux/arm64 -t snout-pheme .
#
# The context is the stack workspace root, for its lockfile (in the SnoutData monorepo, `packages/stack`;
# in snoutdata/snout-pheme, the repository root, with `-f Containerfile`).
FROM docker.io/library/rust:1.98.1-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo build --locked --release -p snout-pheme \
	&& cp target/release/snout-pheme / \
	&& mkdir -p /empty /libs \
	&& for lib in $(ldd /snout-pheme | awk '/=> \// {print $3}' | sort -u); do \
		case "$(basename "$lib")" in libc.so*|libm.so*|libgcc_s.so*|ld-linux*) ;; *) cp --parents -L "$lib" /libs ;; esac; \
	done

FROM gcr.io/distroless/cc-debian12:nonroot
# What the program links beyond the base's libc, libm and libgcc (libz, for the connectors' compression).
COPY --from=build /libs/ /
COPY --from=build /snout-pheme /snout-pheme
# The local log's volume is mounted here; an image directory owned by the user makes a new volume its own.
COPY --from=build --chown=1000:1000 /empty /var/lib/pheme
# Freed memory goes back to the system: glibc otherwise keeps it, in an arena for every thread, and the core holds several
# times what it uses. The connectors pass these on to their processes.
ENV MALLOC_ARENA_MAX=2 MALLOC_MMAP_THRESHOLD_=1048576 MALLOC_TRIM_THRESHOLD_=1048576 MYSQL_ASYNC_BUFFER_SIZE_CAP=65536
# 1000, as the other servers run: a Cloud pod's user namespace maps container uids 0-1023 only.
USER 1000:1000
WORKDIR /
LABEL com.snoutdata.stack="1" com.snoutdata.component="pheme" \
	org.opencontainers.image.title="snout-pheme" \
	org.opencontainers.image.description="Carries every row change of a database to the places that need it" \
	org.opencontainers.image.licenses="Apache-2.0"
# The core; the connectors with PHEME_PROCESS=connect; what a settings file names when it is the argument. No CMD: a pod
# gives no argument.
ENTRYPOINT ["/snout-pheme"]
