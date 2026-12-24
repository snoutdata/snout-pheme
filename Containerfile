# snout-pheme's image: the core (`snout-pheme`) and the connectors (`snout-pheme-connect`), run as
# two containers.
#
#   docker buildx build -f pheme/Containerfile --platform linux/arm64 -t snout-pheme .
#
# The context is the stack workspace root, for its lockfile (in the SnoutData monorepo, `packages/stack`;
# in snoutdata/snout-pheme, the repository root, with `-f Containerfile`).
FROM docker.io/library/rust:1.98.1-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo build --locked --release -p snout-pheme \
	&& cp target/release/snout-pheme target/release/snout-pheme-connect / \
	&& mkdir -p /empty /libs \
	&& for lib in $(ldd /snout-pheme /snout-pheme-connect | awk '/=> \// {print $3}' | sort -u); do \
		case "$(basename "$lib")" in libc.so*|libm.so*|libgcc_s.so*|ld-linux*) ;; *) cp --parents -L "$lib" /libs ;; esac; \
	done

FROM gcr.io/distroless/cc-debian12:nonroot
# What the binaries link beyond the base's libc, libm and libgcc (libz, for the connectors' compression).
COPY --from=build /libs/ /
COPY --from=build /snout-pheme /snout-pheme
COPY --from=build /snout-pheme-connect /snout-pheme-connect
# The local log's volume is mounted here; an image directory owned by the user makes a new volume its own.
COPY --from=build --chown=1000:1000 /empty /var/lib/pheme
# 1000, as the other servers run: a Cloud pod's user namespace maps container uids 0-1023 only.
USER 1000:1000
WORKDIR /
LABEL com.snoutdata.stack="1" com.snoutdata.component="pheme"
# The core, or the connectors with PHEME_PROCESS=connect.
ENTRYPOINT ["/snout-pheme"]
