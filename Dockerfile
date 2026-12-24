# Dekopon container image: both daemons and the console, copied from a published release's archives.
# It builds only from the context `ci/stage-image-context.sh` stages, not from the repository root:
#
#   work=$(mktemp -d)
#   ci/stage-image-context.sh v0.3.0 "$work"
#   docker buildx build --platform linux/arm64 --load -t dekopon:local "$work/context"
#
# The base's glibc must be at least as new as any symbol version the release's binaries name, weak
# references included: the dynamic linker refuses a version node it lacks. The staging script checks it.
FROM gcr.io/distroless/cc-debian13:nonroot@sha256:147226966a55b5d45e282d5c504872f2b0abcc2ef2a3a7eba44f8e175f872bdd

ARG TARGETARCH

COPY --chmod=0755 \
     dist/${TARGETARCH}/dekopon-brokerd \
     dist/${TARGETARCH}/dekopon-gatewayd \
     dist/${TARGETARCH}/dekopon-console \
     /usr/local/bin/

# `dekopon-brokerd` refuses a provider that its own euid does not own or that is group- or
# world-writable, and applies the same rule to the directory, hence `--chown`. No `--chmod`: BuildKit
# would also apply it to the directory it creates, and a 0644 directory cannot be traversed.
COPY --chown=65532:65532 \
     providers/cli-probe-provider.wasm \
     providers/http-probe-provider.wasm \
     /opt/dekopon/providers/

COPY LICENSE-APACHE LICENSE-MIT /usr/share/doc/dekopon/

# Numeric, not `nonroot`: Kubernetes `runAsNonRoot` compares a UID and cannot resolve a name.
USER 65532:65532
WORKDIR /home/nonroot

# No ENTRYPOINT on purpose. The command selects the binary, so `docker run <image> dekopon-gatewayd
# --config ...` and a Kubernetes `command: ["dekopon-brokerd"]` both work without `--entrypoint`.
CMD ["dekopon-gatewayd", "--help"]

LABEL org.opencontainers.image.title="dekopon" \
      org.opencontainers.image.description="Dekopon capability broker and chat gateway with isolated model auth" \
      org.opencontainers.image.licenses="MIT OR Apache-2.0" \
      org.opencontainers.image.source="https://github.com/dekopon-agents/dekopon" \
      org.opencontainers.image.url="https://github.com/dekopon-agents/dekopon" \
      org.opencontainers.image.documentation="https://github.com/dekopon-agents/dekopon/blob/main/docs/deploy.md"
