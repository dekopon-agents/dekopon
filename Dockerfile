# Builds only from the context ci/stage-image-context.sh stages:
#
#   work=$(mktemp -d)
#   ci/stage-image-context.sh v0.3.0 "$work"
#   docker buildx build --platform linux/arm64 --load -t dekopon:local "$work/context"
FROM gcr.io/distroless/cc-debian13:nonroot@sha256:147226966a55b5d45e282d5c504872f2b0abcc2ef2a3a7eba44f8e175f872bdd

ARG TARGETARCH

COPY --chmod=0755 \
     dist/${TARGETARCH}/dekopon-brokerd \
     dist/${TARGETARCH}/dekopon-gatewayd \
     dist/${TARGETARCH}/dekopon-console \
     /usr/local/bin/

# The broker refuses a provider it doesn't own or that others can write. No --chmod: BuildKit applies
# it to the directory it creates too, and nothing can enter a 0644 one.
COPY --chown=65532:65532 \
     providers/cli-probe-provider.wasm \
     providers/http-probe-provider.wasm \
     /opt/dekopon/providers/

COPY LICENSE-APACHE LICENSE-MIT /usr/share/doc/dekopon/

# Numeric, not `nonroot`: Kubernetes `runAsNonRoot` compares a UID and cannot resolve a name.
USER 65532:65532
WORKDIR /home/nonroot

# No ENTRYPOINT: the command picks the binary.
CMD ["dekopon-gatewayd", "--help"]

LABEL org.opencontainers.image.title="dekopon" \
      org.opencontainers.image.description="Dekopon capability broker and chat gateway with isolated model auth" \
      org.opencontainers.image.licenses="MIT OR Apache-2.0" \
      org.opencontainers.image.source="https://github.com/dekopon-agents/dekopon" \
      org.opencontainers.image.url="https://github.com/dekopon-agents/dekopon" \
      org.opencontainers.image.documentation="https://github.com/dekopon-agents/dekopon/blob/main/docs/deploy.md"
