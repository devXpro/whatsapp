# syntax=docker/dockerfile:1
# The Family Hub module image: one static binary on distroless, run as a numeric non-root user. Dependencies are
# vendored: the hub's deployer builds without network secrets. The hub starts each person's worker from the same image
# ("/whatsapp worker", hub-module.yaml), so it needs no shell and nothing else.
FROM golang:1.26.12-alpine@sha256:4d2cf55d41880773be5cf6ad35fbdd53d3555d44e476a7892594482eac973bbe AS build
ENV CGO_ENABLED=0 GOTOOLCHAIN=local GOFLAGS=-mod=vendor
WORKDIR /src
COPY . .
RUN go build -trimpath -ldflags="-s -w" -o /out/whatsapp ./cmd/whatsapp

FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
COPY --from=build /out/whatsapp /whatsapp
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/whatsapp"]
