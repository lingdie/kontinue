# Kontinue container images

The Kind deployment builds and imports images under `ghcr.io/lingdie/kontinue/`. Docker can build them locally without logging in to GHCR.

| Image | Contents |
| --- | --- |
| python-agent | Guest root filesystem with ktd as PID 1, Python, Bash and curl |
| carrier | Unprivileged pause binary for the Carrier Pod |
| kontinue-apiserver, kontinue-gateway, kontinued | Lifecycle API, gateway and worker daemon |
| postgres, redis | Development stores used by Kind |

From the checkout root, run `hack/build-images.sh runtime` to build the guest and Carrier for your Docker engine's native architecture. Use `hack/build-images.sh all` for all seven. The default tag is `dev`. Set `IMAGE_TAG` to keep another build alongside it. The host needs Docker, and the full build also needs the Go version in go.mod.

The [image workflow](../.github/workflows/images.yml) builds on Linux amd64 and arm64 runners. For a full build it starts a disposable PostgreSQL container on each architecture and checks that the Kind database accepts SQL on PostgreSQL 16. Each architecture pushes its own SHA tags independently. A failed push retries only that image, up to four attempts in total. Channel promotion requires both builds to succeed and all multi-platform indexes to pass verification. Main publishes development images. A software version tag such as v1.2.3 publishes matching versioned images. Documentation snapshot tags are independent of this workflow.

To publish only `python-agent` and `carrier`, open **Actions → Kontinue images → Run workflow**, select `main` and set `scope` to `runtime`. Automatic builds and version tags publish all seven images. See the completed run's summary for registry digests. Use digests in the production Helm values. Package access is controlled in GitHub Packages. Workers pulling private guest images need containerd registry access or an image preloaded in the k8s.io namespace.
