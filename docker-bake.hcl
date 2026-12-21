# Bake definition for building the scry image by hand (`depot bake` reads the
# same file and the Depot project id from depot.json).
#
#   docker buildx bake --push                              # build + push :latest
#   TAG=v0.4.0 docker buildx bake --push                   # push only :v0.4.0
#   TAG=v0.4.0 PUSH_LATEST=true docker buildx bake --push  # push :v0.4.0 AND :latest
#
# Releases do not use this file: .gothab/workflows/release.yml builds each
# architecture natively and tags the index :vX.Y.Z and :latest itself. A bare
# local `TAG=… docker buildx bake` only moves that one tag, never :latest,
# unless you opt in. Pushing to docker.io/serialexp requires registry auth on
# the machine running the bake (`docker login`).

variable "TAG" {
  default = "latest"
}

# When "true", also tag the build :latest (on top of :${TAG}). Off by default
# so a one-off local `TAG=… depot bake` doesn't clobber the floating :latest.
variable "PUSH_LATEST" {
  default = "false"
}

variable "IMAGE" {
  default = "docker.io/serialexp/scry"
}

group "default" {
  targets = ["scry"]
}

target "scry" {
  context    = "."
  dockerfile = "Dockerfile"
  tags       = PUSH_LATEST == "true" ? ["${IMAGE}:${TAG}", "${IMAGE}:latest"] : ["${IMAGE}:${TAG}"]
  platforms  = ["linux/amd64", "linux/arm64"]

  # Supply-chain attestations: full provenance (build inputs/steps) + an SBOM.
  # Satisfies Docker Scout's "supply chain attestation(s)" policy. These attach
  # to the pushed OCI manifest index, so they require `--push` (the local docker
  # image store can't hold them) — fine here, release builds always push.
  attest = [
    "type=provenance,mode=max",
    "type=sbom",
  ]
}
