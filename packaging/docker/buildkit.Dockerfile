# Not built: tools/dist/image.sh reads from here which BuildKit builds and
# pushes the image of a release, and Dependabot keeps it current.
FROM moby/buildkit:v0.35.2@sha256:806a47f64ca083ba5729962932a9a5221cce2caf09948e20e671161835091f0c
