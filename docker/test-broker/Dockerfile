# The RabbitMQ image the integration tests and benchmarks start with Testcontainers. They read the tag from this
# FROM line at run time, so Dependabot's docker ecosystem (directory /docker/test-broker) can bump it.
# Keep it on the same tag and digest as docker-compose.dev.yml. Pinned by the multi-arch index digest (S8): the tag
# documents the version, the digest fixes the bytes; Dependabot updates both.
FROM rabbitmq:4.4.2-management@sha256:55a4d0c7057da93a9888eaba861745a673c863b6fd161e2bb01f0de4802c1df5
