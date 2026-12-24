FROM scratch
COPY root/ /
ENV MALLOC_ARENA_MAX=2
USER 65532:65532
WORKDIR /scratch
ENTRYPOINT ["/axon-ballista-guest"]
