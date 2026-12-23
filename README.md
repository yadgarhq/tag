# tag

The tag module's logic service: it normalises tag names and serves
`yadgar.tagapi.v1.TagService` over gRPC. It holds no store and reaches
`tag-db` only over gRPC (D4, D51).

The plan is `plans/the-tag-module.md` in `yadgarhq/docs`.
