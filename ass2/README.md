# Assignment 2 - MapReduce

The `6.5840/` directory contains the [MIT 2023 lab starter](git://g.csail.mit.edu/6.5840-golabs-2023) at commit `e7aea3e613fdf9814580c97fd56c22c86a798c0e`.

From this directory, open a Linux shell with Go and the C toolchain for plugins and the race detector.

```bash
LOCAL_UID=$(id -u) LOCAL_GID=$(id -g) docker compose run --build --rm mapreduce
```

The container starts in `6.5840/src/main`. Run the sequential word-count example with:

```bash
go build -buildmode=plugin ../mrapps/wc.go
go run mrsequential.go wc.so pg-*.txt
head mr-out-0
```

Once you've implemented the coordinator and worker, run the supplied suite with `bash test-mr.sh`. For the basic lab, run the coordinator and workers in the same container so they share its Unix socket.

For the separate distributed scaffold and its limitations, see [ADVANCED.md](ADVANCED.md).
